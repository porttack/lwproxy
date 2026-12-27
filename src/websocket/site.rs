//! Static files on the same port as the WebSocket, for a classroom page.
//!
//! With `site_dir` set, a request that is not a WebSocket upgrade is answered from that folder,
//! so one address (`https://host:30000/`) gives the page and the proxy, under one certificate.
//! It is deliberately small: GET and HEAD, no ranges, one request per connection. With
//! `forward` set, requests under one prefix (GET, HEAD and POST) are passed to another web
//! server instead.

use std::io;
use std::net::{IpAddr, SocketAddr};
use std::path::{Component, Path, PathBuf};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;
use tokio::time::timeout;

const MAX_HEAD: usize = 16 * 1024;
/// The longest request body passed on, and how long a passed-on request may take.
const MAX_BODY: usize = 64 * 1024;
const FORWARD_TIME: Duration = Duration::from_secs(30);

/// A stream that first hands back bytes already read from it, then reads on.
pub struct Rewind<S> {
    pre: Vec<u8>,
    pos: usize,
    inner: S,
}

impl<S> Rewind<S> {
    pub fn new(pre: Vec<u8>, inner: S) -> Self {
        Rewind { pre, pos: 0, inner }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Rewind<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.pos < self.pre.len() {
            let n = (self.pre.len() - self.pos).min(buf.remaining());
            let start = self.pos;
            buf.put_slice(&self.pre[start..start + n]);
            self.pos += n;
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Rewind<S> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, b: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, b)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// Reads up to the blank line that ends an HTTP request head. Returns what was read, which may
/// run a little past it.
pub async fn read_head<S: AsyncRead + Unpin>(s: &mut S) -> io::Result<Vec<u8>> {
    let mut head = Vec::new();
    let mut chunk = [0u8; 2048];
    loop {
        let n = s.read(&mut chunk).await?;
        if n == 0 {
            return Ok(head);
        }
        head.extend_from_slice(&chunk[..n]);
        if head.windows(4).any(|w| w == b"\r\n\r\n") || head.len() >= MAX_HEAD {
            return Ok(head);
        }
    }
}

pub fn is_websocket(head: &[u8]) -> bool {
    let text = String::from_utf8_lossy(head).to_ascii_lowercase();
    text.lines().any(|l| {
        l.split_once(':')
            .map(|(k, v)| k.trim() == "upgrade" && v.trim() == "websocket")
            .unwrap_or(false)
    })
}

fn content_type(path: &Path) -> &'static str {
    match path.extension().and_then(|e| e.to_str()).unwrap_or("") {
        "html" => "text/html; charset=utf-8",
        "js" => "text/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "json" => "application/json",
        "wasm" => "application/wasm",
        "png" => "image/png",
        "ico" => "image/x-icon",
        "txt" | "map" => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    }
}

/// The file a request path names, inside `root`, or None if it tries to leave it.
fn resolve(root: &Path, index: &str, target: &str) -> Option<PathBuf> {
    let path = target.split(['?', '#']).next().unwrap_or("");
    let mut out = root.to_path_buf();
    let mut any = false;
    for part in path.split('/').filter(|p| !p.is_empty()) {
        if part.contains('%') || part.contains('\\') || part.contains('\0') {
            return None;
        }
        match Component::Normal(part.as_ref()) {
            Component::Normal(p) if part != ".." && part != "." => out.push(p),
            _ => return None,
        }
        any = true;
    }
    if !any {
        out.push(index);
    }
    Some(out)
}

async fn reply<S: AsyncWrite + Unpin>(out: &mut S, status: &str, body: &str) -> io::Result<()> {
    let head = format!(
        "HTTP/1.1 {status}\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    out.write_all(head.as_bytes()).await?;
    out.write_all(body.as_bytes()).await?;
    out.flush().await
}

/// Answers one request from the site folder.
pub async fn serve<S: AsyncWrite + Unpin>(
    root: &Path,
    index: &str,
    head: &[u8],
    out: &mut S,
) -> io::Result<()> {
    let text = String::from_utf8_lossy(head);
    let line = text.lines().next().unwrap_or("");
    let mut parts = line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let target = parts.next().unwrap_or("/");
    if method != "GET" && method != "HEAD" {
        return reply(out, "405 Method Not Allowed", "Not allowed").await;
    }
    let Some(path) = resolve(root, index, target) else {
        return reply(out, "400 Bad Request", "Bad path").await;
    };
    let file = match tokio::fs::File::open(&path).await {
        Ok(f) if f.metadata().await.map(|m| m.is_file()).unwrap_or(false) => f,
        _ => return reply(out, "404 Not Found", "Not found").await,
    };
    let len = file.metadata().await?.len();
    // A release folder is named by a 12-letter hash, so what is under it never changes.
    let hashed = target
        .trim_start_matches('/')
        .split('/')
        .next()
        .map(|d| d.len() == 12 && d.bytes().all(|b| b.is_ascii_hexdigit()))
        .unwrap_or(false);
    let cache = if hashed { "public, max-age=31536000, immutable" } else { "no-store" };
    let header = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: {}\r\nContent-Length: {len}\r\nCache-Control: {cache}\r\n\
         Cross-Origin-Opener-Policy: same-origin\r\nCross-Origin-Embedder-Policy: require-corp\r\n\
         Connection: close\r\n\r\n",
        content_type(&path)
    );
    out.write_all(header.as_bytes()).await?;
    if method == "GET" {
        let mut file = file;
        tokio::io::copy(&mut file, out).await?;
    }
    out.flush().await
}

/// Where a request goes when a forward is set.
#[derive(Debug, PartialEq)]
pub enum Route {
    /// The site folder.
    Site,
    /// The prefix without its last slash: send the browser to the prefix.
    Redirect,
    /// The other server.
    Forward,
}

pub fn route(head: &[u8], prefix: &str) -> Route {
    let text = String::from_utf8_lossy(head);
    let target = text.lines().next().unwrap_or("").split(' ').nth(1).unwrap_or("");
    if target.starts_with(prefix) {
        return Route::Forward;
    }
    let path = target.split(['?', '#']).next().unwrap_or("");
    if path == prefix.trim_end_matches('/') {
        return Route::Redirect;
    }
    Route::Site
}

pub async fn redirect<S: AsyncWrite + Unpin>(to: &str, out: &mut S) -> io::Result<()> {
    let head = format!(
        "HTTP/1.1 308 Permanent Redirect\r\nLocation: {to}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    out.write_all(head.as_bytes()).await?;
    out.flush().await
}

/// The request as the other server gets it: the prefix taken off the path, the caller's address
/// added, and one request to a connection. Also the length of the body. Anything that two
/// servers could read differently is refused.
fn forwarded_head(
    head: &str,
    prefix: &str,
    peer: IpAddr,
    https: bool,
) -> Result<(String, usize), &'static str> {
    let mut lines = head.split("\r\n");
    let line = lines.next().unwrap_or("");
    if line.contains(['\r', '\n', '\0']) {
        return Err("Bad request");
    }
    let parts: Vec<&str> = line.split(' ').collect();
    let [method, target, version] = parts[..] else {
        return Err("Bad request");
    };
    if !matches!(method, "GET" | "HEAD" | "POST") || !matches!(version, "HTTP/1.1" | "HTTP/1.0") {
        return Err("Not allowed");
    }
    let Some(rest) = target.strip_prefix(prefix) else {
        return Err("Bad path");
    };
    let mut out = format!("{method} /{rest} HTTP/1.1\r\n");
    let mut length = None;
    for line in lines.take_while(|l| !l.is_empty()) {
        let Some((name, value)) = line.split_once(':') else {
            return Err("Bad header");
        };
        let token = |c: char| c.is_ascii_alphanumeric() || "!#$%&'*+-.^_`|~".contains(c);
        if name.is_empty() || !name.chars().all(token) || value.contains(['\r', '\n', '\0']) {
            return Err("Bad header");
        }
        match name.to_ascii_lowercase().as_str() {
            "transfer-encoding" => return Err("Not allowed"),
            "content-length" => {
                let value = value.trim();
                if length.is_some() || value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
                    return Err("Bad length");
                }
                length = Some(value.parse::<usize>().map_err(|_| "Bad length")?);
                out.push_str(line);
                out.push_str("\r\n");
            }
            // about this connection, or a claim about who is calling: ours go in below
            "connection" | "keep-alive" | "proxy-connection" | "proxy-authorization" | "te"
            | "trailer" | "upgrade" | "expect" | "forwarded" | "x-forwarded-for"
            | "x-forwarded-proto" => {}
            _ => {
                out.push_str(line);
                out.push_str("\r\n");
            }
        }
    }
    let proto = if https { "https" } else { "http" };
    out.push_str(&format!(
        "X-Forwarded-For: {peer}\r\nX-Forwarded-Proto: {proto}\r\nConnection: close\r\n\r\n"
    ));
    Ok((out, length.unwrap_or(0)))
}

/// Passes one request on and hands back the answer.
pub async fn forward<S: AsyncRead + AsyncWrite + Unpin>(
    prefix: &str,
    to: SocketAddr,
    head: Vec<u8>,
    peer: IpAddr,
    https: bool,
    client: &mut S,
) -> io::Result<()> {
    let Some(end) = head.windows(4).position(|w| w == b"\r\n\r\n") else {
        return reply(client, "400 Bad Request", "Bad request").await;
    };
    let Ok(text) = std::str::from_utf8(&head[..end + 4]) else {
        return reply(client, "400 Bad Request", "Bad request").await;
    };
    let (request, length) = match forwarded_head(text, prefix, peer, https) {
        Ok(x) => x,
        Err(why) => return reply(client, "400 Bad Request", why).await,
    };
    if length > MAX_BODY {
        return reply(client, "413 Content Too Large", "Too large").await;
    }
    let work = async {
        // the body: some of it may have come with the head
        let mut body = head[end + 4..].to_vec();
        body.truncate(length);
        let had = body.len();
        body.resize(length, 0);
        client.read_exact(&mut body[had..]).await?;
        let Ok(Ok(mut server)) = timeout(Duration::from_secs(5), TcpStream::connect(to)).await
        else {
            return reply(client, "502 Bad Gateway", "Not running yet. Try again in a moment.").await;
        };
        server.write_all(request.as_bytes()).await?;
        server.write_all(&body).await?;
        tokio::io::copy(&mut server, client).await?;
        client.flush().await
    };
    match timeout(FORWARD_TIME, work).await {
        Ok(result) => result,
        Err(_) => Err(io::Error::new(io::ErrorKind::TimedOut, "forwarded request")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_stay_inside_the_folder() {
        let root = Path::new("/site");
        assert_eq!(resolve(root, "index.html", "/"), Some(PathBuf::from("/site/index.html")));
        assert_eq!(resolve(root, "p.html", "/?x=1"), Some(PathBuf::from("/site/p.html")));
        assert_eq!(resolve(root, "i", "/a/b.js?v=2"), Some(PathBuf::from("/site/a/b.js")));
        assert_eq!(resolve(root, "i", "/../etc/passwd"), None);
        assert_eq!(resolve(root, "i", "/a/../../x"), None);
        assert_eq!(resolve(root, "i", "/%2e%2e/x"), None);
    }

    #[test]
    fn finds_a_websocket_upgrade() {
        assert!(is_websocket(b"GET / HTTP/1.1\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n"));
        assert!(is_websocket(b"GET / HTTP/1.1\r\nupgrade: WebSocket\r\n\r\n"));
        assert!(!is_websocket(b"GET /a.js HTTP/1.1\r\nHost: x\r\n\r\n"));
    }

    #[test]
    fn routes_by_prefix() {
        let r = |line: &str| route(line.as_bytes(), "/dashboard/");
        assert_eq!(r("GET /dashboard/ HTTP/1.1"), Route::Forward);
        assert_eq!(r("POST /dashboard/api/x HTTP/1.1"), Route::Forward);
        assert_eq!(r("GET /dashboard HTTP/1.1"), Route::Redirect);
        assert_eq!(r("GET /dashboard?a=1 HTTP/1.1"), Route::Redirect);
        assert_eq!(r("GET /dashboards HTTP/1.1"), Route::Site);
        assert_eq!(r("GET / HTTP/1.1"), Route::Site);
    }

    #[test]
    fn a_forwarded_request_says_who_is_calling() {
        let peer: IpAddr = "10.0.0.7".parse().unwrap();
        let head = "POST /dashboard/api/login HTTP/1.1\r\nHost: h:30000\r\nX-Forwarded-For: 1.2.3.4\r\n\
                    connection: keep-alive\r\nContent-Length: 5\r\nCookie: dash=ab\r\n\r\n";
        let (out, length) = forwarded_head(head, "/dashboard/", peer, true).unwrap();
        assert_eq!(length, 5);
        assert!(out.starts_with("POST /api/login HTTP/1.1\r\nHost: h:30000\r\n"));
        assert!(out.contains("Cookie: dash=ab\r\n"));
        assert!(out.contains("X-Forwarded-For: 10.0.0.7\r\n"));
        assert!(!out.contains("1.2.3.4"));
        assert!(!out.contains("keep-alive"));
        assert!(out.ends_with("Connection: close\r\n\r\n"));
    }

    #[test]
    fn unclear_requests_are_not_passed_on() {
        let peer: IpAddr = "10.0.0.7".parse().unwrap();
        for head in [
            "DELETE /d/x HTTP/1.1\r\n\r\n",
            "GET /d/x  HTTP/1.1\r\n\r\n",
            "GET /other HTTP/1.1\r\n\r\n",
            "POST /d/x HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n",
            "POST /d/x HTTP/1.1\r\nContent-Length: 1\r\nContent-Length: 2\r\n\r\n",
            "POST /d/x HTTP/1.1\r\nContent-Length: +1\r\n\r\n",
            "POST /d/x HTTP/1.1\r\nContent-Length : 1\r\n\r\n",
            "GET /d/x HTTP/1.1\r\nA: b\nX-Forwarded-For: 1.2.3.4\r\n\r\n",
            "GET /d/x HTTP/1.1\r\n folded\r\n\r\n",
        ] {
            assert!(forwarded_head(head, "/d/", peer, true).is_err(), "{head:?}");
        }
    }

    #[tokio::test]
    async fn passes_a_request_and_its_body_on() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let to = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.unwrap();
            let mut got = Vec::new();
            let mut chunk = [0u8; 1024];
            while !got.ends_with(b"hello") {
                let n = s.read(&mut chunk).await.unwrap();
                assert!(n > 0);
                got.extend_from_slice(&chunk[..n]);
            }
            s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok").await.unwrap();
            String::from_utf8(got).unwrap()
        });
        let (mut client, mut browser) = tokio::io::duplex(4096);
        // the head arrives with part of the body; the rest follows
        let head = b"POST /d/a HTTP/1.1\r\nContent-Length: 5\r\n\r\nhe".to_vec();
        browser.write_all(b"llo").await.unwrap();
        forward("/d/", to, head, "127.0.0.1".parse().unwrap(), true, &mut client).await.unwrap();
        drop(client);
        let mut answer = String::new();
        browser.read_to_string(&mut answer).await.unwrap();
        assert!(answer.ends_with("ok"));
        let got = server.await.unwrap();
        assert!(got.starts_with("POST /a HTTP/1.1"));
        assert!(got.ends_with("\r\n\r\nhello"));
    }

    #[tokio::test]
    async fn serves_a_file_and_refuses_a_missing_one() {
        let dir = std::env::temp_dir().join(format!("lwproxy-site-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("a.html"), b"hello").unwrap();
        let mut out = Vec::new();
        serve(&dir, "a.html", b"GET / HTTP/1.1\r\n\r\n", &mut out).await.unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.starts_with("HTTP/1.1 200 OK"));
        assert!(text.contains("Cross-Origin-Embedder-Policy: require-corp"));
        assert!(text.ends_with("hello"));
        let mut out = Vec::new();
        serve(&dir, "a.html", b"GET /nope HTTP/1.1\r\n\r\n", &mut out).await.unwrap();
        assert!(String::from_utf8(out).unwrap().starts_with("HTTP/1.1 404"));
        std::fs::remove_dir_all(&dir).ok();
    }
}
