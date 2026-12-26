//! Static files on the same port as the WebSocket, for a classroom page.
//!
//! With `site_dir` set, a request that is not a WebSocket upgrade is answered from that folder,
//! so one address (`https://host:30000/`) gives the page and the proxy, under one certificate.
//! It is deliberately small: GET and HEAD, no ranges, one request per connection.

use std::io;
use std::path::{Component, Path, PathBuf};
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};

const MAX_HEAD: usize = 16 * 1024;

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
