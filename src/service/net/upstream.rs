//! A bridge from a browser to an ordinary Luanti server.
//!
//! The rest of this proxy joins browsers to each other. A school runs one real
//! Luanti server and wants its students' browsers to reach that server and
//! nothing else. An `[[upstream]]` entry in the settings names a proxy port and a
//! UDP address. A browser that DIALs that port gets a link whose datagrams go to
//! that address, and whatever the server sends back to it comes down the link.
//!
//! After DIAL OK the link carries bare datagrams with no frame around them, so
//! the bridge is a UDP socket per link, connected to the target.
//!
//! The target is whatever the settings file says. A browser cannot choose it.

use std::net::SocketAddr;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use bytes::Bytes;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::sync::mpsc::UnboundedSender;
use tokio::task::JoinHandle;

use crate::service::lease::LeaseHandler;
use crate::service::lease::ProxyLease;

/// Same limit as the rest of the proxy. Luanti datagrams are far smaller.
const MAX_DATAGRAM: usize = 4096;

/// Datagrams waiting to go out to the server on one link. A full queue drops the newest,
/// as a full UDP buffer would.
const OUT_QUEUE: usize = 256;

/// Most bridged links open at once, across all upstreams. Each one holds a UDP socket,
/// so this keeps a runaway page from using up the machine's file handles.
pub const MAX_LINKS: usize = 1024;

static OPEN_LINKS: AtomicUsize = AtomicUsize::new(0);

/// Open a link to `target`. Datagrams sent to the returned lease go to the server, and
/// anything the server sends comes out of `relay`. Dropping the lease ends the link.
pub async fn connect(
    target: SocketAddr,
    relay: UnboundedSender<Bytes>,
) -> anyhow::Result<ProxyLease> {
    if OPEN_LINKS.fetch_add(1, Ordering::Relaxed) >= MAX_LINKS {
        OPEN_LINKS.fetch_sub(1, Ordering::Relaxed);
        anyhow::bail!("Too many links to the upstream server ({} open)", MAX_LINKS);
    }
    // From here on, the handler gives the slot back when it is dropped.
    let handler = open(target, relay).await;
    match handler {
        Ok(h) => Ok(ProxyLease::new(h)),
        Err(err) => {
            OPEN_LINKS.fetch_sub(1, Ordering::Relaxed);
            Err(err)
        }
    }
}

async fn open(
    target: SocketAddr,
    relay: UnboundedSender<Bytes>,
) -> anyhow::Result<UpstreamHandler> {
    let local: SocketAddr = if target.is_ipv4() {
        "0.0.0.0:0".parse()?
    } else {
        "[::]:0".parse()?
    };
    let socket = Arc::new(UdpSocket::bind(local).await?);
    socket.connect(target).await?;
    let live = Arc::new(AtomicBool::new(true));
    let reader = {
        let socket = socket.clone();
        let live = live.clone();
        tokio::spawn(async move {
            let mut buf = vec![0u8; MAX_DATAGRAM];
            loop {
                match socket.recv(&mut buf).await {
                    Ok(n) => {
                        if relay.send(Bytes::copy_from_slice(&buf[..n])).is_err() {
                            // The browser's link is gone.
                            break;
                        }
                    }
                    Err(err) => {
                        log::info!("Upstream {}: receive failed ({})", target, err);
                        break;
                    }
                }
            }
            live.store(false, Ordering::Relaxed);
        })
    };
    // A socket that was only just made is not ready to write until the runtime has seen it
    // become writable, so try_send would drop the first datagrams. A task that awaits
    // the send does not have that problem.
    let (out, mut queue) = mpsc::channel::<Bytes>(OUT_QUEUE);
    let writer = {
        let socket = socket.clone();
        tokio::spawn(async move {
            while let Some(data) = queue.recv().await {
                if let Err(err) = socket.send(&data).await {
                    log::info!("Upstream {}: send failed ({})", target, err);
                }
            }
        })
    };
    Ok(UpstreamHandler {
        out,
        reader,
        writer,
        live,
        released: AtomicBool::new(false),
    })
}

struct UpstreamHandler {
    out: mpsc::Sender<Bytes>,
    reader: JoinHandle<()>,
    writer: JoinHandle<()>,
    live: Arc<AtomicBool>,
    /// Whether this link has given back its slot in OPEN_LINKS.
    released: AtomicBool,
}

impl UpstreamHandler {
    fn release(&self) {
        self.reader.abort();
        self.writer.abort();
        self.live.store(false, Ordering::Relaxed);
        if !self.released.swap(true, Ordering::Relaxed) {
            OPEN_LINKS.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

impl LeaseHandler for UpstreamHandler {
    fn send(&self, data: Bytes) -> anyhow::Result<()> {
        if data.len() > MAX_DATAGRAM {
            return Ok(());
        }
        // UDP is allowed to lose a datagram. If the queue is full, drop this one.
        let _ = self.out.try_send(data);
        Ok(())
    }

    fn close(&self) -> anyhow::Result<()> {
        self.release();
        Ok(())
    }

    fn is_live(&self) -> bool {
        self.live.load(Ordering::Relaxed)
    }
}

impl Drop for UpstreamHandler {
    fn drop(&mut self) {
        self.release();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::sync::mpsc::unbounded_channel;

    /// The tests share OPEN_LINKS, so they run one at a time.
    static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    /// A fake server on a real UDP socket: what the browser sends arrives there, and what
    /// it answers comes back down the relay.
    #[tokio::test]
    async fn datagrams_go_both_ways() {
        let _turn = ONE_AT_A_TIME.lock().await;
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let target = server.local_addr().unwrap();
        let (tx, mut rx) = unbounded_channel();
        let lease = connect(target, tx).await.unwrap();

        lease.send(Bytes::from_static(b"hello server")).unwrap();
        let mut buf = [0u8; 64];
        let (n, from) = tokio::time::timeout(Duration::from_secs(2), server.recv_from(&mut buf))
            .await
            .expect("server got nothing")
            .unwrap();
        assert_eq!(&buf[..n], b"hello server");

        server.send_to(b"hello browser", from).await.unwrap();
        let got = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("browser got nothing")
            .unwrap();
        assert_eq!(&got[..], b"hello browser");
        assert!(lease.is_live());
    }

    /// Two browsers get two links, and each only hears its own replies.
    #[tokio::test]
    async fn links_are_separate() {
        let _turn = ONE_AT_A_TIME.lock().await;
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let target = server.local_addr().unwrap();
        let (tx_a, mut rx_a) = unbounded_channel();
        let (tx_b, mut rx_b) = unbounded_channel();
        let a = connect(target, tx_a).await.unwrap();
        let b = connect(target, tx_b).await.unwrap();

        a.send(Bytes::from_static(b"from a")).unwrap();
        b.send(Bytes::from_static(b"from b")).unwrap();
        let mut seen = std::collections::HashMap::new();
        let mut buf = [0u8; 64];
        for _ in 0..2 {
            let (n, from) = tokio::time::timeout(Duration::from_secs(2), server.recv_from(&mut buf))
                .await
                .unwrap()
                .unwrap();
            seen.insert(buf[..n].to_vec(), from);
        }
        server.send_to(b"to a", seen[&b"from a".to_vec()]).await.unwrap();
        let got = tokio::time::timeout(Duration::from_secs(2), rx_a.recv()).await.unwrap().unwrap();
        assert_eq!(&got[..], b"to a");
        assert!(tokio::time::timeout(Duration::from_millis(300), rx_b.recv()).await.is_err());
        drop((a, b));
    }

    /// Closing a link gives its slot back.
    #[tokio::test]
    async fn closing_frees_the_slot() {
        let _turn = ONE_AT_A_TIME.lock().await;
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let target = server.local_addr().unwrap();
        let before = OPEN_LINKS.load(Ordering::Relaxed);
        let (tx, _rx) = unbounded_channel();
        let lease = connect(target, tx).await.unwrap();
        assert_eq!(OPEN_LINKS.load(Ordering::Relaxed), before + 1);
        drop(lease);
        assert_eq!(OPEN_LINKS.load(Ordering::Relaxed), before);
    }
}
