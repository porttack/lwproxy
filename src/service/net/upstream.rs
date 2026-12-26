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

use std::net::IpAddr;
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
use crate::service::net::reliable::Filter;
use crate::service::net::stats::{self, LinkStats};

type SharedFilter = Arc<std::sync::Mutex<Filter>>;

/// How a bridge to the server behaves. See `UpstreamConfig` for what each setting means.
#[derive(Clone, Copy, Debug)]
pub struct Options {
    pub local_acks: bool,
    pub queue_kb: usize,
}

impl Default for Options {
    fn default() -> Self {
        Options { local_acks: false, queue_kb: 128 }
    }
}

fn new_filter(opts: Options) -> SharedFilter {
    Arc::new(std::sync::Mutex::new(Filter::new(opts.local_acks)))
}

/// A datagram from the browser: whether to pass it on to the server. Counts it, and times the
/// acknowledgement if it is one.
fn from_client(filter: &SharedFilter, stats: &LinkStats, data: &[u8]) -> bool {
    stats.from_browser.fetch_add(data.len() as u64, Ordering::Relaxed);
    let (pass, rtt) = filter.lock().unwrap().from_client(data);
    if let Some(rtt) = rtt {
        stats.rtt(rtt);
    }
    pass
}

/// A datagram on its way to the browser. The count of bytes waiting goes down when the
/// browser's link has taken it and the datagram is dropped, which is how the proxy knows how far
/// behind that link is.
struct Counted {
    data: Vec<u8>,
    queued: Arc<AtomicUsize>,
}

impl AsRef<[u8]> for Counted {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

impl Drop for Counted {
    fn drop(&mut self) {
        self.queued.fetch_sub(self.data.len(), Ordering::Relaxed);
    }
}

/// Most acknowledgements held back at once. The server will not have sent more than its window.
const MAX_HELD: usize = 4096;

/// Between the server and one browser's link (or the three connections of one player).
///
/// With `local_acks` it acknowledges the server's reliable packets as they arrive. If that were all,
/// a slow link would build a long queue, because nothing would slow the server down any more. So
/// when more than `queue_kb` is waiting for the link, the proxy
///   - holds back its acknowledgements, so that the server's own window stops it sending more, and
///   - drops the server's unreliable packets (entity and player updates, which the next one replaces).
/// It sends the held acknowledgements when the queue is half empty.
struct Pacer {
    filter: SharedFilter,
    local: bool,
    stats: Arc<LinkStats>,
    queued: Arc<AtomicUsize>,
    limit: usize,
    held: std::collections::VecDeque<[u8; 11]>,
}

impl Pacer {
    fn new(opts: Options, stats: Arc<LinkStats>) -> (Self, SharedFilter) {
        let filter = new_filter(opts);
        let pacer = Pacer {
            filter: filter.clone(),
            local: opts.local_acks,
            stats,
            queued: Arc::new(AtomicUsize::new(0)),
            limit: opts.queue_kb.max(1) * 1024,
            held: Default::default(),
        };
        (pacer, filter)
    }

    fn wrap(&self, data: &[u8]) -> Bytes {
        let now = self.queued.fetch_add(data.len(), Ordering::Relaxed) + data.len();
        self.stats.queue(now);
        self.stats.to_browser.fetch_add(data.len() as u64, Ordering::Relaxed);
        Bytes::from_owner(Counted { data: data.to_vec(), queued: self.queued.clone() })
    }

    /// A datagram from the server. Returns what to pass on to the browser, if anything.
    async fn on_server(&mut self, socket: &UdpSocket, data: &[u8]) -> Option<Bytes> {
        let (pass, ack) = self.filter.lock().unwrap().from_server(data);
        if !self.local {
            return Some(self.wrap(data));
        }
        let busy = self.queued.load(Ordering::Relaxed) > self.limit;
        // type 1 is an unreliable packet, type 2 a split one
        if busy && data.len() > 7 && (data[7] == 1 || data[7] == 2) {
            self.stats.unreliable_dropped.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        if let Some(ack) = ack {
            if busy {
                self.stats.acks_held.fetch_add(1, Ordering::Relaxed);
                if self.held.len() >= MAX_HELD {
                    self.held.pop_front();
                }
                self.held.push_back(ack);
            } else {
                let _ = socket.send(&ack).await;
            }
        }
        if !pass {
            self.stats.dups.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        Some(self.wrap(data))
    }

    /// Send the held acknowledgements if the queue has gone down far enough.
    async fn flush(&mut self, socket: &UdpSocket) {
        if self.held.is_empty() || self.queued.load(Ordering::Relaxed) > self.limit / 2 {
            return;
        }
        while let Some(ack) = self.held.pop_front() {
            let _ = socket.send(&ack).await;
        }
    }
}

/// Same limit as the rest of the proxy. Luanti datagrams are far smaller.
const MAX_DATAGRAM: usize = 4096;

/// How often to look for held acknowledgements that can go now.
const HOLD_TICK: std::time::Duration = std::time::Duration::from_millis(20);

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
    opts: Options,
    ip: IpAddr,
    relay: UnboundedSender<Bytes>,
) -> anyhow::Result<ProxyLease> {
    if OPEN_LINKS.fetch_add(1, Ordering::Relaxed) >= MAX_LINKS {
        OPEN_LINKS.fetch_sub(1, Ordering::Relaxed);
        anyhow::bail!("Too many links to the upstream server ({} open)", MAX_LINKS);
    }
    // From here on, the handler gives the slot back when it is dropped.
    let handler = open(target, opts, ip, relay).await;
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
    opts: Options,
    ip: IpAddr,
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
    let stats = stats::register(ip);
    let (mut pacer, filter) = Pacer::new(opts, stats.clone());
    let reader = {
        let socket = socket.clone();
        let live = live.clone();
        tokio::spawn(async move {
            let mut buf = vec![0u8; MAX_DATAGRAM];
            loop {
                let got = tokio::select! {
                    r = socket.recv(&mut buf) => r,
                    _ = tokio::time::sleep(HOLD_TICK), if !pacer.held.is_empty() => {
                        pacer.flush(&socket).await;
                        continue;
                    }
                };
                match got {
                    Ok(n) => {
                        pacer.flush(&socket).await;
                        let Some(data) = pacer.on_server(&socket, &buf[..n]).await else { continue };
                        if relay.send(data).is_err() {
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
        filter,
        stats,
        released: AtomicBool::new(false),
    })
}

struct UpstreamHandler {
    out: mpsc::Sender<Bytes>,
    reader: JoinHandle<()>,
    writer: JoinHandle<()>,
    live: Arc<AtomicBool>,
    filter: SharedFilter,
    stats: Arc<LinkStats>,
    /// Whether this link has given back its slot in OPEN_LINKS.
    released: AtomicBool,
}

impl UpstreamHandler {
    fn release(&self) {
        self.reader.abort();
        self.writer.abort();
        self.live.store(false, Ordering::Relaxed);
        if !self.released.swap(true, Ordering::Relaxed) {
            self.stats.close();
            OPEN_LINKS.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

impl LeaseHandler for UpstreamHandler {
    fn send(&self, data: Bytes) -> anyhow::Result<()> {
        if data.len() > MAX_DATAGRAM {
            return Ok(());
        }
        if !from_client(&self.filter, &self.stats, &data) {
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

// ------------------------------------------------------------------ one connection per Luanti channel
//
// A browser may open three connections instead of one, one for each of Luanti's three channels
// (0 for movement and chat, 1 for setup, 2 for map blocks), so that a backlog of map blocks on one
// connection cannot delay a chat reply on another. The proxy sees the three as one player: they
// present the same random token with DIALCH, and share one UDP socket to the server. A datagram from
// the server goes to the connection that owns its channel, which is the byte at offset 6 of every
// Luanti packet. Datagrams from any of the three go out through the shared socket.

const CHANNELS: usize = 3;

struct Session {
    token: String,
    out: mpsc::Sender<Bytes>,
    relays: Arc<std::sync::Mutex<[Option<UnboundedSender<Bytes>>; CHANNELS]>>,
    reader: JoinHandle<()>,
    writer: JoinHandle<()>,
    attached: AtomicUsize,
    live: Arc<AtomicBool>,
    filter: SharedFilter,
    stats: Arc<LinkStats>,
}

static SESSIONS: std::sync::LazyLock<std::sync::Mutex<std::collections::HashMap<String, Arc<Session>>>> =
    std::sync::LazyLock::new(Default::default);

/// Attach a connection as `channel` of the session `token`, creating the session (and its UDP socket
/// to `target`) if this is the first. Fails if that channel of the session is already attached.
pub async fn connect_channel(
    target: SocketAddr,
    opts: Options,
    ip: IpAddr,
    token: &str,
    channel: u8,
    relay: UnboundedSender<Bytes>,
) -> anyhow::Result<ProxyLease> {
    anyhow::ensure!((channel as usize) < CHANNELS, "No such channel");
    anyhow::ensure!(
        (16..=64).contains(&token.len()) && token.bytes().all(|b| b.is_ascii_alphanumeric()),
        "Bad session token"
    );
    let existing = SESSIONS.lock().unwrap().get(token).cloned();
    let session = match existing {
        Some(s) => s,
        None => {
            if OPEN_LINKS.fetch_add(1, Ordering::Relaxed) >= MAX_LINKS {
                OPEN_LINKS.fetch_sub(1, Ordering::Relaxed);
                anyhow::bail!("Too many links to the upstream server ({} open)", MAX_LINKS);
            }
            let made = match open_session(target, opts, ip, token).await {
                Ok(s) => s,
                Err(err) => {
                    OPEN_LINKS.fetch_sub(1, Ordering::Relaxed);
                    return Err(err);
                }
            };
            let mut map = SESSIONS.lock().unwrap();
            match map.get(token) {
                // another connection of the same session won the race: use its session
                Some(winner) => {
                    made.reader.abort();
                    made.writer.abort();
                    made.stats.close();
                    OPEN_LINKS.fetch_sub(1, Ordering::Relaxed);
                    winner.clone()
                }
                None => {
                    map.insert(token.to_string(), made.clone());
                    made
                }
            }
        }
    };
    {
        let mut relays = session.relays.lock().unwrap();
        anyhow::ensure!(relays[channel as usize].is_none(), "That channel is already attached");
        relays[channel as usize] = Some(relay);
    }
    session.attached.fetch_add(1, Ordering::Relaxed);
    Ok(ProxyLease::new(ChannelHandler { session, channel, released: AtomicBool::new(false) }))
}

async fn open_session(target: SocketAddr, opts: Options, ip: IpAddr, token: &str) -> anyhow::Result<Arc<Session>> {
    let local: SocketAddr = if target.is_ipv4() { "0.0.0.0:0".parse()? } else { "[::]:0".parse()? };
    let socket = Arc::new(UdpSocket::bind(local).await?);
    socket.connect(target).await?;
    let live = Arc::new(AtomicBool::new(true));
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
    // The reader needs the session's relays, which belong to the Session being built, so they are shared.
    let relays: Arc<std::sync::Mutex<[Option<UnboundedSender<Bytes>>; CHANNELS]>> = Arc::new(Default::default());
    let stats = stats::register(ip);
    let (mut pacer, filter) = Pacer::new(opts, stats.clone());
    let reader = {
        let relays = relays.clone();
        let live = live.clone();
        tokio::spawn(async move {
            let mut buf = vec![0u8; MAX_DATAGRAM];
            loop {
                let got = tokio::select! {
                    r = socket.recv(&mut buf) => r,
                    _ = tokio::time::sleep(HOLD_TICK), if !pacer.held.is_empty() => {
                        pacer.flush(&socket).await;
                        continue;
                    }
                };
                match got {
                    Ok(n) => {
                        pacer.flush(&socket).await;
                        let ch = if n > 6 && (buf[6] as usize) < CHANNELS { buf[6] as usize } else { 0 };
                        let Some(data) = pacer.on_server(&socket, &buf[..n]).await else { continue };
                        let mut r = relays.lock().unwrap();
                        // the owner of the channel; if that connection is not there, any attached one
                        let pick = if r[ch].is_some() { Some(ch) } else { (0..CHANNELS).find(|i| r[*i].is_some()) };
                        if let Some(i) = pick {
                            if r[i].as_ref().unwrap().send(data).is_err() {
                                r[i] = None;
                            }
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
    Ok(Arc::new(Session { token: token.to_string(), out, relays, reader, writer, attached: AtomicUsize::new(0), live, filter, stats }))
}

struct ChannelHandler {
    session: Arc<Session>,
    channel: u8,
    released: AtomicBool,
}

impl ChannelHandler {
    fn release(&self) {
        if self.released.swap(true, Ordering::Relaxed) {
            return;
        }
        self.session.relays.lock().unwrap()[self.channel as usize] = None;
        if self.session.attached.fetch_sub(1, Ordering::Relaxed) == 1 {
            // the last of the player's connections
            self.session.reader.abort();
            self.session.writer.abort();
            self.session.live.store(false, Ordering::Relaxed);
            self.session.stats.close();
            SESSIONS.lock().unwrap().remove(&self.session.token);
            OPEN_LINKS.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

impl LeaseHandler for ChannelHandler {
    fn send(&self, data: Bytes) -> anyhow::Result<()> {
        if data.len() > MAX_DATAGRAM {
            return Ok(());
        }
        if !from_client(&self.session.filter, &self.session.stats, &data) {
            return Ok(());
        }
        let _ = self.session.out.try_send(data);
        Ok(())
    }
    fn close(&self) -> anyhow::Result<()> {
        self.release();
        Ok(())
    }
    fn is_live(&self) -> bool {
        self.session.live.load(Ordering::Relaxed)
    }
}

impl Drop for ChannelHandler {
    fn drop(&mut self) {
        self.release();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::sync::mpsc::unbounded_channel;

    const LOCAL: IpAddr = IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);

    /// The tests share OPEN_LINKS, so they run one at a time.
    static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    /// A fake server on a real UDP socket: what the browser sends arrives there, and what
    /// it answers comes back down the relay.
    /// With local acknowledgements on, the proxy answers the server's reliable packets itself,
    /// passes a repeated packet on only once, and keeps the browser's acknowledgement to itself.
    #[tokio::test]
    async fn reliable_packets_are_acknowledged_here() {
        let _turn = ONE_AT_A_TIME.lock().await;
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let target = server.local_addr().unwrap();
        let (tx, mut rx) = unbounded_channel();
        let lease = connect(target, Options { local_acks: true, ..Options::default() }, LOCAL, tx).await.unwrap();
        lease.send(Bytes::from_static(b"open the link")).unwrap();
        let mut buf = [0u8; 64];
        let (_, from) = server.recv_from(&mut buf).await.unwrap();

        let head = [0x4f, 0x45, 0x74, 0x03, 0, 1];
        let peer = [&head[..], &[0, 3, 0xff, 0xdc, 0, 1, 0, 9]].concat(); // peer id 9, channel 0, seq 65500
        let data = [&head[..], &[2, 3, 0, 7, 1, 0x32]].concat(); // channel 2, seq 7
        for d in [&peer, &data, &data] {
            server.send_to(d, from).await.unwrap();
        }
        let mut acks = Vec::new();
        for _ in 0..3 {
            let (n, _) = tokio::time::timeout(Duration::from_secs(2), server.recv_from(&mut buf))
                .await
                .expect("no acknowledgement")
                .unwrap();
            acks.push(buf[..n].to_vec());
        }
        let ack = |ch: u8, hi: u8, lo: u8| vec![0x4f, 0x45, 0x74, 0x03, 0, 9, ch, 0, 0, hi, lo];
        assert_eq!(acks[0], ack(0, 0xff, 0xdc));
        assert_eq!(acks[1], ack(2, 0, 7));
        assert_eq!(acks[2], ack(2, 0, 7), "a copy is acknowledged again");

        // the browser sees the peer id packet and one copy of the data
        let first = tokio::time::timeout(Duration::from_secs(2), rx.recv()).await.unwrap().unwrap();
        let second = tokio::time::timeout(Duration::from_secs(2), rx.recv()).await.unwrap().unwrap();
        assert_eq!(&first[..], &peer[..]);
        assert_eq!(&second[..], &data[..]);
        assert!(tokio::time::timeout(Duration::from_millis(200), rx.recv()).await.is_err(), "no third packet");

        // the browser's own acknowledgement of that data goes nowhere; a different one does
        lease.send(Bytes::from(vec![0x4f, 0x45, 0x74, 0x03, 0, 9, 2, 0, 0, 0, 7])).unwrap();
        lease.send(Bytes::from(vec![0x4f, 0x45, 0x74, 0x03, 0, 9, 2, 0, 0, 0, 8])).unwrap();
        let (n, _) = tokio::time::timeout(Duration::from_secs(2), server.recv_from(&mut buf)).await.unwrap().unwrap();
        assert_eq!(&buf[n - 2..n], &[0, 8]);
    }

    /// When the browser's link is behind, the proxy holds back its acknowledgements and drops
    /// unreliable packets, then catches up once the link has taken what was waiting.
    #[tokio::test]
    async fn a_slow_link_holds_back_acknowledgements() {
        let _turn = ONE_AT_A_TIME.lock().await;
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let target = server.local_addr().unwrap();
        let (tx, mut rx) = unbounded_channel();
        let opts = Options { local_acks: true, queue_kb: 1 };
        let lease = connect(target, opts, LOCAL, tx).await.unwrap();
        lease.send(Bytes::from_static(b"open the link")).unwrap();
        let mut buf = [0u8; 2048];
        let (_, from) = server.recv_from(&mut buf).await.unwrap();

        let head = [0x4f, 0x45, 0x74, 0x03, 0, 1];
        let peer = [&head[..], &[0, 3, 0xff, 0xdc, 0, 1, 0, 9]].concat();
        let big = |seq: u8| [&head[..], &[0, 3, 0, seq, 1], &[7u8; 1500][..]].concat(); // channel 0
        let unreliable = [&head[..], &[1, 1, 0x32, 0, 0]].concat();

        // The peer id and the first big packet are acknowledged at once: nothing is waiting yet.
        server.send_to(&peer, from).await.unwrap();
        server.send_to(&big(1), from).await.unwrap();
        for _ in 0..2 {
            tokio::time::timeout(Duration::from_secs(2), server.recv_from(&mut buf)).await.unwrap().unwrap();
        }
        let held_one = rx.recv().await.unwrap();
        let held_peer = rx.recv().await.unwrap();
        assert_eq!(held_peer.len() + held_one.len() > 1024, true);

        // Now more than 1 KB is waiting for the link. The next reliable packet is passed on but not
        // acknowledged, and an unreliable one is dropped.
        server.send_to(&unreliable, from).await.unwrap();
        server.send_to(&big(2), from).await.unwrap();
        let second = tokio::time::timeout(Duration::from_secs(2), rx.recv()).await.unwrap().unwrap();
        assert_eq!(second.len(), 1511);
        assert!(
            tokio::time::timeout(Duration::from_millis(150), server.recv_from(&mut buf)).await.is_err(),
            "the acknowledgement should be held back"
        );
        assert!(rx.try_recv().is_err(), "the unreliable packet should have been dropped");

        // The link takes what was waiting, and the acknowledgement goes.
        drop((held_one, held_peer, second));
        let (n, _) = tokio::time::timeout(Duration::from_secs(2), server.recv_from(&mut buf))
            .await
            .expect("the held acknowledgement never came")
            .unwrap();
        assert_eq!(&buf[..n], &[0x4f, 0x45, 0x74, 0x03, 0, 9, 0, 0, 0, 0, 2]);
    }

    #[tokio::test]
    async fn datagrams_go_both_ways() {
        let _turn = ONE_AT_A_TIME.lock().await;
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let target = server.local_addr().unwrap();
        let (tx, mut rx) = unbounded_channel();
        let lease = connect(target, Options::default(), LOCAL, tx).await.unwrap();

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
        let a = connect(target, Options::default(), LOCAL, tx_a).await.unwrap();
        let b = connect(target, Options::default(), LOCAL, tx_b).await.unwrap();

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

    /// A datagram's channel is the byte at offset 6. Each of a player's three connections gets only its own.
    #[tokio::test]
    async fn channels_are_routed_by_the_header_byte() {
        let _turn = ONE_AT_A_TIME.lock().await;
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let target = server.local_addr().unwrap();
        let token = "aaaaaaaaaaaaaaaaaaaaaaaa";
        let (tx0, mut rx0) = unbounded_channel();
        let (tx2, mut rx2) = unbounded_channel();
        let c0 = connect_channel(target, Options::default(), LOCAL, token, 0, tx0).await.unwrap();
        let c2 = connect_channel(target, Options::default(), LOCAL, token, 2, tx2).await.unwrap();

        // both connections reach the server from the same address
        c0.send(Bytes::from_static(b"\x4f\x45\x74\x03\0\x01\0from0")).unwrap();
        c2.send(Bytes::from_static(b"\x4f\x45\x74\x03\0\x01\x02from2")).unwrap();
        let mut buf = [0u8; 64];
        let (n1, a1) = tokio::time::timeout(Duration::from_secs(2), server.recv_from(&mut buf)).await.unwrap().unwrap();
        let first = buf[..n1].to_vec();
        let (n2, a2) = tokio::time::timeout(Duration::from_secs(2), server.recv_from(&mut buf)).await.unwrap().unwrap();
        assert_eq!(a1, a2, "one UDP socket for the whole session");
        assert!(first.ends_with(b"from0") || buf[..n2].ends_with(b"from0"));

        // the server's replies go to the connection that owns the channel
        server.send_to(b"\x4f\x45\x74\x03\0\x01\x02to-two", a1).await.unwrap();
        server.send_to(b"\x4f\x45\x74\x03\0\x01\0to-zero", a1).await.unwrap();
        let got2 = tokio::time::timeout(Duration::from_secs(2), rx2.recv()).await.unwrap().unwrap();
        let got0 = tokio::time::timeout(Duration::from_secs(2), rx0.recv()).await.unwrap().unwrap();
        assert!(got2.ends_with(b"to-two") && got0.ends_with(b"to-zero"));
        assert!(tokio::time::timeout(Duration::from_millis(200), rx0.recv()).await.is_err(), "channel 0 saw nothing else");
        drop((c0, c2));
    }

    /// The same channel cannot be attached twice, a channel outside 0..2 is refused, and the slot
    /// comes back only when the last connection of the session goes.
    #[tokio::test]
    async fn sessions_are_checked_and_cleaned_up() {
        let _turn = ONE_AT_A_TIME.lock().await;
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let target = server.local_addr().unwrap();
        let before = OPEN_LINKS.load(Ordering::Relaxed);
        let token = "bbbbbbbbbbbbbbbbbbbbbbbb";
        let (a, _ra) = unbounded_channel();
        let (b, _rb) = unbounded_channel();
        let (c, _rc) = unbounded_channel();
        let (d, _rd) = unbounded_channel();
        let l0 = connect_channel(target, Options::default(), LOCAL, token, 0, a).await.unwrap();
        assert!(connect_channel(target, Options::default(), LOCAL, token, 0, b).await.is_err(), "channel 0 is taken");
        assert!(connect_channel(target, Options::default(), LOCAL, token, 3, c).await.is_err(), "no channel 3");
        assert!(connect_channel(target, Options::default(), LOCAL, "short", 1, d).await.is_err(), "token too short");
        assert_eq!(OPEN_LINKS.load(Ordering::Relaxed), before + 1, "one session is one slot");
        let (e, _re) = unbounded_channel();
        let l1 = connect_channel(target, Options::default(), LOCAL, token, 1, e).await.unwrap();
        assert_eq!(OPEN_LINKS.load(Ordering::Relaxed), before + 1);
        drop(l0);
        assert_eq!(OPEN_LINKS.load(Ordering::Relaxed), before + 1, "one connection is still there");
        drop(l1);
        assert_eq!(OPEN_LINKS.load(Ordering::Relaxed), before, "the last one frees the slot");
    }

    /// Closing a link gives its slot back.
    #[tokio::test]
    async fn closing_frees_the_slot() {
        let _turn = ONE_AT_A_TIME.lock().await;
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let target = server.local_addr().unwrap();
        let before = OPEN_LINKS.load(Ordering::Relaxed);
        let (tx, _rx) = unbounded_channel();
        let lease = connect(target, Options::default(), LOCAL, tx).await.unwrap();
        assert_eq!(OPEN_LINKS.load(Ordering::Relaxed), before + 1);
        drop(lease);
        assert_eq!(OPEN_LINKS.load(Ordering::Relaxed), before);
    }
}
