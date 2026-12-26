//! What the bridge to the Luanti server can tell you about each student's link.
//!
//! Every bridged player has a `LinkStats`. Every `stats_interval_secs` (30 by default, 0 turns it
//! off) the proxy writes one `STATS {json}` line to its log: how many players, how much data went each
//! way, how many packets were dropped or held back, how long the queue for the slowest links got, and
//! the round trip time to the browsers. When a player's link closes it writes a `LINK {json}` line
//! with that player's totals. The round trip time is the time between passing a reliable packet to
//! the browser and the browser's acknowledgement of it, so it includes the time the packet waited in
//! the proxy's queue: it is what the student's game feels, not the speed of the network alone.
//!
//! The lines hold addresses, never player names. Read them with `tools/telemetry` in luanti-classroom.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub struct LinkStats {
    id: u64,
    ip: IpAddr,
    started: Instant,
    /// Bytes passed to the browser, and bytes received from it.
    pub to_browser: AtomicU64,
    pub from_browser: AtomicU64,
    /// Copies of reliable packets that were dropped.
    pub dups: AtomicU64,
    /// Unreliable packets dropped because the browser's link was behind.
    pub unreliable_dropped: AtomicU64,
    /// Acknowledgements held back because the browser's link was behind.
    pub acks_held: AtomicU64,
    /// The most bytes waiting for the browser's link since the last report, and ever.
    queue_peak: AtomicUsize,
    queue_peak_ever: AtomicUsize,
    /// Round trip to the browser in microseconds: a running average, the largest since the last
    /// report, the largest ever, and how many samples there have been.
    rtt_avg_us: AtomicU64,
    rtt_max_us: AtomicU64,
    rtt_max_ever_us: AtomicU64,
    rtt_samples: AtomicU64,
    /// Totals at the last report, to work out what happened since.
    seen: Mutex<[u64; 5]>,
}

static LINKS: LazyLock<Mutex<HashMap<u64, Arc<LinkStats>>>> = LazyLock::new(Default::default);
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

pub fn register(ip: IpAddr) -> Arc<LinkStats> {
    let s = Arc::new(LinkStats {
        id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
        ip,
        started: Instant::now(),
        to_browser: Default::default(),
        from_browser: Default::default(),
        dups: Default::default(),
        unreliable_dropped: Default::default(),
        acks_held: Default::default(),
        queue_peak: Default::default(),
        queue_peak_ever: Default::default(),
        rtt_avg_us: Default::default(),
        rtt_max_us: Default::default(),
        rtt_max_ever_us: Default::default(),
        rtt_samples: Default::default(),
        seen: Default::default(),
    });
    LINKS.lock().unwrap().insert(s.id, s.clone());
    s
}

impl LinkStats {
    pub fn queue(&self, bytes: usize) {
        self.queue_peak.fetch_max(bytes, Ordering::Relaxed);
        self.queue_peak_ever.fetch_max(bytes, Ordering::Relaxed);
    }

    pub fn rtt(&self, d: Duration) {
        let us = d.as_micros() as u64;
        let n = self.rtt_samples.fetch_add(1, Ordering::Relaxed);
        let old = self.rtt_avg_us.load(Ordering::Relaxed);
        self.rtt_avg_us.store(if n == 0 { us } else { (old * 7 + us) / 8 }, Ordering::Relaxed);
        self.rtt_max_us.fetch_max(us, Ordering::Relaxed);
        self.rtt_max_ever_us.fetch_max(us, Ordering::Relaxed);
    }

    /// The link has closed: write its totals and forget it.
    pub fn close(&self) {
        if LINKS.lock().unwrap().remove(&self.id).is_none() {
            return;
        }
        log::info!(
            "LINK {{\"id\":{},\"ip\":\"{}\",\"secs\":{},\"to_browser_kb\":{},\"from_browser_kb\":{},\"dups\":{},\"unreliable_dropped\":{},\"acks_held\":{},\"queue_peak_kb\":{},\"rtt_avg_ms\":{},\"rtt_max_ms\":{},\"rtt_samples\":{}}}",
            self.id,
            self.ip,
            self.started.elapsed().as_secs(),
            self.to_browser.load(Ordering::Relaxed) / 1024,
            self.from_browser.load(Ordering::Relaxed) / 1024,
            self.dups.load(Ordering::Relaxed),
            self.unreliable_dropped.load(Ordering::Relaxed),
            self.acks_held.load(Ordering::Relaxed),
            self.queue_peak_ever.load(Ordering::Relaxed) / 1024,
            self.rtt_avg_us.load(Ordering::Relaxed) / 1000,
            self.rtt_max_ever_us.load(Ordering::Relaxed) / 1000,
            self.rtt_samples.load(Ordering::Relaxed),
        );
    }
}

/// Write a `STATS` line every `interval` for as long as the proxy runs.
pub async fn report_loop(interval: Duration) {
    let mut tick = tokio::time::interval(interval);
    tick.tick().await;
    loop {
        tick.tick().await;
        let links: Vec<Arc<LinkStats>> = LINKS.lock().unwrap().values().cloned().collect();
        if links.is_empty() {
            continue;
        }
        log::info!("{}", report(&links));
    }
}

fn percentile(sorted: &[u64], p: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    sorted[((sorted.len() as f64 * p) as usize).min(sorted.len() - 1)]
}

/// The `STATS` line for these links. What it counts as "since the last report" is reset by building it.
fn report(links: &[Arc<LinkStats>]) -> String {
    let mut out = [0u64; 5]; // to browser, from browser, dups, unreliable dropped, acks held
    let mut qpeak = 0usize;
    let mut rtts: Vec<u64> = Vec::new();
    let mut rows: Vec<(u64, u64, usize, &Arc<LinkStats>)> = Vec::new(); // worst rtt this interval, avg, queue
    for l in links {
        let now = [
            l.to_browser.load(Ordering::Relaxed),
            l.from_browser.load(Ordering::Relaxed),
            l.dups.load(Ordering::Relaxed),
            l.unreliable_dropped.load(Ordering::Relaxed),
            l.acks_held.load(Ordering::Relaxed),
        ];
        let mut seen = l.seen.lock().unwrap();
        for i in 0..5 {
            out[i] += now[i] - seen[i];
        }
        *seen = now;
        let q = l.queue_peak.swap(0, Ordering::Relaxed);
        qpeak = qpeak.max(q);
        let rmax = l.rtt_max_us.swap(0, Ordering::Relaxed);
        let ravg = l.rtt_avg_us.load(Ordering::Relaxed);
        if l.rtt_samples.load(Ordering::Relaxed) > 0 {
            rtts.push(ravg / 1000);
        }
        rows.push((rmax, ravg, q, l));
    }
    rtts.sort_unstable();
    rows.sort_by(|a, b| b.0.cmp(&a.0).then(b.2.cmp(&a.2)));
    let worst: Vec<String> = rows
        .iter()
        .take(3)
        .map(|(rmax, ravg, q, l)| {
            format!(
                "{{\"id\":{},\"ip\":\"{}\",\"rtt_avg_ms\":{},\"rtt_max_ms\":{},\"queue_peak_kb\":{}}}",
                l.id,
                l.ip,
                ravg / 1000,
                rmax / 1000,
                q / 1024
            )
        })
        .collect();
    let t = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0);
    format!(
        "STATS {{\"t\":{},\"links\":{},\"to_browser_kb\":{},\"from_browser_kb\":{},\"dups\":{},\"unreliable_dropped\":{},\"acks_held\":{},\"queue_peak_kb\":{},\"rtt_avg_ms\":{{\"p50\":{},\"p90\":{},\"max\":{}}},\"worst\":[{}]}}",
        t,
        links.len(),
        out[0] / 1024,
        out[1] / 1024,
        out[2],
        out[3],
        out[4],
        qpeak / 1024,
        percentile(&rtts, 0.5),
        percentile(&rtts, 0.9),
        rtts.last().copied().unwrap_or(0),
        worst.join(",")
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_report_counts_what_happened_since_the_last_one() {
        let a = register("10.0.0.5".parse().unwrap());
        a.to_browser.fetch_add(10 * 1024, Ordering::Relaxed);
        a.queue(300 * 1024);
        a.rtt(Duration::from_millis(40));
        a.rtt(Duration::from_millis(120));
        let line = report(&[a.clone()]);
        assert!(line.contains("\"to_browser_kb\":10,"), "{}", line);
        assert!(line.contains("\"queue_peak_kb\":300,"), "{}", line);
        assert!(line.contains("\"ip\":\"10.0.0.5\""), "{}", line);
        assert!(line.contains("\"rtt_max_ms\":120"), "{}", line);
        a.to_browser.fetch_add(2 * 1024, Ordering::Relaxed);
        let again = report(&[a.clone()]);
        assert!(again.contains("\"to_browser_kb\":2,"), "{}", again);
        assert!(again.contains("\"queue_peak_kb\":0,"), "{}", again);
        a.close();
        a.close(); // closing twice writes nothing the second time
    }

    #[test]
    fn the_average_follows_the_samples() {
        let a = register("10.0.0.6".parse().unwrap());
        a.rtt(Duration::from_millis(80));
        assert_eq!(a.rtt_avg_us.load(Ordering::Relaxed), 80_000);
        a.rtt(Duration::from_millis(160));
        assert_eq!(a.rtt_avg_us.load(Ordering::Relaxed), (80_000 * 7 + 160_000) / 8);
        a.close();
    }
}
