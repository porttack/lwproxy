use anyhow::Context;
use config::Config;
use rustls::pki_types::CertificateDer;
use rustls::pki_types::PrivateKeyDer;
use serde::Deserialize;
use std::fs;
use std::io;
use std::net::IpAddr;
use std::net::SocketAddr;
use std::path;
use std::sync::Arc;
use std::sync::OnceLock;

pub static SETTINGS: OnceLock<Arc<Settings>> = OnceLock::new();

#[derive(Debug, Deserialize)]
pub struct ServeConfig {
    pub protocol: String,
    pub bind_address: SocketAddr,
    pub tls_cert: Option<path::PathBuf>,
    pub tls_key: Option<path::PathBuf>,
}

/// An ordinary Luanti server, on a real UDP address, that browsers may reach through this proxy.
/// A browser that DIALs `port` on the proxy is connected to `target`, and nothing else.
#[derive(Debug, Deserialize)]
pub struct UpstreamConfig {
    pub port: u16,
    pub target: SocketAddr,
    /// Acknowledge the server's reliable packets here instead of waiting for the browser to, and
    /// drop the copies it sends when an acknowledgement is slow. Set it only when every browser
    /// reaches this proxy over WebSocket. WebTransport datagrams can be lost, and this would
    /// then lose packets for good.
    #[serde(default)]
    pub local_acks: bool,
    /// With `local_acks`: when more than this many kilobytes are waiting for a browser's link, hold
    /// back acknowledgements and drop unreliable packets until it has gone down.
    #[serde(default = "default_queue_kb")]
    pub queue_kb: usize,
}

fn default_queue_kb() -> usize {
    128
}

#[derive(Debug, Deserialize)]
pub struct HttpProxyConfig {
    pub allowed_hosts: Vec<String>,
}
/// Another web server whose pages share this address and certificate: requests under `prefix`
/// are passed to it, over plain HTTP, with the prefix taken off. It is told the caller's
/// address in X-Forwarded-For. Only used with `site_dir`.
#[derive(Debug, Deserialize)]
pub struct ForwardConfig {
    /// Such as "/dashboard/". It starts and ends with a slash.
    pub prefix: String,
    /// Keep this on this computer (127.0.0.1): the connection to it is not encrypted.
    pub target: SocketAddr,
}

/// The internet-facing UDP ports for desktop/android clients
#[derive(Debug, Deserialize)]
pub struct InviteConfig {
    /// The address at which desktop/mobile players may reach this proxy over
    /// the internet. This, along with the port, is shown to players.
    /// If not specified, games cannot be opened to the internet.
    pub public_host: Option<String>,
    /// Inclusive range of UDP ports to pick from. These face the internet
    /// directly, so must not be firewalled. If omitted, the OS chooses.
    pub port_range: Option<(u16, u16)>,
    /// Every IP address of every proxy in the group, this one included.
    /// Proxies refuse to forward connections to each other, because
    /// doing so would obscure the origin's IP. Instead, when web clients
    /// detect that they are connecting to an open UDP port on a proxy,
    /// they connect directly using the DIAL command.
    #[serde(default)]
    pub peer_proxies: Vec<IpAddr>,
}

#[derive(Debug, Deserialize)]
pub struct Settings {
    pub serve: Vec<ServeConfig>,
    // Hosts that the HTTP proxy will allow
    pub http_proxy: HttpProxyConfig,
    // Ports used to let desktop Luanti reach a game hosted in a browser
    pub invite: Option<InviteConfig>,
    // Real Luanti servers that browsers may reach, one entry per server. Empty by default.
    #[serde(default)]
    pub upstream: Vec<UpstreamConfig>,
    /// How often, in seconds, to write a STATS line to the log. 0 turns it off.
    #[serde(default = "default_stats_interval")]
    pub stats_interval_secs: u64,
    /// A folder of static files, served on the WebSocket listeners' ports to any request that is
    /// not a WebSocket upgrade. With it, one address gives a classroom page and the proxy.
    #[serde(default)]
    pub site_dir: Option<path::PathBuf>,
    /// Part of the site that comes from another web server instead of the folder.
    #[serde(default)]
    pub forward: Option<ForwardConfig>,
    /// The file served for "/" from `site_dir`.
    #[serde(default = "default_site_index")]
    pub site_index: String,
}

fn default_site_index() -> String {
    "index.html".to_string()
}

fn default_stats_interval() -> u64 {
    30
}

impl Settings {
    pub fn load(path: path::PathBuf) -> anyhow::Result<()> {
        let settings = Config::builder()
            .add_source(config::File::from(path))
            .build()?;
        let settings: Settings = settings.try_deserialize()?;
        if let Some(forward) = &settings.forward {
            let p = &forward.prefix;
            anyhow::ensure!(
                p.len() > 2 && p.starts_with('/') && p.ends_with('/'),
                "forward.prefix must look like \"/dashboard/\""
            );
        }
        SETTINGS.get_or_init(|| Arc::new(settings));
        Ok(())
    }

    pub fn get() -> Arc<Settings> {
        match SETTINGS.get() {
            Some(settings) => settings.clone(),
            None => panic!("Settings uninitialized"),
        }
    }
}

pub struct TLSCert {
    pub chain: Vec<CertificateDer<'static>>,
    pub key: PrivateKeyDer<'static>,
}

impl Clone for TLSCert {
    fn clone(&self) -> Self {
        TLSCert {
            chain: self.chain.clone(),
            key: self.key.clone_key(),
        }
    }
}

impl ServeConfig {
    pub fn read_certs(&self) -> anyhow::Result<TLSCert> {
        let tls_cert = self
            .tls_cert
            .as_ref()
            .ok_or_else(|| anyhow::format_err!("tls_cert missing"))?;
        let tls_key = self
            .tls_key
            .as_ref()
            .ok_or_else(|| anyhow::format_err!("tls_key missing"))?;

        // Read PEM certificate chain
        let chain = fs::File::open(tls_cert)
            .with_context(|| format!("failed to open {}", tls_cert.display()))?;
        let mut chain = io::BufReader::new(chain);

        let chain: Vec<CertificateDer> = rustls_pemfile::certs(&mut chain)
            .collect::<Result<_, _>>()
            .with_context(|| format!("failed to load certs from {}", tls_cert.display()))?;

        anyhow::ensure!(
            !chain.is_empty(),
            "certificate chain is empty in {}",
            tls_cert.display()
        );

        // Read PEM private key
        let keys = fs::File::open(tls_key)
            .with_context(|| format!("failed to open {}", tls_key.display()))?;

        // Read PEM private key
        let key = rustls_pemfile::private_key(&mut io::BufReader::new(keys))
            .context("failed to read private key")?
            .context("empty private key")?;
        Ok(TLSCert { chain, key })
    }
}

impl UpstreamConfig {
    pub fn options(&self) -> crate::service::net::upstream::Options {
        crate::service::net::upstream::Options { local_acks: self.local_acks, queue_kb: self.queue_kb }
    }
}
