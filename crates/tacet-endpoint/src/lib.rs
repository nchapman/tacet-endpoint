//! OpenHome Media and Songcast audio endpoint powered by `tacet-audio` and `openhome-rs`.

pub mod coordinator;
pub mod http;
pub mod songcast;
pub mod ssdp;

use std::io::Write;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4, UdpSocket as StdUdpSocket};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use openhome_core::DeviceDescription;
use openhome_core::urn::{DEVICE_SOURCE_1, UPNP_ROOT_DEVICE};
use openhome_core::xml::encode_device_description;
use openhome_songcast::{
    SenderConfig, SongcastSender, SongcastUri, encode_sender_metadata, sender_channel_addr,
};
use tacet_audio::{EngineConfig, is_exclusive_target, validate_target};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::coordinator::{CoordinatorInit, EndpointCoordinator};
use crate::http::{ControllerFilter, HttpState, serve_http};
use crate::ssdp::{SsdpDevice, run_ssdp};

/// Configuration for hosting a `tacet-endpoint` instance.
#[derive(Debug, Clone)]
pub struct EndpointConfig {
    /// LAN IPv4:port or interface:port (e.g. `"en0:49152"`, `"127.0.0.1:0"`).
    pub listen: String,
    /// Optional trusted controller IPv4 or CIDR allowlist (comma-separated).
    /// When `None`, any LAN peer reaching the bound interface is accepted.
    pub controller: Option<String>,
    /// OpenHome room name advertised via `Product:1` (defaults to `name` if `None`/empty).
    pub room: Option<String>,
    /// Device friendly name.
    pub name: String,
    /// Optional explicit UUID (with or without `uuid:` prefix). Derived stably
    /// from the machine hostname when empty.
    pub uuid: String,
    /// Disable UDP multicast SSDP announcements and `M-SEARCH` responses.
    pub no_ssdp: bool,
    /// Disable OpenHome `Sender:1` multi-room Songcast leader rebroadcasting.
    pub no_sender: bool,
    /// Override the IPv4 advertised in SSDP announcements and description/HTTP URLs.
    /// Defaults to the `-serve` bind IP, or an outbound probe IP for wildcard binds.
    pub advertise_host: Option<Ipv4Addr>,
    /// Explicit local IPv4 for the Songcast sender socket bind and the receiver
    /// interface. Defaults to the `-serve` bind IP.
    pub songcast_interface: Option<Ipv4Addr>,
    /// Bind the Songcast sender as a multicast OHM channel instead of unicast,
    /// advertising `ohm://239.253.<hi>.<lo>:51970` for `sender_channel_addr(channel)`.
    pub songcast_channel: Option<u16>,
    /// Whether network control points may load `file://` or local filesystem paths.
    /// Defaults to `false` (HTTP/HTTPS URIs only).
    pub allow_local_files: bool,
    /// Audio output device ID (`"auto"`, `"null"`, `"coreaudio/<uid>"`, etc.).
    pub audio_device: String,
    /// Request exclusive hardware mode.
    pub exclusive: bool,
    /// Optional explicit initial volume (0..=100).
    pub initial_volume: Option<u8>,
    /// Suppress operational stderr logs.
    pub quiet: bool,
}

impl Default for EndpointConfig {
    fn default() -> Self {
        Self {
            listen: String::new(),
            controller: None,
            room: None,
            name: "Tacet Endpoint".into(),
            uuid: String::new(),
            no_ssdp: false,
            no_sender: false,
            advertise_host: None,
            songcast_interface: None,
            songcast_channel: None,
            allow_local_files: false,
            audio_device: "auto".into(),
            exclusive: false,
            initial_volume: None,
            quiet: false,
        }
    }
}

/// Resolved bind address and concrete IPv4 advertise address.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ListenBinding {
    pub bind_addr: SocketAddrV4,
    pub advertise_ip: Ipv4Addr,
}

/// Resolve `"IP:PORT"` or `"IFACE:PORT"` (e.g. `"en0:49152"`, `"0.0.0.0:49152"`,
/// `"127.0.0.1:0"`) into concrete bind and advertise IPv4 addresses.
pub fn resolve_listen(raw: &str) -> Result<ListenBinding, String> {
    let raw = raw.trim();
    let (host, port_s) = raw
        .rsplit_once(':')
        .ok_or_else(|| format!("invalid -serve address {raw:?}: expected IP:PORT or IFACE:PORT"))?;
    let port: u16 = port_s
        .parse()
        .map_err(|_| format!("invalid port in -serve {raw:?}"))?;

    if let Ok(ip) = host.parse::<Ipv4Addr>() {
        let advertise_ip = if ip.is_unspecified() {
            default_outbound_ipv4()
        } else {
            ip
        };
        return Ok(ListenBinding {
            bind_addr: SocketAddrV4::new(ip, port),
            advertise_ip,
        });
    }

    let ifaces = if_addrs::get_if_addrs().map_err(|e| format!("list network interfaces: {e}"))?;
    for iface in ifaces {
        if iface.name == host
            && let IpAddr::V4(v4) = iface.ip()
            && !v4.is_unspecified()
        {
            return Ok(ListenBinding {
                bind_addr: SocketAddrV4::new(v4, port),
                advertise_ip: v4,
            });
        }
    }
    Err(format!("network interface {host:?} has no IPv4 address"))
}

fn default_outbound_ipv4() -> Ipv4Addr {
    if let Ok(sock) = StdUdpSocket::bind("0.0.0.0:0")
        && sock.connect("192.0.2.1:80").is_ok()
        && let Ok(SocketAddr::V4(v4)) = sock.local_addr()
        && !v4.ip().is_unspecified()
    {
        return *v4.ip();
    }
    Ipv4Addr::LOCALHOST
}

/// Derive a stable OpenHome UDN (`uuid:...`) from an explicit UUID or the machine hostname.
pub fn resolve_udn(explicit: &str) -> Result<String, String> {
    let raw = explicit
        .trim()
        .strip_prefix("uuid:")
        .unwrap_or(explicit.trim());
    if !raw.is_empty() {
        let u = Uuid::parse_str(raw).map_err(|e| format!("invalid -uuid {explicit:?}: {e}"))?;
        return Ok(format!("uuid:{u}"));
    }
    let host = hostname_str();
    let u = Uuid::new_v5(
        &Uuid::NAMESPACE_DNS,
        format!("tacet-endpoint.{host}").as_bytes(),
    );
    Ok(format!("uuid:{u}"))
}

fn hostname_str() -> String {
    #[cfg(unix)]
    {
        let mut buf = [0u8; 256];
        let rc = unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) };
        if rc == 0 {
            let len = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
            if let Ok(s) = std::str::from_utf8(&buf[..len]) {
                let trimmed = s.trim();
                if !trimmed.is_empty() {
                    return trimmed.to_string();
                }
            }
        }
    }
    std::env::var("HOSTNAME")
        .or_else(|_| std::env::var("COMPUTERNAME"))
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "tacet-endpoint".into())
}

/// Running OpenHome + Songcast endpoint handle.
pub struct RunningEndpoint {
    local_addr: SocketAddr,
    openhome_udn: String,
    openhome_url: String,
    sender_uri: Option<String>,
    coordinator: Arc<EndpointCoordinator>,
    sender: Option<Arc<SongcastSender>>,
    shutdown_tx: watch::Sender<bool>,
    shutdown_done: AtomicBool,
    monitor_task: Option<JoinHandle<()>>,
    http_task: Option<JoinHandle<()>>,
    ssdp_task: Option<JoinHandle<()>>,
}

impl RunningEndpoint {
    /// Start the endpoint and return a handle to its bound URLs and lifecycle.
    pub async fn start(cfg: EndpointConfig) -> Result<Self, String> {
        let name = cfg.name.trim().to_string();
        if name.is_empty() {
            return Err("renderer name cannot be empty".into());
        }
        let room = cfg
            .room
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(&name)
            .to_string();

        let filter = match cfg.controller.as_deref() {
            Some(s) => Some(Arc::new(ControllerFilter::parse(s)?)),
            None => None,
        };

        let binding = resolve_listen(&cfg.listen)?;
        let advertise_ip = cfg.advertise_host.unwrap_or(binding.advertise_ip);
        let songcast_interface = match cfg.songcast_interface {
            Some(iface) => {
                if !iface.is_unspecified() {
                    let ifaces = if_addrs::get_if_addrs()
                        .map_err(|e| format!("list network interfaces: {e}"))?;
                    if !ifaces
                        .iter()
                        .any(|i| matches!(i.ip(), IpAddr::V4(v4) if v4 == iface))
                    {
                        return Err(format!(
                            "-songcast-interface {iface} is not assigned to any local interface"
                        ));
                    }
                }
                iface
            }
            None => *binding.bind_addr.ip(),
        };
        let openhome_udn = resolve_udn(&cfg.uuid)?;
        validate_target(&cfg.audio_device)?;

        let exclusive = is_exclusive_target(&cfg.audio_device, cfg.exclusive);
        if let Some(v) = cfg.initial_volume
            && v > 100
        {
            return Err("initial volume must be 0-100".into());
        }

        let runtime = tokio::runtime::Handle::current();

        // Bind optional Songcast Sender before coordinator init.
        let (sender, sender_uri, sender_metadata, sender_multicast) = if !cfg.no_sender {
            let (bind_addr, sc_advertise_ip) = match cfg.songcast_channel {
                Some(channel) => (sender_channel_addr(channel), None),
                None => (
                    SocketAddrV4::new(binding.bind_addr.ip().to_owned(), 0),
                    Some(advertise_ip),
                ),
            };
            let sc_sender = SongcastSender::bind(SenderConfig {
                bind_addr,
                advertise_ip: sc_advertise_ip,
                interface: songcast_interface,
                ..SenderConfig::default()
            })
            .await
            .map_err(|e| format!("bind Songcast sender: {e}"))?;
            let sc_uri = sc_sender.uri();
            let uri_str = sc_uri.to_string();
            let sc_multicast = matches!(sc_uri, SongcastUri::Multicast(_));
            let meta = encode_sender_metadata(&room, &uri_str, sc_multicast, None);
            (Some(Arc::new(sc_sender)), Some(uri_str), meta, sc_multicast)
        } else {
            (None, None, String::new(), false)
        };

        let (coordinator, channels) = EndpointCoordinator::new(CoordinatorInit {
            room: room.clone(),
            name: name.clone(),
            allow_local_files: cfg.allow_local_files,
            songcast_interface,
            sender: sender.clone(),
            sender_metadata,
            sender_zone_uri: sender_uri.clone().unwrap_or_default(),
            sender_multicast,
            engine_config: EngineConfig {
                audio_device: cfg.audio_device.clone(),
                exclusive,
                initial_volume: cfg.initial_volume,
            },
            runtime,
            quiet: cfg.quiet,
        })?;

        let oh_registry = coordinator.build_openhome_registry();
        let oh_friendly_name = if room != name {
            format!("{room} ({name})")
        } else {
            name.clone()
        };
        let oh_description = DeviceDescription {
            url_base: None,
            device_type: DEVICE_SOURCE_1.to_string(),
            friendly_name: oh_friendly_name,
            manufacturer: "Tacet".to_string(),
            manufacturer_url: Some("https://github.com/nchapman/tacet-endpoint".to_string()),
            model_description: Some("Tacet Audiophile OpenHome Endpoint".to_string()),
            model_name: "Tacet Endpoint".to_string(),
            model_number: Some(env!("CARGO_PKG_VERSION").to_string()),
            model_url: Some("https://github.com/nchapman/tacet-endpoint".to_string()),
            serial_number: None,
            udn: openhome_udn.clone(),
            presentation_url: None,
            services: oh_registry.service_descriptions(),
        };
        let oh_description_xml = Bytes::from(encode_device_description(&oh_description));

        let listener = TcpListener::bind(SocketAddr::V4(binding.bind_addr))
            .await
            .map_err(|e| format!("listen on {}: {e}", binding.bind_addr))?;
        let local_addr = listener
            .local_addr()
            .map_err(|e| format!("local_addr: {e}"))?;

        let base_url = format!("http://{advertise_ip}:{}", local_addr.port());
        let openhome_url = format!("{base_url}/description.xml");
        let server_header = Arc::new(format!(
            "{}/1.0 UPnP/1.1 tacet-endpoint/{}",
            std::env::consts::OS,
            env!("CARGO_PKG_VERSION")
        ));

        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let monitor_task = tokio::spawn(Arc::clone(&coordinator).run_monitor(
            channels.player_rx,
            channels.songcast_rx,
            shutdown_rx.clone(),
        ));

        let http_state = HttpState {
            oh_description_xml,
            oh_registry: oh_registry.clone(),
            coordinator: Arc::clone(&coordinator),
            filter,
            server_header: Arc::clone(&server_header),
        };
        let http_task = tokio::spawn(serve_http(listener, http_state, shutdown_rx.clone()));

        let ssdp_task = if !cfg.no_ssdp {
            let mut oh_targets = vec![
                UPNP_ROOT_DEVICE.to_string(),
                openhome_udn.clone(),
                DEVICE_SOURCE_1.to_string(),
            ];
            for urn in oh_registry.service_type_urns() {
                oh_targets.push(urn.to_string());
            }
            let device = SsdpDevice {
                udn: openhome_udn.clone(),
                location: openhome_url.clone(),
                targets: oh_targets,
            };

            let hdr = (*server_header).clone();
            let rx = shutdown_rx.clone();
            let quiet = cfg.quiet;
            Some(tokio::spawn(async move {
                if let Err(e) = run_ssdp(device, advertise_ip, hdr, rx).await
                    && !quiet
                {
                    eprintln!("tacet-endpoint: SSDP error: {e}");
                }
            }))
        } else {
            None
        };

        Ok(Self {
            local_addr,
            openhome_udn,
            openhome_url,
            sender_uri,
            coordinator,
            sender,
            shutdown_tx,
            shutdown_done: AtomicBool::new(false),
            monitor_task: Some(monitor_task),
            http_task: Some(http_task),
            ssdp_task,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub fn openhome_udn(&self) -> &str {
        &self.openhome_udn
    }

    pub fn openhome_url(&self) -> &str {
        &self.openhome_url
    }

    pub fn sender_uri(&self) -> Option<&str> {
        self.sender_uri.as_deref()
    }

    /// Gracefully stop HTTP, SSDP, monitor task, audio playback, and Songcast sender.
    /// In-flight SOAP actions are allowed to finish even if their HTTP connections time out.
    pub async fn shutdown(mut self) {
        let _ = self.shutdown_tx.send(true);
        // Drain network & monitor tasks first so no in-flight SOAP call can
        // re-open playback after `coordinator.shutdown()` runs.
        if let Some(t) = self.ssdp_task.take() {
            let _ = t.await;
        }
        if let Some(t) = self.http_task.take() {
            let _ = t.await;
        }
        if let Some(t) = self.monitor_task.take() {
            let _ = t.await;
        }
        if !self.shutdown_done.swap(true, Ordering::AcqRel) {
            let coord = Arc::clone(&self.coordinator);
            let _ = tokio::task::spawn_blocking(move || coord.shutdown()).await;
        }
        if let Some(mut sender) = self.sender.take() {
            // Wait briefly for any in-flight Songcast tap command to finish.
            for _ in 0..20 {
                match Arc::try_unwrap(sender) {
                    Ok(owned) => {
                        owned.shutdown().await;
                        break;
                    }
                    Err(shared) => {
                        sender = shared;
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    }
                }
            }
        }
    }
}

impl Drop for RunningEndpoint {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
        if !self.shutdown_done.swap(true, Ordering::AcqRel) {
            self.coordinator.shutdown();
        }
    }
}

/// Start `tacet-endpoint` and run until `shutdown_rx` becomes `true`.
pub async fn serve<W: Write>(
    cfg: EndpointConfig,
    mut shutdown_rx: watch::Receiver<bool>,
    out: &mut W,
) -> Result<(), String> {
    let controller_label = cfg
        .controller
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("any")
        .to_string();
    let room_label = cfg
        .room
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(cfg.name.trim())
        .to_string();
    let name_label = cfg.name.trim().to_string();
    let ssdp_enabled = !cfg.no_ssdp;

    let endpoint = RunningEndpoint::start(cfg).await?;

    let _ = writeln!(out, "{name_label} ({})", endpoint.openhome_udn());
    let _ = writeln!(out, "TACET_OPENHOME_URL={}", endpoint.openhome_url());
    if let Some(sc) = endpoint.sender_uri() {
        let _ = writeln!(out, "TACET_SONGCAST_URL={sc}");
    }
    let _ = writeln!(
        out,
        "Room: {room_label} · Controller: {controller_label} · SSDP: {ssdp_enabled} · Engine: tacet-audio"
    );
    let _ = out.flush();

    while !*shutdown_rx.borrow() {
        if shutdown_rx.changed().await.is_err() {
            break;
        }
    }

    endpoint.shutdown().await;
    Ok(())
}
