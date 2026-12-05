//! End-to-end integration tests exercising `tacet-endpoint` over real loopback
//! HTTP/SOAP/GENA and Songcast UDP sockets using `openhome-client`.

use std::convert::Infallible;
use std::f64::consts::PI;
use std::fs;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use openhome_client::{ClientError, EventListener, OpenHomeDevice, PlaylistClient};
use openhome_core::urn::SERVICE_VOLUME_1;
use openhome_core::{Fault, ReceiverState, SourceType, TransportState};
use tacet_endpoint::http::ControllerFilter;
use tacet_endpoint::{EndpointConfig, RunningEndpoint, resolve_listen, resolve_udn};
use tokio::net::{TcpListener, TcpStream};

fn build_wav_bytes(sample_rate: u32, frames: usize, freq_hz: f64) -> Vec<u8> {
    let channels: u16 = 2;
    let bits: u16 = 16;
    let data_bytes = (frames * channels as usize * 2) as u32;
    let mut out = Vec::with_capacity(44 + data_bytes as usize);
    out.extend_from_slice(b"RIFF");
    out.extend_from_slice(&(36 + data_bytes).to_le_bytes());
    out.extend_from_slice(b"WAVEfmt ");
    out.extend_from_slice(&16u32.to_le_bytes());
    out.extend_from_slice(&1u16.to_le_bytes()); // PCM
    out.extend_from_slice(&channels.to_le_bytes());
    out.extend_from_slice(&sample_rate.to_le_bytes());
    out.extend_from_slice(&(sample_rate * channels as u32 * 2).to_le_bytes());
    out.extend_from_slice(&(channels * 2).to_le_bytes());
    out.extend_from_slice(&bits.to_le_bytes());
    out.extend_from_slice(b"data");
    out.extend_from_slice(&data_bytes.to_le_bytes());
    for i in 0..frames {
        let s = ((2.0 * PI * freq_hz * i as f64 / sample_rate as f64).sin() * 14_000.0) as i16;
        out.extend_from_slice(&s.to_le_bytes());
        out.extend_from_slice(&s.to_le_bytes());
    }
    out
}

async fn spawn_wav_server(wav_a: Vec<u8>, wav_b: Vec<u8>) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let a = Bytes::from(wav_a);
    let b = Bytes::from(wav_b);

    let handle = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let a = a.clone();
            let b = b.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let a = a.clone();
                    let b = b.clone();
                    async move {
                        let data = match req.uri().path() {
                            "/a.wav" => a,
                            "/b.wav" => b,
                            _ => {
                                return Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(StatusCode::NOT_FOUND)
                                        .body(Full::new(Bytes::new()))
                                        .unwrap(),
                                );
                            }
                        };
                        let range_hdr = req
                            .headers()
                            .get("range")
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string);
                        if let Some(r) = range_hdr
                            && let Some(spec) = r.strip_prefix("bytes=")
                            && let Some((s, e)) = spec.split_once('-')
                            && let Ok(start) = s.parse::<usize>()
                        {
                            let end = e
                                .parse::<usize>()
                                .ok()
                                .map(|v| v.min(data.len().saturating_sub(1)))
                                .unwrap_or_else(|| data.len().saturating_sub(1));
                            if start <= end && start < data.len() {
                                let slice = data.slice(start..=end);
                                return Ok(Response::builder()
                                    .status(StatusCode::PARTIAL_CONTENT)
                                    .header("Content-Type", "audio/wav")
                                    .header("Accept-Ranges", "bytes")
                                    .header(
                                        "Content-Range",
                                        format!("bytes {start}-{end}/{}", data.len()),
                                    )
                                    .header("Content-Length", slice.len().to_string())
                                    .body(Full::new(slice))
                                    .unwrap());
                            }
                        }
                        Ok(Response::builder()
                            .status(StatusCode::OK)
                            .header("Content-Type", "audio/wav")
                            .header("Accept-Ranges", "bytes")
                            .header("Content-Length", data.len().to_string())
                            .body(Full::new(data))
                            .unwrap())
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });

    (format!("http://{addr}"), handle)
}

async fn http_status(addr: SocketAddr, method: Method, path: &str) -> StatusCode {
    let stream = TcpStream::connect(addr).await.unwrap();
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let req = Request::builder()
        .method(method)
        .uri(path)
        .header("Host", addr.to_string())
        .body(Full::new(Bytes::new()))
        .unwrap();
    sender.send_request(req).await.unwrap().status()
}

#[tokio::test]
async fn openhome_playlist_gapless_playback_and_volume() {
    let wav_a = build_wav_bytes(44_100, 11_025, 440.0); // 250 ms
    let wav_b = build_wav_bytes(44_100, 11_025, 880.0); // 250 ms
    let (base_url, srv) = spawn_wav_server(wav_a, wav_b).await;

    let endpoint = RunningEndpoint::start(EndpointConfig {
        listen: "127.0.0.1:0".into(),
        room: Some("Listening Room".into()),
        name: "Desk DAC".into(),
        no_ssdp: true,
        audio_device: "null".into(),
        initial_volume: Some(60),
        quiet: true,
        ..EndpointConfig::default()
    })
    .await
    .unwrap();

    let dev = OpenHomeDevice::connect(endpoint.openhome_url())
        .await
        .unwrap();

    // Product metadata and sources (Playlist and Songcast).
    let product = dev.product().unwrap();
    let pinfo = product.product().await.unwrap();
    assert_eq!(pinfo.room, "Listening Room");
    assert_eq!(pinfo.name, "Desk DAC");
    let sources = product.source_xml().await.unwrap();
    assert_eq!(sources.len(), 2);
    assert_eq!(sources[0].source_type, SourceType::Playlist);
    assert_eq!(sources[1].source_type, SourceType::Receiver);
    assert!(product.set_source_index(2).await.is_err());

    // Volume control works and rejects non-zero balance with SOAP fault.
    let vol = dev.volume().unwrap();
    assert_eq!(vol.volume().await.unwrap(), 60);
    vol.set_volume(75).await.unwrap();
    assert_eq!(vol.volume().await.unwrap(), 75);
    vol.volume_inc().await.unwrap();
    assert_eq!(vol.volume().await.unwrap(), 76);
    vol.volume_dec().await.unwrap();
    assert_eq!(vol.volume().await.unwrap(), 75);
    vol.set_mute(true).await.unwrap();
    assert!(vol.mute().await.unwrap());
    vol.set_mute(false).await.unwrap();
    assert!(vol.set_balance(1).await.is_err());

    // Playlist rejects file:// URIs over the network.
    let playlist = dev.playlist().unwrap();
    assert!(playlist.insert(0, "file:///etc/passwd", "").await.is_err());

    // Insert two tracks and play gaplessly to completion.
    let uri_a = format!("{base_url}/a.wav");
    let uri_b = format!("{base_url}/b.wav");
    let id1 = playlist
        .insert(0, &uri_a, "<DIDL-Lite>A</DIDL-Lite>")
        .await
        .unwrap();
    let id2 = playlist
        .insert(id1, &uri_b, "<DIDL-Lite>B</DIDL-Lite>")
        .await
        .unwrap();
    let (_, ids) = playlist.id_array().await.unwrap();
    assert_eq!(ids, vec![id1, id2]);

    playlist.play().await.unwrap();

    // Wait for track 2 to become active, then cleanly finish Stopped.
    let mut saw_track_2 = false;
    let mut saw_stopped = false;
    let deadline = Instant::now() + Duration::from_secs(6);
    while Instant::now() < deadline {
        let cur = playlist.id().await.unwrap();
        let state = playlist.transport_state().await.unwrap();
        if cur == id2 {
            saw_track_2 = true;
        }
        if saw_track_2 && state == TransportState::Stopped {
            saw_stopped = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert!(saw_track_2, "expected gapless transition to track 2");
    assert!(saw_stopped, "expected clean Stopped at end of playlist");

    let info = dev.info().unwrap();
    let details = info.details().await.unwrap();
    assert_eq!(details.sample_rate, 44_100);
    assert_eq!(details.codec_name, "PCM");
    assert!(details.lossless);

    endpoint.shutdown().await;
    srv.abort();
}

async fn playlist_endpoint() -> (RunningEndpoint, OpenHomeDevice) {
    let endpoint = RunningEndpoint::start(EndpointConfig {
        listen: "127.0.0.1:0".into(),
        no_ssdp: true,
        no_sender: true,
        audio_device: "null".into(),
        quiet: true,
        ..EndpointConfig::default()
    })
    .await
    .unwrap();
    let dev = OpenHomeDevice::connect(endpoint.openhome_url())
        .await
        .unwrap();
    (endpoint, dev)
}

async fn wait_for_playing(playlist: &PlaylistClient) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while playlist.transport_state().await.unwrap() != TransportState::Playing {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("playlist did not reach Playing");
}

fn assert_fault(error: ClientError, code: u16) {
    assert!(
        matches!(&error, ClientError::Fault(f) if f.code == code),
        "expected SOAP fault {code}, got {error}"
    );
}

#[tokio::test]
async fn playlist_edits_invalidate_id_array_and_preserve_requested_read_order() {
    let (endpoint, dev) = playlist_endpoint().await;
    let playlist = dev.playlist().unwrap();
    let (empty, _) = playlist.id_array().await.unwrap();
    let uri = "http://127.0.0.1/track.wav";
    let a = playlist.insert(0, uri, "A").await.unwrap();
    let c = playlist.insert(a, uri, "C").await.unwrap();
    let b = playlist.insert(a, uri, "B").await.unwrap();
    let (full, ids) = playlist.id_array().await.unwrap();
    assert_eq!(ids, [a, b, c]);
    assert!(playlist.id_array_changed(empty).await.unwrap());

    assert_fault(playlist.delete_id(0).await.unwrap_err(), Fault::INVALID_ID);
    assert!(!playlist.id_array_changed(full).await.unwrap());
    playlist.delete_id(b).await.unwrap();
    assert!(playlist.id_array_changed(full).await.unwrap());
    let (edited, ids) = playlist.id_array().await.unwrap();
    assert_eq!(ids, [a, c]);
    let entries = playlist.read_list(&[c, b, a]).await.unwrap();
    assert_eq!(
        entries
            .iter()
            .map(|e| (e.id, e.metadata.as_str()))
            .collect::<Vec<_>>(),
        [(c, "C"), (a, "A")]
    );

    playlist.delete_all().await.unwrap();
    assert!(playlist.id_array_changed(edited).await.unwrap());
    let (cleared, ids) = playlist.id_array().await.unwrap();
    assert!(ids.is_empty());
    playlist.delete_all().await.unwrap();
    assert!(!playlist.id_array_changed(cleared).await.unwrap());
    endpoint.shutdown().await;
}

#[tokio::test]
async fn deleting_playing_track_loads_successor_then_clears_info_and_time() {
    let (endpoint, dev) = playlist_endpoint().await;
    let playlist = dev.playlist().unwrap();
    let info = dev.info().unwrap();
    let time = dev.time().unwrap();
    let (base, srv) = spawn_wav_server(
        build_wav_bytes(8000, 8000 * 60, 440.0),
        build_wav_bytes(16000, 16000 * 60, 880.0),
    )
    .await;
    let a = playlist
        .insert(0, &format!("{base}/a.wav"), "A")
        .await
        .unwrap();
    let uri_b = format!("{base}/b.wav");
    let b = playlist.insert(a, &uri_b, "B").await.unwrap();
    playlist.play().await.unwrap();
    wait_for_playing(&playlist).await;
    assert_eq!(playlist.id().await.unwrap(), a);

    playlist.delete_id(a).await.unwrap();
    wait_for_playing(&playlist).await;
    assert_eq!(playlist.id().await.unwrap(), b);
    assert_eq!(info.track().await.unwrap(), (uri_b, "B".into()));
    assert_eq!(info.details().await.unwrap().sample_rate, 16000);
    assert_eq!(time.time().await.unwrap().duration, 60);

    playlist.delete_id(b).await.unwrap();
    assert_eq!(
        playlist.transport_state().await.unwrap(),
        TransportState::Stopped
    );
    assert_eq!(playlist.id().await.unwrap(), 0);
    assert_eq!(info.track().await.unwrap(), (String::new(), String::new()));
    let cleared = time.time().await.unwrap();
    assert_eq!((cleared.duration, cleared.seconds), (0, 0));
    endpoint.shutdown().await;
    srv.abort();
}

#[tokio::test]
async fn seek_index_wakes_playlist_and_relative_seek_respects_paused_position() {
    let (endpoint, dev) = playlist_endpoint().await;
    let playlist = dev.playlist().unwrap();
    let product = dev.product().unwrap();
    let time = dev.time().unwrap();
    let (base, srv) = spawn_wav_server(build_wav_bytes(8000, 8000 * 60, 440.0), Vec::new()).await;
    let uri = format!("{base}/a.wav");
    let a = playlist.insert(0, &uri, "A").await.unwrap();
    let b = playlist.insert(a, &uri, "B").await.unwrap();
    product.set_source_index(1).await.unwrap();
    product.set_standby(true).await.unwrap();
    assert_fault(
        playlist.seek_index(2).await.unwrap_err(),
        Fault::INVALID_INDEX,
    );
    assert_eq!(product.source_index().await.unwrap(), 1);
    assert!(product.standby().await.unwrap());

    playlist.seek_index(1).await.unwrap();
    wait_for_playing(&playlist).await;
    assert_eq!(product.source_index().await.unwrap(), 0);
    assert!(!product.standby().await.unwrap());
    assert_eq!(playlist.id().await.unwrap(), b);
    playlist.pause().await.unwrap();
    playlist.seek_second_absolute(12).await.unwrap();
    playlist.seek_second_relative(-5).await.unwrap();
    assert_eq!(time.time().await.unwrap().seconds, 7);
    assert_fault(
        playlist.seek_second_absolute(61).await.unwrap_err(),
        Fault::SEEK_FAILED,
    );
    assert_eq!(time.time().await.unwrap().seconds, 7);
    playlist.seek_second_relative(-20).await.unwrap();
    assert_eq!(time.time().await.unwrap().seconds, 0);
    assert_eq!(
        playlist.transport_state().await.unwrap(),
        TransportState::Paused
    );

    playlist.play().await.unwrap();
    wait_for_playing(&playlist).await;
    product.set_standby(true).await.unwrap();
    assert_eq!(
        playlist.transport_state().await.unwrap(),
        TransportState::Stopped
    );
    assert_eq!(playlist.id().await.unwrap(), b);
    assert_fault(
        playlist.seek_second_relative(1).await.unwrap_err(),
        Fault::SEEK_FAILED,
    );
    endpoint.shutdown().await;
    srv.abort();
}

#[tokio::test]
async fn songcast_leader_to_follower_delivers_pcm_and_metadata() {
    let wav_a = build_wav_bytes(44_100, 44_100 * 5, 440.0); // 5 s
    let (base_url, srv) = spawn_wav_server(wav_a, Vec::new()).await;

    let out_dir = std::env::temp_dir().join(format!("tacet-ep-sc-{}", std::process::id()));
    let _ = fs::create_dir_all(&out_dir);
    let out_raw = out_dir.join("follower.raw");
    let _ = fs::remove_file(&out_raw);

    let leader = RunningEndpoint::start(EndpointConfig {
        listen: "127.0.0.1:0".into(),
        room: Some("Leader".into()),
        name: "Leader DAC".into(),
        no_ssdp: true,
        audio_device: "null".into(),
        initial_volume: Some(100),
        quiet: true,
        ..EndpointConfig::default()
    })
    .await
    .unwrap();

    let follower = RunningEndpoint::start(EndpointConfig {
        listen: "127.0.0.1:0".into(),
        room: Some("Follower".into()),
        name: "Follower DAC".into(),
        no_ssdp: true,
        no_sender: true,
        audio_device: format!("pcm/{}", out_raw.display()),
        initial_volume: Some(100),
        quiet: true,
        ..EndpointConfig::default()
    })
    .await
    .unwrap();

    let sender_uri = leader.sender_uri().expect("leader Songcast sender URI");
    let leader_cp = OpenHomeDevice::connect(leader.openhome_url())
        .await
        .unwrap();
    let follower_cp = OpenHomeDevice::connect(follower.openhome_url())
        .await
        .unwrap();

    assert!(follower.sender_uri().is_none());
    assert!(follower_cp.sender().is_err());

    // Connect follower Receiver to leader Sender.
    let rx_svc = follower_cp.receiver().unwrap();
    rx_svc.set_sender(sender_uri, "").await.unwrap();
    rx_svc.play().await.unwrap();

    // Start playing on leader Playlist.
    let uri_a = format!("{base_url}/a.wav");
    let leader_pl = leader_cp.playlist().unwrap();
    leader_pl
        .insert(0, &uri_a, "<DIDL-Lite>Songcast Test</DIDL-Lite>")
        .await
        .unwrap();
    leader_pl.play().await.unwrap();

    // Wait for follower Receiver to reach Playing and receive non-zero PCM audio.
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut follower_playing = false;
    while Instant::now() < deadline {
        if rx_svc.transport_state().await.unwrap() == ReceiverState::Playing
            && fs::read(&out_raw).is_ok_and(|pcm| pcm.len() >= 1024 && pcm.iter().any(|&b| b != 0))
        {
            follower_playing = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert!(
        follower_playing,
        "expected Songcast follower to receive PCM audio from leader"
    );

    // Editing the inactive follower playlist must not stop its Receiver.
    let follower_pl = follower_cp.playlist().unwrap();
    let id = follower_pl.insert(0, &uri_a, "").await.unwrap();
    follower_pl.insert(id, &uri_a, "").await.unwrap();
    follower_pl.delete_id(id).await.unwrap();
    follower_pl.delete_all().await.unwrap();
    assert_eq!(
        follower_cp.product().unwrap().source_index().await.unwrap(),
        1
    );
    assert_eq!(
        rx_svc.transport_state().await.unwrap(),
        ReceiverState::Playing
    );

    let follower_info = follower_cp.info().unwrap();
    let details = follower_info.details().await.unwrap();
    assert_eq!(details.sample_rate, 44_100);

    rx_svc.stop().await.unwrap();
    assert_eq!(
        rx_svc.transport_state().await.unwrap(),
        ReceiverState::Stopped
    );

    follower.shutdown().await;
    leader.shutdown().await;
    srv.abort();
    let _ = fs::remove_dir_all(&out_dir);
}

#[tokio::test]
async fn controller_filter_gates_openhome_description_control_and_events() {
    let endpoint = RunningEndpoint::start(EndpointConfig {
        listen: "127.0.0.1:0".into(),
        controller: Some("198.51.100.1".into()),
        name: "Locked DAC".into(),
        no_ssdp: true,
        no_sender: true,
        audio_device: "null".into(),
        quiet: true,
        ..EndpointConfig::default()
    })
    .await
    .unwrap();
    let addr = endpoint.local_addr();

    for (method, path) in [
        (Method::GET, "/description.xml"),
        (Method::POST, "/ctl/Volume"),
        (Method::from_bytes(b"SUBSCRIBE").unwrap(), "/evt/Volume"),
    ] {
        assert_eq!(
            http_status(addr, method, path).await,
            StatusCode::FORBIDDEN,
            "{path}"
        );
    }

    endpoint.shutdown().await;
}

#[tokio::test]
async fn legacy_renderer_routes_are_not_served() {
    let endpoint = RunningEndpoint::start(EndpointConfig {
        listen: "127.0.0.1:0".into(),
        name: "Pure OpenHome".into(),
        no_ssdp: true,
        no_sender: true,
        audio_device: "null".into(),
        quiet: true,
        ..EndpointConfig::default()
    })
    .await
    .unwrap();

    let addr = endpoint.local_addr();
    assert_eq!(
        http_status(addr, Method::GET, "/description.xml").await,
        StatusCode::OK
    );
    for (method, path) in [
        (Method::GET, "/upnp/description.xml"),
        (Method::GET, "/upnp/ConnectionManager/scpd.xml"),
        (Method::POST, "/upnp/AVTransport/control"),
        (
            Method::from_bytes(b"SUBSCRIBE").unwrap(),
            "/upnp/RenderingControl/events",
        ),
    ] {
        assert_eq!(
            http_status(addr, method, path).await,
            StatusCode::NOT_FOUND,
            "{path}"
        );
    }

    endpoint.shutdown().await;
}

#[tokio::test]
async fn openhome_gena_volume_snapshot_and_update() {
    let endpoint = RunningEndpoint::start(EndpointConfig {
        listen: "127.0.0.1:0".into(),
        name: "Gena Test".into(),
        no_ssdp: true,
        no_sender: true,
        audio_device: "null".into(),
        initial_volume: Some(30),
        quiet: true,
        ..EndpointConfig::default()
    })
    .await
    .unwrap();

    let dev = OpenHomeDevice::connect(endpoint.openhome_url())
        .await
        .unwrap();
    let listener = EventListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let mut sub = listener
        .subscribe_service(&dev, SERVICE_VOLUME_1, 300)
        .await
        .unwrap();

    // Initial SEQ=0 snapshot carries Volume=30.
    let ev0 = tokio::time::timeout(Duration::from_secs(3), sub.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ev0.seq, 0);
    assert_eq!(ev0.properties.get("Volume").map(String::as_str), Some("30"));

    dev.volume().unwrap().set_volume(67).await.unwrap();

    let ev1 = tokio::time::timeout(Duration::from_secs(3), sub.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(ev1.seq >= 1);
    assert_eq!(ev1.properties.get("Volume").map(String::as_str), Some("67"));

    sub.unsubscribe().await.unwrap();
    listener.shutdown().await;
    endpoint.shutdown().await;
}

#[test]
fn config_and_filter_helpers() {
    let f = ControllerFilter::parse("192.168.1.0/24, 10.0.0.5").unwrap();
    assert!(f.allows("192.168.1.42".parse().unwrap()));
    assert!(f.allows("10.0.0.5".parse().unwrap()));
    assert!(!f.allows("192.168.2.1".parse().unwrap()));
    assert!(ControllerFilter::parse("192.168.1.0/33").is_err());

    let b = resolve_listen("127.0.0.1:49152").unwrap();
    assert_eq!(b.bind_addr.port(), 49152);
    assert_eq!(b.advertise_ip.to_string(), "127.0.0.1");

    let u1 = resolve_udn("12345678-1234-5678-1234-567812345678").unwrap();
    assert_eq!(u1, "uuid:12345678-1234-5678-1234-567812345678");
}

#[tokio::test]
async fn empty_controller_fails_closed() {
    // Empty -controller "" must fail closed, not silently allow all peers.
    let err = RunningEndpoint::start(EndpointConfig {
        listen: "127.0.0.1:0".into(),
        controller: Some(String::new()),
        no_ssdp: true,
        no_sender: true,
        audio_device: "null".into(),
        quiet: true,
        ..EndpointConfig::default()
    })
    .await;
    assert!(err.is_err(), "empty -controller must fail closed");
}

#[tokio::test]
async fn selecting_current_source_wakes_from_standby() {
    let endpoint = RunningEndpoint::start(EndpointConfig {
        listen: "127.0.0.1:0".into(),
        name: "Regression Test".into(),
        no_ssdp: true,
        no_sender: true,
        audio_device: "null".into(),
        quiet: true,
        ..EndpointConfig::default()
    })
    .await
    .unwrap();
    let dev = OpenHomeDevice::connect(endpoint.openhome_url())
        .await
        .unwrap();
    let prod = dev.product().unwrap();

    // SetSourceIndex on current index wakes from Standby.
    prod.set_standby(true).await.unwrap();
    assert!(prod.standby().await.unwrap());
    prod.set_source_index(0).await.unwrap();
    assert!(!prod.standby().await.unwrap());

    endpoint.shutdown().await;
}
