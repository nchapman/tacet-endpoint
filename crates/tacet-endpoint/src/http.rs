//! HTTP/1.1 server for the OpenHome `Source:1` device.

use std::convert::Infallible;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::body::Incoming;
use hyper::header::{CONNECTION, CONTENT_LENGTH, CONTENT_TYPE, SERVER};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use openhome_core::gena::{format_timeout_header, parse_callback_header, parse_timeout_header};
use openhome_core::soap::encode_fault as encode_oh_fault;
use openhome_server::SubscribeError;
use openhome_server::dispatch::ServiceRegistry;
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, watch};

use crate::coordinator::EndpointCoordinator;

const MAX_SOAP_BODY_BYTES: usize = 512 * 1024;
const HTTP_HEADER_READ_TIMEOUT: Duration = Duration::from_secs(10);
const SOAP_BODY_READ_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_CONCURRENT_CONNS: usize = 128;
const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

/// Optional IP / CIDR allowlist gating OpenHome HTTP control and eventing.
#[derive(Debug, Clone, Default)]
pub struct ControllerFilter {
    rules: Vec<IpRule>,
}

#[derive(Debug, Clone, Copy)]
enum IpRule {
    Exact(IpAddr),
    V4Prefix { net: u32, mask: u32 },
}

impl ControllerFilter {
    pub fn parse(raw: &str) -> Result<Self, String> {
        let raw = raw.trim();
        let mut rules = Vec::new();
        for part in raw.split(',') {
            let p = part.trim();
            if p.is_empty() {
                continue;
            }
            if let Some((ip_s, bits_s)) = p.split_once('/') {
                let ip: Ipv4Addr = ip_s
                    .parse()
                    .map_err(|_| format!("invalid IPv4 CIDR {p:?}"))?;
                let bits: u32 = bits_s
                    .parse()
                    .map_err(|_| format!("invalid CIDR prefix {p:?}"))?;
                if bits > 32 {
                    return Err(format!("invalid CIDR prefix {p:?}"));
                }
                let mask = if bits == 0 { 0 } else { !0u32 << (32 - bits) };
                rules.push(IpRule::V4Prefix {
                    net: u32::from(ip) & mask,
                    mask,
                });
            } else {
                let ip: IpAddr = p
                    .parse()
                    .map_err(|_| format!("invalid controller IP {p:?}"))?;
                rules.push(IpRule::Exact(ip.to_canonical()));
            }
        }
        if rules.is_empty() {
            return Err("controller allowlist must contain at least one IP or CIDR".into());
        }
        Ok(Self { rules })
    }

    pub fn allows(&self, peer: IpAddr) -> bool {
        if self.rules.is_empty() {
            return true;
        }
        let peer = peer.to_canonical();
        for rule in &self.rules {
            match (*rule, peer) {
                (IpRule::Exact(ip), p) if ip == p => return true,
                (IpRule::V4Prefix { net, mask }, IpAddr::V4(v4))
                    if (u32::from(v4) & mask) == net =>
                {
                    return true;
                }
                _ => {}
            }
        }
        false
    }
}

#[derive(Clone)]
pub struct HttpState {
    pub oh_description_xml: Bytes,
    pub oh_registry: ServiceRegistry,
    pub coordinator: Arc<EndpointCoordinator>,
    pub filter: Option<Arc<ControllerFilter>>,
    pub server_header: Arc<String>,
}

pub async fn serve_http(
    listener: TcpListener,
    state: HttpState,
    mut shutdown: watch::Receiver<bool>,
) {
    let conn_limit = Arc::new(Semaphore::new(MAX_CONCURRENT_CONNS));

    // Each connection (and any blocking work it starts) holds a receiver.
    // Closing the last receiver marks the end of HTTP work, even on cancellation.
    let (drained, active) = watch::channel(());

    loop {
        let permit = tokio::select! {
            res = conn_limit.clone().acquire_owned() => match res {
                Ok(p) => p,
                Err(_) => break,
            },
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    break;
                }
                continue;
            }
        };

        let accept = tokio::select! {
            res = listener.accept() => res,
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    break;
                }
                continue;
            }
        };

        let Ok((stream, peer)) = accept else {
            drop(permit);
            tokio::time::sleep(Duration::from_millis(10)).await;
            continue;
        };

        let peer_ip = peer.ip();
        let peer_allowed = state.filter.as_ref().is_none_or(|f| f.allows(peer_ip));
        let state = state.clone();
        let mut conn_shutdown = shutdown.clone();
        let active = active.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let io = TokioIo::new(stream);
            let svc = service_fn(|req| {
                let active = &active;
                let state = state.clone();
                async move { Ok::<_, Infallible>(handle_request(req, peer_ip, state, active).await) }
            });

            // Never allow keep-alive on unauthorized peers so they cannot hold
            // connection slots; close immediately after the 403 response.
            let conn = http1::Builder::new()
                .keep_alive(peer_allowed)
                .timer(TokioTimer::new())
                .header_read_timeout(if peer_allowed {
                    HTTP_HEADER_READ_TIMEOUT
                } else {
                    Duration::from_secs(2)
                })
                .serve_connection(io, svc);
            tokio::pin!(conn);
            tokio::select! {
                _ = conn.as_mut() => {}
                res = conn_shutdown.changed() => {
                    if res.is_err() || *conn_shutdown.borrow() {
                        conn.as_mut().graceful_shutdown();
                        let _ = tokio::time::timeout(SHUTDOWN_DRAIN_TIMEOUT, conn).await;
                    }
                }
            }
        });
    }
    drop(listener);
    drop(active);
    drained.closed().await;
}

async fn handle_request(
    req: Request<Incoming>,
    peer_ip: IpAddr,
    state: HttpState,
    active: &watch::Receiver<()>,
) -> Response<Full<Bytes>> {
    if let Some(filter) = &state.filter
        && !filter.allows(peer_ip)
    {
        return empty_close_response(StatusCode::FORBIDDEN, &state.server_header);
    }

    let path = req.uri().path().to_string();
    let method = req.method().clone();

    // --- OpenHome Source:1 routes ---
    if path == "/description.xml" {
        if method == Method::GET || method == Method::HEAD {
            let body = if method == Method::HEAD {
                Bytes::new()
            } else {
                state.oh_description_xml.clone()
            };
            return xml_response(
                StatusCode::OK,
                body,
                state.oh_description_xml.len(),
                &state.server_header,
            );
        }
        return empty_response(StatusCode::METHOD_NOT_ALLOWED, &state.server_header);
    }

    if let Some(rest) = path.strip_prefix("/scpd/") {
        if method != Method::GET && method != Method::HEAD {
            return empty_response(StatusCode::METHOD_NOT_ALLOWED, &state.server_header);
        }
        let slug = rest.strip_suffix(".xml").unwrap_or(rest);
        if let Some(scpd) = state.oh_registry.scpd_xml(slug) {
            let body = if method == Method::HEAD {
                Bytes::new()
            } else {
                Bytes::from_static(scpd.as_bytes())
            };
            return xml_response(StatusCode::OK, body, scpd.len(), &state.server_header);
        }
        return empty_response(StatusCode::NOT_FOUND, &state.server_header);
    }

    if let Some(slug) = path.strip_prefix("/ctl/") {
        if method != Method::POST {
            return empty_response(StatusCode::METHOD_NOT_ALLOWED, &state.server_header);
        }
        if !state.oh_registry.has_service(slug) {
            return empty_response(StatusCode::NOT_FOUND, &state.server_header);
        }
        return handle_oh_soap(req, slug, state, active).await;
    }

    if let Some(slug) = path.strip_prefix("/evt/") {
        if !state.oh_registry.has_service(slug) {
            return empty_response(StatusCode::NOT_FOUND, &state.server_header);
        }
        return match method.as_str() {
            "SUBSCRIBE" => handle_oh_subscribe(&req, peer_ip, slug, &state),
            "UNSUBSCRIBE" => handle_oh_unsubscribe(&req, slug, &state),
            _ => empty_response(StatusCode::METHOD_NOT_ALLOWED, &state.server_header),
        };
    }

    empty_response(StatusCode::NOT_FOUND, &state.server_header)
}

// ---------------------------------------------------------------------------
// OpenHome SOAP + GENA handlers (delegating directly to openhome-server)
// ---------------------------------------------------------------------------

async fn read_soap_body(
    req: Request<Incoming>,
    server_header: &str,
) -> Result<(Option<String>, String), Box<Response<Full<Bytes>>>> {
    if let Some(cl) = req
        .headers()
        .get(CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
        && cl > MAX_SOAP_BODY_BYTES as u64
    {
        return Err(Box::new(empty_close_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            server_header,
        )));
    }

    let soap_action = req
        .headers()
        .get("soapaction")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);

    let limited = Limited::new(req.into_body(), MAX_SOAP_BODY_BYTES);
    let body_bytes = match tokio::time::timeout(SOAP_BODY_READ_TIMEOUT, limited.collect()).await {
        Ok(Ok(collected)) => collected.to_bytes(),
        Ok(Err(err)) => {
            let status = if err.is::<LengthLimitError>() {
                StatusCode::PAYLOAD_TOO_LARGE
            } else {
                StatusCode::BAD_REQUEST
            };
            return Err(Box::new(empty_close_response(status, server_header)));
        }
        Err(_) => {
            return Err(Box::new(empty_close_response(
                StatusCode::REQUEST_TIMEOUT,
                server_header,
            )));
        }
    };
    let Ok(body_str) = String::from_utf8(body_bytes.into()) else {
        return Err(Box::new(empty_response(
            StatusCode::BAD_REQUEST,
            server_header,
        )));
    };
    Ok((soap_action, body_str))
}

async fn handle_oh_soap(
    req: Request<Incoming>,
    slug: &str,
    state: HttpState,
    active: &watch::Receiver<()>,
) -> Response<Full<Bytes>> {
    let (soap_action, body_str) = match read_soap_body(req, &state.server_header).await {
        Ok(v) => v,
        Err(resp) => return *resp,
    };

    let registry = state.oh_registry.clone();
    let slug_owned = slug.to_string();
    let active = active.clone();
    let dispatched = tokio::task::spawn_blocking(move || {
        // Dropping the request future cannot cancel a started blocking dispatch.
        let _active = active;
        registry.dispatch_soap(&slug_owned, soap_action.as_deref(), &body_str)
    })
    .await;

    match dispatched {
        Ok(Ok(output)) => {
            if !output.mutated_services.is_empty() {
                state.coordinator.notify_openhome(output.mutated_services);
            }
            soap_http_response(StatusCode::OK, output.response_xml, &state.server_header)
        }
        Ok(Err(fault)) => soap_http_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            encode_oh_fault(&fault),
            &state.server_header,
        ),
        Err(_) => empty_response(StatusCode::INTERNAL_SERVER_ERROR, &state.server_header),
    }
}

fn handle_oh_subscribe(
    req: &Request<Incoming>,
    peer_ip: IpAddr,
    slug: &str,
    state: &HttpState,
) -> Response<Full<Bytes>> {
    let sid = header_str(req, "sid");
    let callback = header_str(req, "callback");
    let nt = header_str(req, "nt");
    let timeout = header_str(req, "timeout").and_then(parse_timeout_header);

    if sid.is_some() && (callback.is_some() || nt.is_some()) {
        return empty_response(StatusCode::BAD_REQUEST, &state.server_header);
    }

    if let Some(sid) = sid {
        let Some(granted) = state.coordinator.oh_events().renew(slug, sid, timeout) else {
            return empty_response(StatusCode::PRECONDITION_FAILED, &state.server_header);
        };
        return subscribe_ok_response(sid, granted, &state.server_header);
    }

    if !nt.is_some_and(|v| v.eq_ignore_ascii_case("upnp:event")) {
        return empty_response(StatusCode::PRECONDITION_FAILED, &state.server_header);
    }
    let callbacks = callback.map(parse_callback_header).unwrap_or_default();
    if callbacks.is_empty() {
        return empty_response(StatusCode::PRECONDITION_FAILED, &state.server_header);
    }

    let Some(initial_state) = state.oh_registry.state_snapshot(slug) else {
        return empty_response(StatusCode::NOT_FOUND, &state.server_header);
    };

    match state.coordinator.oh_events().subscribe(
        slug,
        callbacks,
        Some(peer_ip),
        timeout,
        initial_state,
    ) {
        Ok((new_sid, granted)) => subscribe_ok_response(&new_sid, granted, &state.server_header),
        Err(SubscribeError::InvalidCallbacks) => {
            empty_response(StatusCode::PRECONDITION_FAILED, &state.server_header)
        }
        Err(SubscribeError::TooManySubscriptions) => {
            empty_response(StatusCode::SERVICE_UNAVAILABLE, &state.server_header)
        }
    }
}

fn handle_oh_unsubscribe(
    req: &Request<Incoming>,
    slug: &str,
    state: &HttpState,
) -> Response<Full<Bytes>> {
    let sid = header_str(req, "sid");
    let callback = header_str(req, "callback");
    let nt = header_str(req, "nt");

    if callback.is_some() || nt.is_some() {
        return empty_response(StatusCode::BAD_REQUEST, &state.server_header);
    }
    let Some(sid) = sid else {
        return empty_response(StatusCode::PRECONDITION_FAILED, &state.server_header);
    };
    if state.coordinator.oh_events().unsubscribe(slug, sid) {
        empty_response(StatusCode::OK, &state.server_header)
    } else {
        empty_response(StatusCode::PRECONDITION_FAILED, &state.server_header)
    }
}

fn header_str<'a>(req: &'a Request<Incoming>, name: &str) -> Option<&'a str> {
    req.headers()
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
}

fn subscribe_ok_response(
    sid: &str,
    timeout_secs: u32,
    server_header: &str,
) -> Response<Full<Bytes>> {
    Response::builder()
        .status(StatusCode::OK)
        .header("SID", sid)
        .header("TIMEOUT", format_timeout_header(timeout_secs))
        .header(SERVER, server_header)
        .header(CONTENT_LENGTH, "0")
        .body(Full::new(Bytes::new()))
        .expect("valid SUBSCRIBE response")
}

fn soap_http_response(
    status: StatusCode,
    xml: String,
    server_header: &str,
) -> Response<Full<Bytes>> {
    let bytes = Bytes::from(xml);
    let len = bytes.len();
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "text/xml; charset=\"utf-8\"")
        .header(CONTENT_LENGTH, len.to_string())
        .header("EXT", "")
        .header(SERVER, server_header)
        .body(Full::new(bytes))
        .expect("valid SOAP response")
}

fn xml_response(
    status: StatusCode,
    body: Bytes,
    content_length: usize,
    server_header: &str,
) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "text/xml; charset=\"utf-8\"")
        .header(CONTENT_LENGTH, content_length.to_string())
        .header(SERVER, server_header)
        .body(Full::new(body))
        .expect("valid XML response")
}

fn empty_response(status: StatusCode, server_header: &str) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header(SERVER, server_header)
        .header(CONTENT_LENGTH, "0")
        .body(Full::new(Bytes::new()))
        .expect("valid empty response")
}

fn empty_close_response(status: StatusCode, server_header: &str) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header(SERVER, server_header)
        .header(CONTENT_LENGTH, "0")
        .header(CONNECTION, "close")
        .body(Full::new(Bytes::new()))
        .expect("valid empty close response")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordinator::CoordinatorInit;
    use openhome_core::{TrackTime, soap::encode_action_request, urn::SERVICE_TIME_1};
    use openhome_server::TimeService;
    use std::sync::Mutex;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;
    use tokio::time::timeout;

    struct BlockingTime {
        started: tokio::sync::Notify,
        release: Mutex<std::sync::mpsc::Receiver<()>>,
    }

    impl TimeService for BlockingTime {
        fn time(&self) -> TrackTime {
            self.started.notify_one();
            let _ = self.release.lock().unwrap().recv();
            TrackTime::default()
        }
    }

    #[tokio::test]
    async fn shutdown_drains_connection_and_dispatch_after_grace_period() {
        let (coordinator, _channels) = EndpointCoordinator::new(CoordinatorInit {
            room: "Room".into(),
            name: "Endpoint".into(),
            allow_local_files: false,
            songcast_interface: Ipv4Addr::LOCALHOST,
            sender: None,
            sender_metadata: String::new(),
            sender_zone_uri: String::new(),
            sender_multicast: false,
            engine_config: tacet_audio::EngineConfig {
                audio_device: "null".into(),
                ..Default::default()
            },
            runtime: tokio::runtime::Handle::current(),
            quiet: true,
        })
        .unwrap();
        let mut registry = coordinator.build_openhome_registry();
        let (release, wait) = std::sync::mpsc::channel();
        let service = Arc::new(BlockingTime {
            started: Default::default(),
            release: Mutex::new(wait),
        });
        registry.time = Some(service.clone());
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, shutdown) = watch::channel(false);
        let state = HttpState {
            oh_description_xml: Bytes::new(),
            oh_registry: registry,
            coordinator: coordinator.clone(),
            filter: None,
            server_header: Arc::new("test".into()),
        };
        let mut server = tokio::spawn(serve_http(listener, state, shutdown));
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let body = encode_action_request(SERVICE_TIME_1, "Time", &[]);
        let headers = format!(
            "POST /ctl/Time HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\
             Expect: 100-continue\r\n\r\n",
            body.len()
        );
        stream.write_all(headers.as_bytes()).await.unwrap();
        let patience = Duration::from_secs(5);
        let pending = Duration::from_millis(50);
        let mut interim = [0; b"HTTP/1.1 100 Continue\r\n\r\n".len()];
        timeout(patience, stream.read_exact(&mut interim))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&interim, b"HTTP/1.1 100 Continue\r\n\r\n");
        stop.send(true).unwrap();
        assert!(
            timeout(pending, &mut server).await.is_err(),
            "connection still reading SOAP body"
        );
        stream.write_all(body.as_bytes()).await.unwrap();
        timeout(patience, service.started.notified()).await.unwrap();
        let mut byte = [0];
        assert_eq!(
            timeout(patience, stream.read(&mut byte))
                .await
                .unwrap()
                .unwrap(),
            0
        );
        assert!(
            timeout(pending, &mut server).await.is_err(),
            "dispatch still running after socket closed"
        );
        release.send(()).unwrap();
        timeout(patience, server).await.unwrap().unwrap();
        coordinator.shutdown();
    }
}
