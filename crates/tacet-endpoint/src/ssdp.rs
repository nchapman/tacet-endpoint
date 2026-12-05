//! SSDP announcer and `M-SEARCH` responder for the OpenHome `Source:1` device.

use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};
use std::time::Duration;

use openhome_core::ssdp::{
    SSDP_ADDR_V4, SsdpMessage, decode_ssdp_packet, encode_notify_alive, encode_notify_byebye,
    encode_search_response, format_usn, search_target_matches,
};
use socket2::{Domain, Protocol, Socket, Type};
use tokio::net::UdpSocket;
use tokio::sync::watch;
use tokio::time::Instant;

const MAX_AGE_SECS: u32 = 1800;

/// The OpenHome root device advertised via SSDP.
#[derive(Debug, Clone)]
pub struct SsdpDevice {
    pub udn: String,
    pub location: String,
    pub targets: Vec<String>,
}

/// Run the SSDP advertiser & `M-SEARCH` responder for `device` until `shutdown_rx` becomes true.
pub async fn run_ssdp(
    device: SsdpDevice,
    advertise_ip: Ipv4Addr,
    server_header: String,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<(), String> {
    let sock = build_multicast_socket(advertise_ip)?;
    let sock = UdpSocket::from_std(sock).map_err(|e| format!("tokio UdpSocket: {e}"))?;
    let mcast_dst = SocketAddr::V4(SSDP_ADDR_V4);
    let host_header = mcast_dst.to_string();

    send_alive_all(&sock, mcast_dst, &host_header, &device, &server_header).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    send_alive_all(&sock, mcast_dst, &host_header, &device, &server_header).await;

    let mut tick = tokio::time::interval(Duration::from_secs(u64::from(MAX_AGE_SECS) / 3));
    tick.tick().await; // consume immediate tick

    let mut buf = [0u8; 4096];
    let mut replies = ReplyLimiter::default();
    loop {
        tokio::select! {
            res = shutdown_rx.changed() => {
                if res.is_err() || *shutdown_rx.borrow() {
                    break;
                }
            }
            _ = tick.tick() => {
                send_alive_all(&sock, mcast_dst, &host_header, &device, &server_header).await;
            }
            recv = sock.recv_from(&mut buf) => {
                match recv {
                    Ok((len, peer)) => {
                        if let Ok(SsdpMessage::MSearch(search)) = decode_ssdp_packet(&buf[..len])
                            && search.mx.is_some()
                            && search.man.as_deref().is_some_and(|m| {
                                m.split(';')
                                    .next()
                                    .unwrap_or("")
                                    .trim()
                                    .trim_matches('"')
                                    .eq_ignore_ascii_case("ssdp:discover")
                            })
                        {
                            for target in replies.targets(&device.targets, &search.st, peer.ip(), Instant::now()) {
                                let usn = format_usn(&device.udn, target);
                                let resp = encode_search_response(
                                    &device.location,
                                    target,
                                    &usn,
                                    &server_header,
                                    MAX_AGE_SECS,
                                );
                                let _ = sock.send_to(resp.as_bytes(), peer).await;
                            }
                        }
                    }
                    Err(_) => {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            }
        }
    }

    send_byebye_all(&sock, mcast_dst, &host_header, &device).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    send_byebye_all(&sock, mcast_dst, &host_header, &device).await;
    Ok(())
}

const REPLY_INTERVAL: Duration = Duration::from_millis(20);

#[derive(Default)]
struct ReplyLimiter {
    next_slot: Option<Instant>,
    recent: [Option<(IpAddr, Instant)>; 2],
}

impl ReplyLimiter {
    fn targets<'a>(
        &mut self,
        targets: &'a [String],
        st: &'a str,
        ip: IpAddr,
        now: Instant,
    ) -> impl Iterator<Item = &'a String> {
        let mut matches = targets
            .iter()
            .filter(move |target| search_target_matches(st, target))
            .peekable();
        let allowed = matches.peek().is_some() && self.admit(ip, now);
        allowed.then_some(matches).into_iter().flatten()
    }

    fn admit(&mut self, ip: IpAddr, now: Instant) -> bool {
        // Allow one interval of borrowing: two controllers can discover together,
        // but even with rotating source IPs only one slot refills per interval.
        let slot = self.next_slot.unwrap_or(now).max(now);
        if slot > now + REPLY_INTERVAL {
            return false;
        }
        // At most two searches fit in any period shorter than REPLY_INTERVAL,
        // so only the two most recently admitted IPs can still be cooling down.
        if self
            .recent
            .iter()
            .flatten()
            .any(|&(peer, last)| peer == ip && now.duration_since(last) < REPLY_INTERVAL)
        {
            return false;
        }
        self.next_slot = Some(slot + REPLY_INTERVAL);
        self.recent = [Some((ip, now)), self.recent[0]];
        true
    }
}

async fn send_alive_all(
    sock: &UdpSocket,
    mcast_dst: SocketAddr,
    host_header: &str,
    device: &SsdpDevice,
    server_header: &str,
) {
    for target in &device.targets {
        let usn = format_usn(&device.udn, target);
        let msg = encode_notify_alive(
            host_header,
            &device.location,
            target,
            &usn,
            server_header,
            MAX_AGE_SECS,
        );
        let _ = sock.send_to(msg.as_bytes(), mcast_dst).await;
    }
}

async fn send_byebye_all(
    sock: &UdpSocket,
    mcast_dst: SocketAddr,
    host_header: &str,
    device: &SsdpDevice,
) {
    for target in &device.targets {
        let usn = format_usn(&device.udn, target);
        let msg = encode_notify_byebye(host_header, target, &usn);
        let _ = sock.send_to(msg.as_bytes(), mcast_dst).await;
    }
}

fn build_multicast_socket(advertise_ip: Ipv4Addr) -> Result<std::net::UdpSocket, String> {
    let sock = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))
        .map_err(|e| format!("create SSDP socket: {e}"))?;
    sock.set_reuse_address(true)
        .map_err(|e| format!("SO_REUSEADDR: {e}"))?;
    #[cfg(all(unix, not(target_os = "solaris"), not(target_os = "illumos")))]
    {
        sock.set_reuse_port(true)
            .map_err(|e| format!("SO_REUSEPORT: {e}"))?;
    }

    let bind_addr = SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, SSDP_ADDR_V4.port());
    sock.bind(&SocketAddr::V4(bind_addr).into())
        .map_err(|e| format!("bind SSDP :1900: {e}"))?;
    sock.join_multicast_v4(SSDP_ADDR_V4.ip(), &advertise_ip)
        .map_err(|e| format!("join SSDP multicast on {advertise_ip}: {e}"))?;
    let _ = sock.set_multicast_loop_v4(true);
    let _ = sock.set_multicast_ttl_v4(2);
    if !advertise_ip.is_unspecified() {
        let _ = sock.set_multicast_if_v4(&advertise_ip);
    }
    sock.set_nonblocking(true)
        .map_err(|e| format!("SSDP nonblocking: {e}"))?;
    Ok(sock.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    const ROOT: &str = "upnp:rootdevice";

    fn count(limiter: &mut ReplyLimiter, st: &str, peer: u8, now: Instant) -> usize {
        let targets = [ROOT.to_owned(), "uuid:device".to_owned()];
        limiter
            .targets(&targets, st, Ipv4Addr::new(192, 0, 2, peer).into(), now)
            .count()
    }

    #[test]
    fn unmatched_search_does_not_consume_quota() {
        let mut limiter = ReplyLimiter::default();
        let now = Instant::now();
        assert_eq!(count(&mut limiter, "uuid:other", 1, now), 0);
        assert_eq!(count(&mut limiter, ROOT, 1, now), 1);
    }

    #[test]
    fn distinct_peers_can_discover_together_but_burst_and_refill_are_bounded() {
        let mut limiter = ReplyLimiter::default();
        let now = Instant::now();
        assert_eq!(count(&mut limiter, ROOT, 1, now), 1);
        assert_eq!(count(&mut limiter, "ssdp:all", 1, now), 0);
        assert_eq!(count(&mut limiter, "ssdp:all", 2, now), 2);
        for peer in 3..=255 {
            assert_eq!(
                count(&mut limiter, ROOT, peer, now + Duration::from_millis(19)),
                0
            );
        }
        assert_eq!(count(&mut limiter, ROOT, 1, now + REPLY_INTERVAL), 1);
        assert_eq!(count(&mut limiter, ROOT, 2, now + REPLY_INTERVAL), 0);
    }
}
