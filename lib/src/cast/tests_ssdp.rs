use super::ssdp::{
    DIAL_DEVICE_URN, DIAL_SERVICE_URN, SSDP_MULTICAST_ADDR, format_http_date, handle_datagram,
    outbound_ip, parse_m_search, ssdp_response, ssdp_targets,
};
#[cfg(unix)]
use super::ssdp::{join_multicast_all_interfaces, local_ipv4_interfaces};
use super::xml_escape;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
#[cfg(unix)]
use std::os::fd::AsRawFd;

#[test]
fn ssdp_targets_cover_ssdp_all_device_and_service_urns() {
    assert_eq!(
        ssdp_targets("ssdp:all"),
        vec![DIAL_DEVICE_URN, DIAL_SERVICE_URN]
    );
    assert_eq!(ssdp_targets("SSDP:ALL"), vec![DIAL_DEVICE_URN, DIAL_SERVICE_URN]);
    assert_eq!(ssdp_targets(DIAL_DEVICE_URN), vec![DIAL_DEVICE_URN]);
    assert_eq!(ssdp_targets(DIAL_SERVICE_URN), vec![DIAL_SERVICE_URN]);
    assert_eq!(
        ssdp_targets(" urn:dial-multiscreen-org:device:dial:1 "),
        vec![DIAL_DEVICE_URN]
    );
    assert!(ssdp_targets("upnp:rootdevice").is_empty());
    assert!(ssdp_targets("").is_empty());
}

#[test]
fn parse_m_search_reads_case_insensitive_st_header() {
    let m = "M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nMAN: \"ssdp:discover\"\r\nMX: 3\r\nST: ssdp:all\r\n\r\n";
    assert_eq!(parse_m_search(m).as_deref(), Some("ssdp:all"));
    let lower = "M-SEARCH * HTTP/1.1\r\nhost: 239.255.255.250:1900\r\nst:  urn:dial-multiscreen-org:service:dial:1 \r\n\r\n";
    assert_eq!(
        parse_m_search(lower).as_deref(),
        Some(DIAL_SERVICE_URN)
    );
    let mixed = "m-search * HTTP/1.1\r\nSt: urn:dial-multiscreen-org:device:dial:1\r\n\r\n";
    assert_eq!(parse_m_search(mixed).as_deref(), Some(DIAL_DEVICE_URN));
    assert_eq!(
        parse_m_search("M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\n\r\n"),
        None
    );
    assert_eq!(
        parse_m_search("NOTIFY * HTTP/1.1\r\nST: ssdp:all\r\n\r\n"),
        None
    );
    assert_eq!(parse_m_search("garbage"), None);
    assert_eq!(
        parse_m_search("M-SEARCH * HTTP/1.1\r\nST:\r\n\r\n"),
        None
    );
}

#[test]
fn ssdp_response_contains_dial_headers_and_location() {
    let ip = Ipv4Addr::new(192, 168, 1, 10);
    let resp = ssdp_response(DIAL_DEVICE_URN, ip, 8008, "test-uuid", "1.1.20");
    assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"));
    assert!(resp.ends_with("\r\n\r\n"));
    for expected in [
        "CACHE-CONTROL: max-age=1800\r\n",
        "EXT:\r\n",
        "LOCATION: http://192.168.1.10:8008/ytcr/ssdp/device-desc.xml\r\n",
        "SERVER: Linux/4.9 UPnP/1.1 YaJarvis-youtube/1.1.20\r\n",
        "ST: urn:dial-multiscreen-org:device:dial:1\r\n",
        "USN: uuid:test-uuid::urn:dial-multiscreen-org:device:dial:1\r\n",
        "BOOTID.UPNP.ORG: 7337\r\n",
        "CONFIGID.UPNP.ORG: 7337\r\n",
    ] {
        assert!(resp.contains(expected), "нет {expected:?} в:\n{resp}");
    }
    let date = resp
        .lines()
        .find_map(|line| line.strip_prefix("DATE: "))
        .expect("DATE header");
    assert!(date.ends_with(" GMT"), "{date}");
    assert!(date.len() >= 29, "{date}");

    let service = ssdp_response(DIAL_SERVICE_URN, "10.0.0.2", 8008, "u", "2.0");
    assert!(service.contains("ST: urn:dial-multiscreen-org:service:dial:1\r\n"));
    assert!(service.contains("USN: uuid:u::urn:dial-multiscreen-org:service:dial:1\r\n"));
    assert!(service.contains("SERVER: Linux/4.9 UPnP/1.1 YaJarvis-youtube/2.0\r\n"));
}

#[test]
fn format_http_date_matches_rfc1123() {
    assert_eq!(format_http_date(0), "Thu, 01 Jan 1970 00:00:00 GMT");
    assert_eq!(format_http_date(1_000_000_000), "Sun, 09 Sep 2001 01:46:40 GMT");
    assert_eq!(
        format_http_date(1_767_225_600),
        "Thu, 01 Jan 2026 00:00:00 GMT"
    );
}

#[test]
fn handle_datagram_builds_one_unicast_response_per_target() {
    let from: SocketAddr = "127.0.0.1:40000".parse().unwrap();
    let ip = Ipv4Addr::new(10, 0, 0, 5);
    let request = "M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nMAN: \"ssdp:discover\"\r\nST: ssdp:all\r\n\r\n";
    let responses = handle_datagram(request, from, ip, 8008, "dial-uuid", "1.1.20");
    assert_eq!(responses.len(), 2);
    assert!(responses.iter().all(|(_, target)| *target == from));
    assert!(responses[0].0.contains(&format!("ST: {DIAL_DEVICE_URN}\r\n")));
    assert!(responses[1].0.contains(&format!("ST: {DIAL_SERVICE_URN}\r\n")));
    for (response, _) in &responses {
        assert!(response.contains("LOCATION: http://10.0.0.5:8008/ytcr/ssdp/device-desc.xml\r\n"));
        assert!(response.contains("USN: uuid:dial-uuid::urn:dial-multiscreen-org:"));
    }

    let one = handle_datagram(
        "M-SEARCH * HTTP/1.1\r\nST: urn:dial-multiscreen-org:service:dial:1\r\n\r\n",
        from,
        ip,
        8008,
        "dial-uuid",
        "1.1.20",
    );
    assert_eq!(one.len(), 1);
    assert!(one[0].0.contains(&format!("ST: {DIAL_SERVICE_URN}\r\n")));

    assert!(handle_datagram("NOTIFY * HTTP/1.1\r\nST: ssdp:all\r\n\r\n", from, ip, 8008, "u", "v").is_empty());
    assert!(handle_datagram("M-SEARCH * HTTP/1.1\r\nST: upnp:rootdevice\r\n\r\n", from, ip, 8008, "u", "v").is_empty());
}

#[test]
fn ssdp_gated_by_dial_listening_state() {
    let config = super::CastConfig {
        enabled: true,
        name: "Gate".into(),
        port: 8008,
        grace_sec: 20,
    };
    let state = super::CastState::new(&config);
    let epoch = state.begin_epoch();
    let from: SocketAddr = "127.0.0.1:40000".parse().unwrap();
    let ip = Ipv4Addr::new(10, 0, 0, 5);
    let request = "M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nST: ssdp:all\r\n\r\n";
    assert!(super::ssdp::gated_datagram(&state, epoch, request, from, ip, 8008, "u", "v").is_empty());
    assert!(state.set_dial_for(epoch, true));
    assert_eq!(
        super::ssdp::gated_datagram(&state, epoch, request, from, ip, 8008, "u", "v").len(),
        2
    );
    assert!(super::ssdp::gated_datagram(&state, epoch + 1, request, from, ip, 8008, "u", "v").is_empty());
    assert!(state.set_dial_for(epoch, false));
    assert!(super::ssdp::gated_datagram(&state, epoch, request, from, ip, 8008, "u", "v").is_empty());
}

#[test]
fn outbound_ip_loopback_and_ipv6() {
    assert_eq!(
        outbound_ip(IpAddr::V4(Ipv4Addr::LOCALHOST)),
        Some(Ipv4Addr::LOCALHOST)
    );
    assert_eq!(outbound_ip(IpAddr::V6(Ipv6Addr::LOCALHOST)), None);
}

#[cfg(unix)]
#[test]
fn local_ipv4_interfaces_excludes_loopback_and_duplicates() {
    let ifaces = local_ipv4_interfaces();
    for ip in &ifaces {
        assert!(!ip.is_loopback(), "loopback address returned: {ip}");
        assert!(!ip.is_unspecified(), "0.0.0.0 returned");
    }
    let mut sorted = ifaces.clone();
    sorted.sort();
    sorted.dedup();
    assert_eq!(sorted, ifaces, "interfaces must be deterministic and deduplicated");
}

#[cfg(unix)]
#[test]
fn join_multicast_all_interfaces_joins_available_interfaces() {
    let ifaces = local_ipv4_interfaces();
    if ifaces.is_empty() {
        eprintln!("skipping multicast join test: no up non-loopback IPv4 interfaces");
        return;
    }
    let socket = std::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).unwrap();
    let joined = join_multicast_all_interfaces(socket.as_raw_fd(), SSDP_MULTICAST_ADDR);
    assert!(joined >= 1, "expected at least one multicast join, got {joined}");
    assert!(joined <= ifaces.len(), "joined more interfaces than enumerated");
}

#[test]
fn xml_escape_covers_all_five_entities() {
    assert_eq!(
        xml_escape("a&b<c>d\"e'f"),
        "a&amp;b&lt;c&gt;d&quot;e&apos;f"
    );
    assert_eq!(xml_escape("обычный текст"), "обычный текст");
}
