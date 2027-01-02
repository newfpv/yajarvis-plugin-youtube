//! SSDP-ответчик для DIAL: M-SEARCH → unicast 200 OK с LOCATION на device-desc.xml.

use super::CastState;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};
use tokio::{sync::watch, time::Duration};

pub const SSDP_MULTICAST_ADDR: Ipv4Addr = Ipv4Addr::new(239, 255, 255, 250);
pub const SSDP_PORT: u16 = 1900;
pub const DIAL_DEVICE_URN: &str = "urn:dial-multiscreen-org:device:dial:1";
pub const DIAL_SERVICE_URN: &str = "urn:dial-multiscreen-org:service:dial:1";
pub const CAST_PREFIX: &str = "/ytcr";
pub const SSDP_SERVER_OS: &str = "Linux/4.9 UPnP/1.1";
pub const SSDP_BOOT_ID: u32 = 7337;
pub const SSDP_CONFIG_ID: u32 = 7337;
pub const SSDP_MAX_AGE: u32 = 1800;

/// ST, на которые отвечает приёмник DIAL. `ssdp:all` даёт два отдельных ответа.
pub fn ssdp_targets(st: &str) -> Vec<&'static str> {
    let st = st.trim();
    if st.eq_ignore_ascii_case("ssdp:all") {
        return vec![DIAL_DEVICE_URN, DIAL_SERVICE_URN];
    }
    if st.eq_ignore_ascii_case(DIAL_DEVICE_URN) {
        return vec![DIAL_DEVICE_URN];
    }
    if st.eq_ignore_ascii_case(DIAL_SERVICE_URN) {
        return vec![DIAL_SERVICE_URN];
    }
    Vec::new()
}

/// Возвращает значение заголовка ST из M-SEARCH датаграммы (имя заголовка
/// сравнивается без учёта регистра). Не-M-SEARCH и пакеты без ST → None.
pub fn parse_m_search(text: &str) -> Option<String> {
    let first = text
        .trim_start_matches(['\r', '\n'])
        .lines()
        .next()?
        .trim();
    let head = first.get(..8)?;
    if !head.eq_ignore_ascii_case("M-SEARCH") {
        return None;
    }
    if first.len() > 8 && !first.as_bytes()[8].is_ascii_whitespace() {
        return None;
    }
    let mut st = None;
    for line in text.lines() {
        let Some((key, value)) = line.split_once(':') else {
            continue;
        };
        if key.trim().eq_ignore_ascii_case("ST") {
            let value = value.trim();
            if !value.is_empty() {
                st = Some(value.to_string());
            }
        }
    }
    st
}

fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let year = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    (if month <= 2 { year + 1 } else { year }, month, day)
}

/// RFC 1123 (HTTP-date) в UTC, например `Thu, 01 Jan 1970 00:00:00 GMT`.
pub fn format_http_date(unix_secs: u64) -> String {
    const WEEKDAYS: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let days = (unix_secs / 86_400) as i64;
    let rem = unix_secs % 86_400;
    let (year, month, day) = civil_from_days(days);
    let weekday = WEEKDAYS[((days + 4).rem_euclid(7)) as usize];
    format!(
        "{}, {:02} {} {:04} {:02}:{:02}:{:02} GMT",
        weekday,
        day,
        MONTHS[(month - 1) as usize],
        year,
        rem / 3600,
        (rem % 3600) / 60,
        rem % 60
    )
}

pub fn ssdp_response(
    st: &str,
    ip: impl std::fmt::Display,
    port: u16,
    uuid: &str,
    version: &str,
) -> String {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    format!(
        "HTTP/1.1 200 OK\r\n\
CACHE-CONTROL: max-age={SSDP_MAX_AGE}\r\n\
DATE: {}\r\n\
EXT:\r\n\
LOCATION: http://{ip}:{port}{CAST_PREFIX}/ssdp/device-desc.xml\r\n\
SERVER: {SSDP_SERVER_OS} YaJarvis-youtube/{version}\r\n\
ST: {st}\r\n\
USN: uuid:{uuid}::{st}\r\n\
BOOTID.UPNP.ORG: {SSDP_BOOT_ID}\r\n\
CONFIGID.UPNP.ORG: {SSDP_CONFIG_ID}\r\n\
\r\n",
        format_http_date(now)
    )
}

/// Локальный IPv4, через который маршрутизируется remote. UDP connect не шлёт пакетов.
pub fn outbound_ip(remote: IpAddr) -> Option<Ipv4Addr> {
    let IpAddr::V4(remote_v4) = remote else {
        return None;
    };
    let socket = std::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).ok()?;
    socket.connect(SocketAddrV4::new(remote_v4, SSDP_PORT)).ok()?;
    match socket.local_addr().ok()?.ip() {
        IpAddr::V4(ip) => Some(ip),
        IpAddr::V6(_) => None,
    }
}

/// Чистая обработка одного SSDP-датаграмма: возвращает пары (ответ, адрес назначения).
pub fn handle_datagram(
    text: &str,
    from: SocketAddr,
    ip: Ipv4Addr,
    port: u16,
    uuid: &str,
    version: &str,
) -> Vec<(String, SocketAddr)> {
    let Some(st) = parse_m_search(text) else {
        return Vec::new();
    };
    ssdp_targets(&st)
        .into_iter()
        .map(|target| (ssdp_response(target, ip, port, uuid, version), from))
        .collect()
}

/// Ответы только при живом DIAL этого поколения: иначе LOCATION указывал бы на
/// незапущенный/чужой порт.
#[allow(clippy::too_many_arguments)]
pub(crate) fn gated_datagram(
    state: &CastState,
    epoch: u64,
    text: &str,
    from: SocketAddr,
    ip: Ipv4Addr,
    port: u16,
    uuid: &str,
    version: &str,
) -> Vec<(String, SocketAddr)> {
    if !state.dial_for(epoch) {
        return Vec::new();
    }
    handle_datagram(text, from, ip, port, uuid, version)
}

/// Up, non-loopback IPv4 interface addresses in deterministic order (sorted,
/// deduplicated). Empty if `getifaddrs` fails or no interface matches.
#[cfg(unix)]
pub(crate) fn local_ipv4_interfaces() -> Vec<Ipv4Addr> {
    let mut ips = Vec::new();
    let mut list: *mut libc::ifaddrs = std::ptr::null_mut();
    if unsafe { libc::getifaddrs(&mut list) } != 0 {
        return ips;
    }
    let mut cur = list;
    while !cur.is_null() {
        unsafe {
            let ifa = &*cur;
            cur = ifa.ifa_next;
            if ifa.ifa_addr.is_null() {
                continue;
            }
            if ifa.ifa_flags & (libc::IFF_UP as u32) == 0
                || ifa.ifa_flags & (libc::IFF_LOOPBACK as u32) != 0
            {
                continue;
            }
            if (*ifa.ifa_addr).sa_family != libc::AF_INET as libc::sa_family_t {
                continue;
            }
            let sin = &*(ifa.ifa_addr as *const libc::sockaddr_in);
            let addr = Ipv4Addr::from(u32::from_be(sin.sin_addr.s_addr));
            if addr.is_unspecified() || addr.is_loopback() {
                continue;
            }
            ips.push(addr);
        }
    }
    unsafe {
        libc::freeifaddrs(list);
    }
    ips.sort();
    ips.dedup();
    ips
}

/// Joins `group` on every up, non-loopback IPv4 interface; returns the number of
/// successful joins. Per-interface errors are ignored.
#[cfg(unix)]
pub(crate) fn join_multicast_all_interfaces(fd: libc::c_int, group: Ipv4Addr) -> usize {
    let mut joined = 0usize;
    for ip in local_ipv4_interfaces() {
        let mreq = libc::ip_mreq {
            imr_multiaddr: libc::in_addr {
                s_addr: u32::from_ne_bytes(group.octets()),
            },
            imr_interface: libc::in_addr {
                s_addr: u32::from_ne_bytes(ip.octets()),
            },
        };
        let rc = unsafe {
            libc::setsockopt(
                fd,
                libc::IPPROTO_IP,
                libc::IP_ADD_MEMBERSHIP,
                &mreq as *const _ as *const libc::c_void,
                std::mem::size_of::<libc::ip_mreq>() as libc::socklen_t,
            )
        };
        if rc == 0 {
            joined += 1;
        }
    }
    joined
}

#[cfg(unix)]
fn bind_multicast(port: u16) -> std::io::Result<std::net::UdpSocket> {
    use std::os::fd::FromRawFd;
    unsafe {
        let fd = libc::socket(
            libc::AF_INET,
            libc::SOCK_DGRAM | libc::SOCK_CLOEXEC,
            0,
        );
        if fd < 0 {
            return Err(std::io::Error::last_os_error());
        }
        let fail = |fd: libc::c_int, error: std::io::Error| {
            libc::close(fd);
            Err(error)
        };
        let one: libc::c_int = 1;
        if libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_REUSEADDR,
            &one as *const _ as *const libc::c_void,
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        ) != 0
        {
            return fail(fd, std::io::Error::last_os_error());
        }
        let group = libc::in_addr {
            s_addr: u32::from_ne_bytes(SSDP_MULTICAST_ADDR.octets()),
        };
        let mut addr: libc::sockaddr_in = std::mem::zeroed();
        addr.sin_family = libc::AF_INET as libc::sa_family_t;
        addr.sin_port = port.to_be();
        addr.sin_addr = group;
        if libc::bind(
            fd,
            &addr as *const _ as *const libc::sockaddr,
            std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t,
        ) != 0
        {
            return fail(fd, std::io::Error::last_os_error());
        }
        // Join ALL up non-loopback IPv4 interfaces: a single INADDR_ANY join
        // only covers the interface chosen by the kernel at join time, which at
        // boot can be a p2p/Wi-Fi Direct interface instead of the LAN.
        let mut joined = join_multicast_all_interfaces(fd, SSDP_MULTICAST_ADDR) > 0;
        let mut last_error = std::io::Error::from_raw_os_error(libc::ENODEV);
        if !joined {
            let mreq = libc::ip_mreq {
                imr_multiaddr: group,
                imr_interface: libc::in_addr { s_addr: 0 },
            };
            joined = libc::setsockopt(
                fd,
                libc::IPPROTO_IP,
                libc::IP_ADD_MEMBERSHIP,
                &mreq as *const _ as *const libc::c_void,
                std::mem::size_of::<libc::ip_mreq>() as libc::socklen_t,
            ) == 0;
            if !joined {
                last_error = std::io::Error::last_os_error();
            }
        }
        if !joined {
            // Интерфейсы без маршрута 224/4 (например, внутренний мост Docker)
            // отклоняют INADDR_ANY: пробуем явный up non-loopback IPv4, как в Go.
            let mut joined_explicit = false;
            let mut list: *mut libc::ifaddrs = std::ptr::null_mut();
            if libc::getifaddrs(&mut list) == 0 {
                let mut cur = list;
                while !cur.is_null() {
                    let ifa = &*cur;
                    cur = ifa.ifa_next;
                    if ifa.ifa_addr.is_null() {
                        continue;
                    }
                    if ifa.ifa_flags & (libc::IFF_UP as u32) == 0
                        || ifa.ifa_flags & (libc::IFF_LOOPBACK as u32) != 0
                    {
                        continue;
                    }
                    if (*ifa.ifa_addr).sa_family != libc::AF_INET as libc::sa_family_t {
                        continue;
                    }
                    let sin = &*(ifa.ifa_addr as *const libc::sockaddr_in);
                    if sin.sin_addr.s_addr == 0 {
                        continue;
                    }
                    let explicit = libc::ip_mreq {
                        imr_multiaddr: group,
                        imr_interface: sin.sin_addr,
                    };
                    if libc::setsockopt(
                        fd,
                        libc::IPPROTO_IP,
                        libc::IP_ADD_MEMBERSHIP,
                        &explicit as *const _ as *const libc::c_void,
                        std::mem::size_of::<libc::ip_mreq>() as libc::socklen_t,
                    ) == 0
                    {
                        joined_explicit = true;
                        break;
                    } else {
                        last_error = std::io::Error::last_os_error();
                    }
                }
                libc::freeifaddrs(list);
            }
            if !joined_explicit {
                return fail(fd, last_error);
            }
        }
        Ok(std::net::UdpSocket::from_raw_fd(fd))
    }
}

#[cfg(not(unix))]
fn bind_multicast(_port: u16) -> std::io::Result<std::net::UdpSocket> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "SSDP multicast requires unix socket options",
    ))
}

async fn bind_async(port: u16) -> std::io::Result<tokio::net::UdpSocket> {
    let socket = bind_multicast(port)?;
    socket.set_nonblocking(true)?;
    tokio::net::UdpSocket::from_std(socket)
}

/// Цикл SSDP: bind/join multicast с повтором раз в 10 с при ошибке; при выключении
/// (stop=true или закрытии канала) сокет и задача завершаются.
pub(crate) async fn serve(
    state: std::sync::Arc<CastState>,
    epoch: u64,
    port: u16,
    bind_port: u16,
    dial_uuid: String,
    mut stop: watch::Receiver<bool>,
) {
    loop {
        if super::is_stopped(&stop) {
            break;
        }
        match bind_async(bind_port).await {
            Ok(socket) => {
                if !state.set_ssdp_for(epoch, true) {
                    break;
                }
                state.clear_error_prefix_for(epoch, "SSDP:");
                let local_port = socket
                    .local_addr()
                    .map(|addr| addr.port())
                    .unwrap_or(bind_port);
                log::info!("YouTube cast: SSDP слушает {SSDP_MULTICAST_ADDR}:{local_port}");
                let mut buf = [0u8; 2048];
                loop {
                    tokio::select! {
                        _ = super::wait_stop(&mut stop) => {
                            state.set_ssdp_for(epoch, false);
                            return;
                        }
                        result = socket.recv_from(&mut buf) => {
                            match result {
                                Ok((n, from)) => {
                                    if let Ok(text) = std::str::from_utf8(&buf[..n]) {
                                        if let Some(ip) = outbound_ip(from.ip()) {
                                            let responses = gated_datagram(
                                                &state,
                                                epoch,
                                                text,
                                                from,
                                                ip,
                                                port,
                                                &dial_uuid,
                                                env!("CARGO_PKG_VERSION"),
                                            );
                                            if !responses.is_empty()
                                                && let Ok(out) = tokio::net::UdpSocket::bind("0.0.0.0:0").await
                                            {
                                                for (response, target) in responses {
                                                    let _ = out.send_to(response.as_bytes(), target).await;
                                                }
                                            }
                                        }
                                    }
                                }
                                Err(error) => {
                                    log::debug!("YouTube cast: SSDP чтение: {error}");
                                    break;
                                }
                            }
                        }
                    }
                }
                state.set_ssdp_for(epoch, false);
                tokio::select! {
                    _ = super::wait_stop(&mut stop) => return,
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                }
            }
            Err(error) => {
                state.set_ssdp_for(epoch, false);
                if state.set_component_error_for(epoch, "SSDP", &format!("SSDP: {error}")) {
                    log::warn!("YouTube cast: SSDP не запущен: {error}");
                }
                tokio::select! {
                    _ = super::wait_stop(&mut stop) => return,
                    _ = tokio::time::sleep(Duration::from_secs(10)) => {}
                }
            }
        }
    }
    state.set_ssdp_for(epoch, false);
}
