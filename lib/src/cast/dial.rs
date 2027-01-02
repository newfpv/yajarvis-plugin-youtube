//! Минимальный HTTP/1.1 сервер DIAL для приёмника YouTube Music (/ytcr/*).

use super::config::{CastStore, sanitize_text};
use super::{CastState, xml_escape};
use std::{
    future::Future,
    net::{IpAddr, SocketAddr},
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Semaphore, watch},
    task::JoinSet,
};

pub const CAST_PREFIX: &str = "/ytcr";
pub const MAX_HEAD_BYTES: usize = 8 * 1024;
pub const MAX_BODY_BYTES: usize = 8 * 1024;
pub const IO_TIMEOUT: Duration = Duration::from_secs(5);
pub const MAX_CONNECTIONS: usize = 16;
pub const MAX_HOST_LEN: usize = 120;

pub type PairingFn = Arc<
    dyn Fn(String) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send>> + Send + Sync,
>;

#[derive(Clone)]
pub struct DialContext {
    pub state: Arc<CastState>,
    pub store: Arc<Mutex<CastStore>>,
    pub pairing: Arc<Mutex<Option<PairingFn>>>,
}

pub(crate) fn is_allowed_cast_peer(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let [a, b, _, _] = v4.octets();
            v4.is_loopback()
                || v4.is_private()
                || v4.is_link_local()
                || (a == 100 && (64..=127).contains(&b))
        }
        IpAddr::V6(v6) => {
            if let Some(mapped) = v6.to_ipv4_mapped() {
                return is_allowed_cast_peer(IpAddr::V4(mapped));
            }
            let seg0 = v6.segments()[0];
            v6.is_loopback()
                || (seg0 & 0xfe00) == 0xfc00
                || (seg0 & 0xffc0) == 0xfe80
        }
    }
}

pub struct DialServer {
    listener: TcpListener,
    local_addr: SocketAddr,
}

impl DialServer {
    /// port == 0 — эфемерный loopback-порт для тестов; иначе 0.0.0.0:port.
    pub async fn bind(port: u16) -> std::io::Result<Self> {
        let addr = if port == 0 {
            SocketAddr::from(([127, 0, 0, 1], 0))
        } else {
            SocketAddr::from(([0, 0, 0, 0], port))
        };
        let listener = TcpListener::bind(addr).await?;
        let local_addr = listener.local_addr()?;
        Ok(Self {
            listener,
            local_addr,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub async fn serve(self, ctx: DialContext, mut stop: watch::Receiver<bool>) {
        let mut connections = JoinSet::new();
        let limit = Arc::new(Semaphore::new(MAX_CONNECTIONS));
        loop {
            tokio::select! {
                _ = super::wait_stop(&mut stop) => break,
                accepted = self.listener.accept() => {
                    match accepted {
                        Ok((stream, peer)) => {
                            if !is_allowed_cast_peer(peer.ip()) {
                                log::debug!("YouTube cast: rejected non-LAN peer");
                                drop(stream);
                                continue;
                            }
                            // Ограничиваем число одновременных соединений: pairing
                            // может ждать до 20 с, иначе JoinSet растёт без предела.
                            match limit.clone().try_acquire_owned() {
                                Ok(permit) => {
                                    let ctx = ctx.clone();
                                    connections.spawn(async move {
                                        let _permit = permit;
                                        handle_connection(stream, ctx).await;
                                    });
                                }
                                Err(_) => {
                                    log::debug!("YouTube cast: DIAL too many connections");
                                    drop(stream);
                                }
                            }
                        }
                        Err(error) => {
                            log::debug!("YouTube cast: DIAL accept: {error}");
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    }
                }
                Some(_) = connections.join_next(), if !connections.is_empty() => {}
            }
        }
        connections.abort_all();
        while connections.join_next().await.is_some() {}
    }
}

struct HttpRequest {
    method: String,
    path: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl HttpRequest {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }
}

enum ReadError {
    BadRequest,
    BodyTooLarge,
    Io,
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|window| window == b"\r\n\r\n")
}

fn is_token_char(byte: u8) -> bool {
    byte.is_ascii_alphanumeric()
        || matches!(
            byte,
            b'!' | b'#' | b'$' | b'%' | b'&' | b'\'' | b'*' | b'+' | b'-' | b'.' | b'^' | b'_'
                | b'`' | b'|' | b'~'
        )
}

async fn read_request(stream: &mut TcpStream) -> Result<HttpRequest, ReadError> {
    let mut buf = Vec::with_capacity(1024);
    let head_end = loop {
        if let Some(pos) = find_header_end(&buf) {
            if pos + 4 > MAX_HEAD_BYTES {
                return Err(ReadError::BadRequest);
            }
            break pos;
        }
        if buf.len() >= MAX_HEAD_BYTES {
            return Err(ReadError::BadRequest);
        }
        let mut chunk = [0u8; 1024];
        let n = stream.read(&mut chunk).await.map_err(|_| ReadError::Io)?;
        if n == 0 {
            return Err(if buf.is_empty() {
                ReadError::Io
            } else {
                ReadError::BadRequest
            });
        }
        buf.extend_from_slice(&chunk[..n]);
    };
    let head = std::str::from_utf8(&buf[..head_end]).map_err(|_| ReadError::BadRequest)?;
    let mut lines = head.split("\r\n");
    let request_line = lines.next().ok_or(ReadError::BadRequest)?;
    let mut parts = request_line.split(' ');
    let (Some(method), Some(target), Some(version), None) = (
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
    ) else {
        return Err(ReadError::BadRequest);
    };
    if method.is_empty()
        || !method.bytes().all(is_token_char)
        || (version != "HTTP/1.1" && version != "HTTP/1.0")
        || !target.starts_with('/')
        || target.bytes().any(|b| b < 0x21 || b == 0x7f)
    {
        return Err(ReadError::BadRequest);
    }
    let path = target
        .split_once('?')
        .map_or(target, |(path, _)| path)
        .to_string();
    let mut headers = Vec::new();
    for line in lines {
        if line.is_empty() {
            return Err(ReadError::BadRequest);
        }
        let (name, value) = line.split_once(':').ok_or(ReadError::BadRequest)?;
        if name.is_empty() || !name.bytes().all(is_token_char) {
            return Err(ReadError::BadRequest);
        }
        let value = value.trim_matches([' ', '\t']);
        if value.bytes().any(|b| b == 0x7f || (b < 0x20 && b != b'\t')) {
            return Err(ReadError::BadRequest);
        }
        headers.push((name.to_string(), value.to_string()));
    }
    let has_host = headers
        .iter()
        .any(|(name, value)| name.eq_ignore_ascii_case("host") && !value.is_empty());
    if !has_host {
        return Err(ReadError::BadRequest);
    }
    let mut content_length = 0usize;
    let mut seen_length = false;
    for (name, value) in &headers {
        if name.eq_ignore_ascii_case("transfer-encoding") {
            if !value.eq_ignore_ascii_case("identity") {
                return Err(ReadError::BadRequest);
            }
        }
        if name.eq_ignore_ascii_case("content-length") {
            let parsed = value
                .trim()
                .parse::<usize>()
                .map_err(|_| ReadError::BadRequest)?;
            if parsed > MAX_BODY_BYTES {
                return Err(ReadError::BodyTooLarge);
            }
            if seen_length && parsed != content_length {
                return Err(ReadError::BadRequest);
            }
            content_length = parsed;
            seen_length = true;
        }
    }
    let body_start = head_end + 4;
    let mut body = buf[body_start..].to_vec();
    while body.len() < content_length {
        let mut chunk = [0u8; 1024];
        let n = stream.read(&mut chunk).await.map_err(|_| ReadError::Io)?;
        if n == 0 {
            return Err(ReadError::BadRequest);
        }
        body.extend_from_slice(&chunk[..n]);
    }
    body.truncate(content_length);
    Ok(HttpRequest {
        method: method.to_string(),
        path,
        headers,
        body,
    })
}

struct HttpResponse {
    status: u16,
    headers: Vec<(&'static str, String)>,
    body: Vec<u8>,
}

impl HttpResponse {
    fn empty(status: u16) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body: Vec::new(),
        }
    }

    fn text(status: u16, body: &str) -> Self {
        Self {
            status,
            headers: vec![("Content-Type", "text/plain; charset=utf-8".into())],
            body: body.as_bytes().to_vec(),
        }
    }

    fn xml(status: u16, body: String) -> Self {
        Self {
            status,
            headers: vec![("Content-Type", "application/xml".into())],
            body: body.into_bytes(),
        }
    }

    fn with_header(mut self, name: &'static str, value: String) -> Self {
        self.headers.push((name, value));
        self
    }

    fn serialize(&self) -> Vec<u8> {
        let mut out = format!(
            "HTTP/1.1 {} {}\r\n",
            self.status,
            reason_phrase(self.status)
        )
        .into_bytes();
        for (name, value) in &self.headers {
            out.extend_from_slice(format!("{name}: {value}\r\n").as_bytes());
        }
        out.extend_from_slice(
            format!(
                "Content-Length: {}\r\nConnection: close\r\n\r\n",
                self.body.len()
            )
            .as_bytes(),
        );
        out.extend_from_slice(&self.body);
        out
    }
}

fn reason_phrase(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        204 => "No Content",
        400 => "Bad Request",
        404 => "Not Found",
        405 => "Method Not Allowed",
        413 => "Payload Too Large",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        _ => "OK",
    }
}

async fn handle_connection(mut stream: TcpStream, ctx: DialContext) {
    let local_addr = stream.local_addr().ok();
    let response = match tokio::time::timeout(IO_TIMEOUT, read_request(&mut stream)).await {
        Ok(Ok(request)) => route(&request, &ctx, local_addr).await,
        Ok(Err(ReadError::BadRequest)) => HttpResponse::text(400, "Bad Request"),
        Ok(Err(ReadError::BodyTooLarge)) => HttpResponse::text(413, "Payload Too Large"),
        Ok(Err(ReadError::Io)) => return,
        Err(_) => return,
    };
    let bytes = response.serialize();
    let _ = tokio::time::timeout(IO_TIMEOUT, async {
        let _ = stream.write_all(&bytes).await;
        let _ = stream.shutdown().await;
    })
    .await;
}

async fn route(req: &HttpRequest, ctx: &DialContext, local_addr: Option<SocketAddr>) -> HttpResponse {
    let path = req.path.as_str();
    if path == "/ytcr/ssdp/device-desc.xml" {
        if req.method != "GET" {
            return HttpResponse::empty(405);
        }
        return device_desc(req, ctx, local_addr);
    }
    if path == "/ytcr/apps" {
        return HttpResponse::empty(204);
    }
    let Some(rest) = path.strip_prefix("/ytcr/apps/") else {
        return HttpResponse::empty(404);
    };
    let (app, sub) = match rest.split_once('/') {
        Some((app, sub)) => (app, Some(sub)),
        None => (rest, None),
    };
    let sub = sub.filter(|sub| !sub.is_empty());
    if app != "YouTube" {
        return HttpResponse::empty(404);
    }
    if req.method == "DELETE" {
        return HttpResponse::empty(405);
    }
    match (req.method.as_str(), sub) {
        ("GET", None) => youtube_state(ctx),
        ("POST", None) => youtube_launch(req, ctx, local_addr).await,
        ("POST", Some("dial_data")) => HttpResponse::empty(200),
        _ => HttpResponse::empty(404),
    }
}

fn valid_host(value: &str) -> Option<&str> {
    let trimmed = value.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_HOST_LEN {
        return None;
    }
    if !trimmed
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b':' | b'[' | b']' | b'-'))
    {
        return None;
    }
    Some(trimmed)
}

/// Host из запроса только после валидации; иначе адрес локального сокета.
fn request_host(req: &HttpRequest, local_addr: Option<SocketAddr>, fallback_port: u16) -> String {
    if let Some(host) = req.header("host").and_then(valid_host) {
        return host.to_string();
    }
    match local_addr {
        Some(addr) if !addr.ip().is_unspecified() => format!("{}:{}", addr.ip(), addr.port()),
        _ => format!("127.0.0.1:{fallback_port}"),
    }
}

fn device_desc(req: &HttpRequest, ctx: &DialContext, local_addr: Option<SocketAddr>) -> HttpResponse {
    let host = request_host(req, local_addr, ctx.state.port());
    let base = format!("http://{host}{CAST_PREFIX}");
    let name = ctx.state.name();
    let uuid = ctx.store.lock().unwrap().dial_uuid.clone();
    let body = format!(
        r#"<?xml version="1.0"?>
<root xmlns="urn:schemas-upnp-org:device-1-0">
  <specVersion><major>1</major><minor>0</minor></specVersion>
  <URLBase>{base}</URLBase>
  <device>
    <deviceType>urn:dial-multiscreen-org:device:dial:1</deviceType>
    <friendlyName>{name}</friendlyName>
    <manufacturer>YaJarvis</manufacturer>
    <modelName>yajarvis-youtube</modelName>
    <UDN>uuid:{uuid}</UDN>
    <serviceList><service>
      <serviceType>urn:dial-multiscreen-org:service:dial:1</serviceType>
      <serviceId>urn:dial-multiscreen-org:serviceId:dial</serviceId>
      <controlURL>/ssdp/notfound</controlURL><eventSubURL>/ssdp/notfound</eventSubURL><SCPDURL>/ssdp/notfound</SCPDURL>
    </service></serviceList>
  </device>
</root>"#,
        base = xml_escape(&base),
        name = xml_escape(&name),
        uuid = xml_escape(&uuid),
    );
    HttpResponse::xml(200, body)
        .with_header("Application-URL", format!("{base}/apps"))
        .with_header("Access-Control-Expose-Headers", "Location".into())
}

fn youtube_state(ctx: &DialContext) -> HttpResponse {
    let state = if ctx.state.senders() > 0 {
        "running"
    } else {
        "stopped"
    };
    let body = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<service xmlns="urn:dial-multiscreen-org:schemas:dial" dialVer="1.7">
  <name>YouTube</name>
  <options allowStop="false"/>
  <state>{state}</state>
  <link rel="run" href="run"/>
</service>"#
    );
    HttpResponse::xml(200, body)
}

async fn youtube_launch(
    req: &HttpRequest,
    ctx: &DialContext,
    local_addr: Option<SocketAddr>,
) -> HttpResponse {
    let form = parse_form(&req.body);
    let code = form
        .iter()
        .find(|(key, _)| key == "pairingCode")
        .map(|(_, value)| value.as_str())
        .unwrap_or_default();
    let theme = form
        .iter()
        .find(|(key, _)| key == "theme")
        .map(|(_, value)| value.chars().take(32).collect::<String>())
        .unwrap_or_default();
    let pairing = !code.is_empty();
    log::info!("YouTube cast: DIAL запуск pairing={pairing} theme={theme:?}");
    if !pairing {
        return HttpResponse::empty(400);
    }
    let callback = ctx.pairing.lock().unwrap().clone();
    let Some(callback) = callback else {
        log::warn!("YouTube cast: DIAL запуск: Lounge-сессия не готова");
        return HttpResponse::empty(503);
    };
    match callback(code.to_string()).await {
        Ok(()) => {
            let host = request_host(req, local_addr, ctx.state.port());
            let location = format!("http://{host}{CAST_PREFIX}/apps/YouTube/run");
            HttpResponse::empty(201).with_header("Location", location)
        }
        Err(error) => {
            log::warn!(
                "YouTube cast: DIAL запуск отклонён: {}",
                sanitize_text(&error, 160)
            );
            HttpResponse::empty(503)
        }
    }
}

fn parse_form(body: &[u8]) -> Vec<(String, String)> {
    let text = String::from_utf8_lossy(body);
    let mut out = Vec::new();
    for pair in text.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        out.push((percent_decode(key), percent_decode(value)));
    }
    out
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'%' if index + 2 < bytes.len() => {
                let hi = (bytes[index + 1] as char).to_digit(16);
                let lo = (bytes[index + 2] as char).to_digit(16);
                if let (Some(hi), Some(lo)) = (hi, lo) {
                    out.push((hi * 16 + lo) as u8);
                    index += 3;
                } else {
                    out.push(b'%');
                    index += 1;
                }
            }
            b'+' => {
                out.push(b' ');
                index += 1;
            }
            byte => {
                out.push(byte);
                index += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}
