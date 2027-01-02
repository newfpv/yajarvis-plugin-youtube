use super::dial::{
    DialContext, DialServer, MAX_BODY_BYTES, MAX_CONNECTIONS, MAX_HEAD_BYTES, PairingFn,
};
use super::{CastConfig, CastState, CastStore};
use std::{
    future::Future,
    net::SocketAddr,
    pin::Pin,
    sync::{
        Arc, Mutex, Once,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::watch,
    task::JoinHandle,
};

const TEST_UUID: &str = "12345678-1234-4123-8123-123456789abc";

fn context(name: &str) -> DialContext {
    let config = CastConfig {
        enabled: true,
        name: name.into(),
        port: 0,
        grace_sec: 20,
    };
    DialContext {
        state: Arc::new(CastState::new(&config)),
        store: Arc::new(Mutex::new(CastStore {
            dial_uuid: TEST_UUID.into(),
            device_id: "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee".into(),
            name: name.into(),
            screen_id: None,
            screen_id_secret: None,
        })),
        pairing: Arc::new(Mutex::new(None)),
    }
}

async fn start(ctx: DialContext) -> (SocketAddr, watch::Sender<bool>, JoinHandle<()>) {
    let server = DialServer::bind(0).await.unwrap();
    let addr = server.local_addr();
    assert_ne!(addr.port(), 0);
    let (stop, rx) = watch::channel(false);
    let task = tokio::spawn(server.serve(ctx, rx));
    (addr, stop, task)
}

struct RawResponse {
    status: u16,
    headers: Vec<(String, String)>,
    body: String,
}

impl RawResponse {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }
}

fn parse_response(bytes: &[u8]) -> RawResponse {
    let text = String::from_utf8_lossy(bytes);
    let (head, body) = text.split_once("\r\n\r\n").expect("HTTP response head");
    let mut lines = head.split("\r\n");
    let status = lines
        .next()
        .and_then(|line| line.split(' ').nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .expect("status line");
    let headers = lines
        .filter_map(|line| {
            line.split_once(':')
                .map(|(key, value)| (key.trim().to_string(), value.trim().to_string()))
        })
        .collect();
    RawResponse {
        status,
        headers,
        body: body.to_string(),
    }
}

async fn send_raw(addr: SocketAddr, request: &[u8]) -> RawResponse {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(request).await.unwrap();
    stream.shutdown().await.unwrap();
    let mut buf = Vec::new();
    tokio::time::timeout(Duration::from_secs(3), stream.read_to_end(&mut buf))
        .await
        .expect("response timeout")
        .unwrap();
    parse_response(&buf)
}

fn request(method: &str, path: &str, host: &str, body: &str) -> Vec<u8> {
    format!(
        "{method} {path} HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/x-www-form-urlencoded\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

async fn get(addr: SocketAddr, path: &str) -> RawResponse {
    send_raw(addr, &request("GET", path, "127.0.0.1:8008", "")).await
}

async fn stop_server(stop: watch::Sender<bool>, task: JoinHandle<()>) {
    let _ = stop.send(true);
    tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .expect("server stop timeout")
        .unwrap();
}

static LOG_INIT: Once = Once::new();
static LOG_CAPTURE: AtomicBool = AtomicBool::new(false);
static LOG_LINES: Mutex<Vec<String>> = Mutex::new(Vec::new());
static TEST_LOGGER: CaptureLogger = CaptureLogger;

struct CaptureLogger;

impl log::Log for CaptureLogger {
    fn enabled(&self, metadata: &log::Metadata) -> bool {
        metadata.level() <= log::Level::Info
    }

    fn log(&self, record: &log::Record) {
        if LOG_CAPTURE.load(Ordering::SeqCst) {
            LOG_LINES.lock().unwrap().push(format!("{}", record.args()));
        }
    }

    fn flush(&self) {}
}

#[tokio::test]
async fn device_desc_apps_headers_and_xml_escaping() {
    let ctx = context("A & B <x> \"q\" 'z'");
    let (addr, stop, task) = start(ctx).await;
    let resp = send_raw(
        addr,
        &request(
            "GET",
            "/ytcr/ssdp/device-desc.xml",
            "192.168.1.50:8008",
            "",
        ),
    )
    .await;
    assert_eq!(resp.status, 200);
    assert_eq!(resp.header("Content-Type"), Some("application/xml"));
    assert_eq!(
        resp.header("Application-URL"),
        Some("http://192.168.1.50:8008/ytcr/apps")
    );
    assert_eq!(resp.header("Access-Control-Expose-Headers"), Some("Location"));
    for expected in [
        "<URLBase>http://192.168.1.50:8008/ytcr</URLBase>",
        "<deviceType>urn:dial-multiscreen-org:device:dial:1</deviceType>",
        "<friendlyName>A &amp; B &lt;x&gt; &quot;q&quot; &apos;z&apos;</friendlyName>",
        "<manufacturer>YaJarvis</manufacturer>",
        "<modelName>yajarvis-youtube</modelName>",
        &format!("<UDN>uuid:{TEST_UUID}</UDN>"),
        "<serviceType>urn:dial-multiscreen-org:service:dial:1</serviceType>",
        "<serviceId>urn:dial-multiscreen-org:serviceId:dial</serviceId>",
        "<controlURL>/ssdp/notfound</controlURL>",
        "<eventSubURL>/ssdp/notfound</eventSubURL>",
        "<SCPDURL>/ssdp/notfound</SCPDURL>",
    ] {
        assert!(resp.body.contains(expected), "нет {expected:?} в {}", resp.body);
    }

    for method in ["GET", "POST", "PUT"] {
        let resp = send_raw(addr, &request(method, "/ytcr/apps", "host", "")).await;
        assert_eq!(resp.status, 204, "метод {method}");
    }

    stop_server(stop, task).await;
}

#[tokio::test]
async fn device_desc_ignores_malicious_host_header() {
    let ctx = context("Host Test");
    let (addr, stop, task) = start(ctx.clone()).await;
    let fallback = format!("127.0.0.1:{}", addr.port());
    let too_long = "a".repeat(121);
    for bad in ["evil host", "evil<script>", too_long.as_str(), "host\tbad"] {
        let resp = send_raw(
            addr,
            &request("GET", "/ytcr/ssdp/device-desc.xml", &bad, ""),
        )
        .await;
        assert_eq!(resp.status, 200, "host {bad:?}");
        assert_eq!(
            resp.header("Application-URL"),
            Some(format!("http://{fallback}/ytcr/apps").as_str()),
            "host {bad:?}"
        );
        assert!(
            resp.body.contains(&format!("<URLBase>http://{fallback}/ytcr</URLBase>")),
            "host {bad:?}: {}",
            resp.body
        );
        assert!(!resp.body.contains("evil") && !resp.body.contains("bad"));
    }
    // Валидный IPv6/hostname Host сохраняется.
    let resp = send_raw(
        addr,
        &request("GET", "/ytcr/ssdp/device-desc.xml", "[::1]:8008", ""),
    )
    .await;
    assert_eq!(
        resp.header("Application-URL"),
        Some("http://[::1]:8008/ytcr/apps")
    );
    stop_server(stop, task).await;
}

#[tokio::test]
async fn youtube_dial_state_switches_between_stopped_and_running() {
    let ctx = context("State Test");
    let state = ctx.state.clone();
    let (addr, stop, task) = start(ctx).await;

    let resp = get(addr, "/ytcr/apps/YouTube").await;
    assert_eq!(resp.status, 200);
    assert_eq!(resp.header("Content-Type"), Some("application/xml"));
    assert!(resp.body.contains("dialVer=\"1.7\""));
    assert!(resp.body.contains("<name>YouTube</name>"));
    assert!(resp.body.contains("<options allowStop=\"false\"/>"));
    assert!(resp.body.contains("<state>stopped</state>"));
    assert!(resp.body.contains("<link rel=\"run\" href=\"run\"/>"));

    state.set_senders(1);
    let resp = get(addr, "/ytcr/apps/YouTube").await;
    assert_eq!(resp.status, 200);
    assert!(resp.body.contains("<state>running</state>"));

    state.set_senders(0);
    let resp = get(addr, "/ytcr/apps/YouTube").await;
    assert!(resp.body.contains("<state>stopped</state>"));

    assert_eq!(get(addr, "/ytcr/apps/YouTube/").await.status, 200);
    assert_eq!(get(addr, "/ytcr/apps/Other").await.status, 404);
    assert_eq!(get(addr, "/ytcr/apps/YouTube/unknown").await.status, 404);
    assert_eq!(get(addr, "/ytcr/unknown").await.status, 404);
    assert_eq!(
        send_raw(addr, &request("DELETE", "/ytcr/apps/YouTube", "host", "")).await.status,
        405
    );
    assert_eq!(
        send_raw(addr, &request("DELETE", "/ytcr/apps/Other", "host", "")).await.status,
        404
    );
    assert_eq!(
        send_raw(addr, &request("POST", "/ytcr/apps/YouTube/dial_data", "host", "{}")).await.status,
        200
    );
    assert_eq!(
        send_raw(addr, &request("PUT", "/ytcr/apps/YouTube/dial_data", "host", "{}")).await.status,
        404
    );
    assert_eq!(
        send_raw(addr, &request("POST", "/ytcr/ssdp/device-desc.xml", "host", "")).await.status,
        405
    );

    stop_server(stop, task).await;
}

#[tokio::test]
async fn youtube_launch_pairing_callback_codes_and_no_code_in_logs() {
    LOG_INIT.call_once(|| {
        let _ = log::set_logger(&TEST_LOGGER);
        log::set_max_level(log::LevelFilter::Info);
    });
    let ctx = context("Pairing Test");
    let (codes_tx, mut codes_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    let (addr, stop, task) = start(ctx.clone()).await;

    // Без callback (Lounge-сессия ещё не готова) → 503.
    let resp = send_raw(
        addr,
        &request(
            "POST",
            "/ytcr/apps/YouTube",
            "127.0.0.1:8008",
            "pairingCode=ABC123&theme=m",
        ),
    )
    .await;
    assert_eq!(resp.status, 503);
    assert!(codes_rx.try_recv().is_err());

    let code = "ABC123";
    let callback: PairingFn = Arc::new(
        move |received: String| -> Pin<Box<dyn Future<Output = Result<(), String>> + Send>> {
            let codes_tx = codes_tx.clone();
            Box::pin(async move {
                let _ = codes_tx.send(received);
                Ok(())
            })
        },
    );
    *ctx.pairing.lock().unwrap() = Some(callback);

    LOG_LINES.lock().unwrap().clear();
    LOG_CAPTURE.store(true, Ordering::SeqCst);
    let resp = send_raw(
        addr,
        &request(
            "POST",
            "/ytcr/apps/YouTube",
            "127.0.0.1:8008",
            "pairingCode=ABC123&theme=m",
        ),
    )
    .await;
    LOG_CAPTURE.store(false, Ordering::SeqCst);
    assert_eq!(resp.status, 201);
    assert_eq!(
        resp.header("Location"),
        Some("http://127.0.0.1:8008/ytcr/apps/YouTube/run")
    );
    assert_eq!(codes_rx.try_recv().as_deref(), Ok(code));
    assert!(!resp.body.contains(code));
    let logs = LOG_LINES.lock().unwrap().clone();
    assert!(
        logs.iter().any(|line| line.contains("pairing=true")),
        "ожидалась строка с pairing=true: {logs:?}"
    );
    assert!(
        logs.iter().all(|line| !line.contains(code)),
        "pairing-код не должен попадать в лог: {logs:?}"
    );

    // URL-декодирование pairingCode.
    let resp = send_raw(
        addr,
        &request(
            "POST",
            "/ytcr/apps/YouTube",
            "host",
            "pairingCode=AB%2BC%201&theme=m",
        ),
    )
    .await;
    assert_eq!(resp.status, 201);
    assert_eq!(codes_rx.try_recv().as_deref(), Ok("AB+C 1"));

    // Нет кода / пустой код → 400, callback не вызывается.
    for body in ["theme=m", "pairingCode=&theme=m"] {
        let resp = send_raw(addr, &request("POST", "/ytcr/apps/YouTube", "host", body)).await;
        assert_eq!(resp.status, 400, "тело {body:?}");
    }
    assert!(codes_rx.try_recv().is_err());

    // Callback с ошибкой → 503.
    let failing: PairingFn = Arc::new(
        |_received: String| -> Pin<Box<dyn Future<Output = Result<(), String>> + Send>> {
            Box::pin(async { Err("lounge unavailable".into()) })
        },
    );
    *ctx.pairing.lock().unwrap() = Some(failing);
    let resp = send_raw(
        addr,
        &request("POST", "/ytcr/apps/YouTube", "host", "pairingCode=XYZ789"),
    )
    .await;
    assert_eq!(resp.status, 503);

    stop_server(stop, task).await;
}

#[tokio::test]
async fn dial_limits_and_malformed_requests() {
    let (addr, stop, task) = start(context("Limits")).await;

    let oversized_body = format!(
        "POST /ytcr/apps/YouTube/dial_data HTTP/1.1\r\nHost: host\r\nContent-Length: {}\r\n\r\n",
        MAX_BODY_BYTES + 1
    );
    assert_eq!(send_raw(addr, oversized_body.as_bytes()).await.status, 413);

    let oversized_header = format!(
        "GET /ytcr/apps HTTP/1.1\r\nHost: host\r\nX-Pad: {}\r\n\r\n",
        "a".repeat(MAX_HEAD_BYTES)
    );
    assert_eq!(send_raw(addr, oversized_header.as_bytes()).await.status, 400);

    for raw in [
        "NOTHTTP\r\n\r\n".to_string(),
        "GET /ytcr/apps HTTP/1.1\r\n\r\n".to_string(),
        "GET /ytcr/apps HTTP/9.9\r\nHost: host\r\n\r\n".to_string(),
        "GET /ytcr/apps HTTP/1.1\r\nHost: host\r\nBrokenHeader\r\n\r\n".to_string(),
        "GET /ytcr/apps HTTP/1.1\r\nHost: host\r\nX: bad\u{0001}value\r\n\r\n".to_string(),
        "POST /ytcr/apps HTTP/1.1\r\nHost: host\r\nContent-Length: abc\r\n\r\n".to_string(),
        "POST /ytcr/apps HTTP/1.1\r\nHost: host\r\nContent-Length: 5\r\nContent-Length: 6\r\n\r\n".to_string(),
        "POST /ytcr/apps HTTP/1.1\r\nHost: host\r\nTransfer-Encoding: chunked\r\n\r\n".to_string(),
        "POST /ytcr/apps HTTP/1.1\r\nHost: host\r\nContent-Length: 5\r\n\r\nab".to_string(),
    ] {
        let resp = send_raw(addr, raw.as_bytes()).await;
        assert_eq!(resp.status, 400, "запрос {raw:?}");
    }

    let exact_body = "x".repeat(MAX_BODY_BYTES);
    let resp = send_raw(
        addr,
        &request("POST", "/ytcr/apps/YouTube/dial_data", "host", &exact_body),
    )
    .await;
    assert_eq!(resp.status, 200);

    stop_server(stop, task).await;
}

#[tokio::test]
async fn dial_rejects_connections_over_limit() {
    let (addr, stop, task) = start(context("Limit")).await;
    let mut held = Vec::new();
    for _ in 0..MAX_CONNECTIONS {
        held.push(TcpStream::connect(addr).await.unwrap());
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut extra = TcpStream::connect(addr).await.unwrap();
    let mut buf = [0u8; 16];
    let n = tokio::time::timeout(Duration::from_secs(2), extra.read(&mut buf))
        .await
        .expect("extra connection should be closed")
        .unwrap_or(0);
    assert_eq!(n, 0, "17-е соединение должно быть отклонено");
    drop(held);
    stop_server(stop, task).await;
}

#[tokio::test]
async fn dial_handles_concurrent_requests_and_closes_port_on_stop() {
    let (addr, stop, task) = start(context("Concurrent")).await;
    let mut clients = Vec::new();
    for _ in 0..4 {
        clients.push(tokio::spawn(async move {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            stream
                .write_all(b"GET /ytcr/apps HTTP/1.1\r\nHost: host\r\n\r\n")
                .await
                .unwrap();
            stream.shutdown().await.unwrap();
            let mut buf = Vec::new();
            stream.read_to_end(&mut buf).await.unwrap();
            parse_response(&buf).status
        }));
    }
    for client in clients {
        assert_eq!(client.await.unwrap(), 204);
    }
    stop_server(stop, task).await;
    let result = tokio::time::timeout(Duration::from_secs(5), TcpStream::connect(addr)).await;
    match result {
        Ok(Err(_)) => {}
        Ok(Ok(stream)) => {
            drop(stream);
            panic!("DIAL-порт остался открыт после остановки");
        }
        Err(_) => panic!("таймаут проверки закрытия порта"),
    }
}

#[test]
fn allowed_cast_peer_accepts_lan_and_rejects_public_ips() {
    use super::dial::is_allowed_cast_peer;
    use std::net::IpAddr;
    for ok in [
        "127.0.0.1",
        "::1",
        "10.0.0.5",
        "172.16.1.2",
        "192.168.2.15",
        "169.254.1.2",
        "100.64.0.10",
        "fd00::1",
        "fe80::1",
        "::ffff:192.168.1.10",
    ] {
        let ip: IpAddr = ok.parse().unwrap();
        assert!(is_allowed_cast_peer(ip), "expected allowed: {ok}");
    }
    for bad in ["8.8.8.8", "1.1.1.1", "100.128.0.1", "172.32.0.1", "2001:4860:4860::8888", "::ffff:8.8.8.8"] {
        let ip: IpAddr = bad.parse().unwrap();
        assert!(!is_allowed_cast_peer(ip), "expected rejected: {bad}");
    }
}
