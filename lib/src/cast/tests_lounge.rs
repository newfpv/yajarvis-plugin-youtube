use super::config::CAST_FILE;
use super::lounge::{
    BindKind, CastMessage, CastOut, LOUNGE_BASE, LOUNGE_BASE_ENV, LoungeClient,
    LoungeSessionState, OnMessage, bind_query, note_messages, parse_cast_messages,
    payload_str, resolve_lounge_base, valid_loopback_base,
};
use super::{CastConfig, CastManager, temp_dir};
use std::{
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU16, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::watch,
    task::{JoinHandle, JoinSet},
};

fn decode(input: &str) -> String {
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

fn parse_pairs(input: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for pair in input.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        out.push((decode(key), decode(value)));
    }
    out
}

fn get_pair<'a>(pairs: &'a [(String, String)], key: &str) -> Option<&'a str> {
    pairs
        .iter()
        .find(|(name, _)| name == key)
        .map(|(_, value)| value.as_str())
}

#[derive(Clone, Debug)]
struct TestRequest {
    method: String,
    path: String,
    query: Vec<(String, String)>,
    form: Vec<(String, String)>,
}

#[derive(Clone)]
struct FakeState {
    requests: Arc<Mutex<Vec<TestRequest>>>,
    token_fail: Arc<AtomicBool>,
    register_fail: Arc<AtomicBool>,
    send_status: Arc<AtomicU16>,
    init_events: Arc<Mutex<String>>,
    poll_events: Arc<Mutex<Vec<String>>>,
    poll_empty: Arc<AtomicBool>,
    poll_hold_ms: Arc<AtomicU64>,
    poll_keep_open: Arc<AtomicBool>,
    poll_stall_headers: Arc<AtomicBool>,
}

struct FakeLounge {
    addr: SocketAddr,
    state: FakeState,
    stop: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl FakeLounge {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = FakeState {
            requests: Arc::new(Mutex::new(Vec::new())),
            token_fail: Arc::new(AtomicBool::new(false)),
            register_fail: Arc::new(AtomicBool::new(false)),
            send_status: Arc::new(AtomicU16::new(200)),
            init_events: Arc::new(Mutex::new(
                r#"[[1,["c","SID1","",2]],[2,["S","GS1"]]]"#.to_string(),
            )),
            poll_events: Arc::new(Mutex::new(Vec::new())),
            poll_empty: Arc::new(AtomicBool::new(false)),
            poll_hold_ms: Arc::new(AtomicU64::new(0)),
            poll_keep_open: Arc::new(AtomicBool::new(false)),
            poll_stall_headers: Arc::new(AtomicBool::new(false)),
        };
        let (stop_tx, stop_rx) = watch::channel(false);
        let task_state = state.clone();
        let task = tokio::spawn(async move {
            let mut stop = stop_rx;
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    _ = super::wait_stop(&mut stop) => break,
                    accepted = listener.accept() => {
                        match accepted {
                            Ok((stream, _)) => {
                                let conn_stop = stop.clone();
                                connections.spawn(handle_conn(stream, task_state.clone(), conn_stop));
                            }
                            Err(_) => break,
                        }
                    }
                    Some(_) = connections.join_next(), if !connections.is_empty() => {}
                }
            }
            connections.abort_all();
            while connections.join_next().await.is_some() {}
        });
        Self {
            addr,
            state,
            stop: stop_tx,
            task,
        }
    }

    fn base(&self) -> String {
        format!("http://{}/api/lounge", self.addr)
    }

    fn requests(&self) -> Vec<TestRequest> {
        self.state.requests.lock().unwrap().clone()
    }

    async fn stop(self) {
        let _ = self.stop.send(true);
        let _ = self.task.await;
    }
}

fn respond(status: u16, body: &str) -> String {
    let reason = match status {
        200 => "OK",
        403 => "Forbidden",
        404 => "Not Found",
        410 => "Gone",
        500 => "Internal Server Error",
        _ => "Status",
    };
    format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

async fn read_request(stream: &mut TcpStream) -> Option<TestRequest> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 1024];
    let head_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        if buf.len() > 16 * 1024 {
            return None;
        }
        let n = stream.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
    let mut lines = head.split("\r\n");
    let first = lines.next()?;
    let mut parts = first.split(' ');
    let method = parts.next()?.to_string();
    let target = parts.next()?.to_string();
    let mut content_length = 0usize;
    for line in lines {
        if let Some((key, value)) = line.split_once(':')
            && key.eq_ignore_ascii_case("content-length")
        {
            content_length = value.trim().parse().ok()?;
        }
    }
    let mut body = buf[head_end + 4..].to_vec();
    while body.len() < content_length {
        let n = stream.read(&mut chunk).await.ok()?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&chunk[..n]);
    }
    body.truncate(content_length);
    let text = String::from_utf8_lossy(&body).into_owned();
    let (path, query) = target
        .split_once('?')
        .map_or((target.as_str(), ""), |(path, query)| (path, query));
    Some(TestRequest {
        method,
        path: path.to_string(),
        query: parse_pairs(query),
        form: parse_pairs(&text),
    })
}

async fn handle_conn(mut stream: TcpStream, state: FakeState, mut stop: watch::Receiver<bool>) {
    let Some(req) = read_request(&mut stream).await else {
        return;
    };
    state.requests.lock().unwrap().push(req.clone());
    let path = req.path.as_str();
    if req.method == "GET" && path.ends_with("/pairing/generate_screen_id") {
        let _ = stream
            .write_all(
                respond(
                    200,
                    r#"{"screenId":"screen-1","screenIdSecret":"secret-1"}"#,
                )
                .as_bytes(),
            )
            .await;
        let _ = stream.shutdown().await;
    } else if req.method == "POST" && path.ends_with("/pairing/get_lounge_token_batch") {
        let body = if state.token_fail.load(Ordering::Acquire) {
            respond(403, "{}")
        } else {
            respond(
                200,
                r#"{"screens":[{"loungeToken":"token-1","refreshIntervalInMillis":60000}]}"#,
            )
        };
        let _ = stream.write_all(body.as_bytes()).await;
        let _ = stream.shutdown().await;
    } else if req.method == "POST" && path.ends_with("/pairing/register_pairing_code") {
        let status = if state.register_fail.load(Ordering::Acquire) {
            403
        } else {
            200
        };
        let _ = stream.write_all(respond(status, "").as_bytes()).await;
        let _ = stream.shutdown().await;
    } else if path.ends_with("/bc/bind") && req.method == "POST" {
        let init = req.query.iter().any(|(key, _)| key == "CVER");
        if init {
            let body = state.init_events.lock().unwrap().clone();
            let _ = stream.write_all(respond(200, &body).as_bytes()).await;
        } else {
            let status = state.send_status.load(Ordering::Acquire) as u16;
            let _ = stream.write_all(respond(status, "").as_bytes()).await;
        }
        let _ = stream.shutdown().await;
    } else if path.ends_with("/bc/bind") && req.method == "GET" {
        if state.poll_stall_headers.load(Ordering::Acquire) {
            let _ = super::wait_stop(&mut stop).await;
            return;
        }
        if state.poll_empty.load(Ordering::Acquire) {
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .await;
            let _ = stream.shutdown().await;
            return;
        }
        let head = "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
        let _ = stream.write_all(head.as_bytes()).await;
        let hold_ms = state.poll_hold_ms.load(Ordering::Acquire);
        if hold_ms > 0 {
            tokio::select! {
                _ = super::wait_stop(&mut stop) => return,
                _ = tokio::time::sleep(Duration::from_millis(hold_ms)) => {}
            }
        }
        let events: Vec<String> = {
            let mut guard = state.poll_events.lock().unwrap();
            std::mem::take(&mut *guard)
        };
        if !events.is_empty() {
            let mut payload = String::new();
            for line in events {
                payload.push_str(&line);
                payload.push('\n');
            }
            if state.poll_keep_open.load(Ordering::Acquire) {
                // Отдать сообщение, но не закрывать поток (как long-poll).
                let chunk = format!("{:x}\r\n{}\r\n", payload.len(), payload);
                let _ = stream.write_all(chunk.as_bytes()).await;
                let _ = super::wait_stop(&mut stop).await;
                let _ = stream.write_all(b"0\r\n\r\n").await;
            } else {
                let chunk = format!("{:x}\r\n{}\r\n0\r\n\r\n", payload.len(), payload);
                let _ = stream.write_all(chunk.as_bytes()).await;
            }
        } else {
            let _ = super::wait_stop(&mut stop).await;
            let _ = stream.write_all(b"0\r\n\r\n").await;
        }
        let _ = stream.shutdown().await;
    } else {
        let _ = stream.write_all(respond(404, "").as_bytes()).await;
        let _ = stream.shutdown().await;
    }
}

struct EnvGuard {
    _lock: super::test_env::Lock,
    key: &'static str,
    previous: Option<String>,
}

impl EnvGuard {
    fn set(key: &'static str, value: &str) -> Self {
        let lock = super::test_env::lock();
        let previous = std::env::var(key).ok();
        unsafe {
            std::env::set_var(key, value);
        }
        Self {
            _lock: lock,
            key,
            previous,
        }
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        match &self.previous {
            Some(value) => unsafe {
                std::env::set_var(self.key, value);
            },
            None => unsafe {
                std::env::remove_var(self.key);
            },
        }
    }
}

fn test_client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(3))
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap()
}

async fn wait_for<F: Fn() -> bool>(check: F) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if check() {
            return;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("условие не выполнилось за 5 с");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

type HostCalls = Arc<Mutex<Vec<(String, serde_json::Value)>>>;

fn recording_host<F>(handler: F) -> (jarvis_home_common::Callback, HostCalls)
where
    F: Fn(&str, &serde_json::Value) -> Result<serde_json::Value, String> + Send + Sync + 'static,
{
    let calls: HostCalls = Arc::new(Mutex::new(Vec::new()));
    let calls_ref = calls.clone();
    let handler = Arc::new(handler);
    let callback: jarvis_home_common::Callback = Arc::new(move |method, params| {
        calls_ref.lock().unwrap().push((method.clone(), params.clone()));
        let reply = handler(&method, &params);
        Box::pin(async move { reply })
    });
    (callback, calls)
}

fn msg(name: &str, payload: Option<serde_json::Value>) -> CastMessage {
    CastMessage {
        aid: 0,
        name: name.to_string(),
        payload,
    }
}

#[test]
fn parse_cast_messages_matches_go_fixture_and_edge_cases() {
    let fixture = r#"[[7,["c","SIDXYZ","",8]],[8,["S","gsess-1"]],[9,["loungeStatus",{"devices":"[{\"type\":\"REMOTE_CONTROL\",\"id\":\"a\"}]"}]],[10,["noop"]],[11,["setPlaylist",{"listId":"RDAMVM1","videoIds":"dQw4w9WgXcQ,kJQP7kiw5Fk","currentIndex":"1","videoId":"kJQP7kiw5Fk","currentTime":"0"}]]]"#;
    let messages = parse_cast_messages(fixture);
    assert_eq!(messages.len(), 5);
    let mut state = LoungeSessionState::default();
    note_messages(&mut state, &messages);
    assert_eq!(state.sid, "SIDXYZ");
    assert_eq!(state.gsid, "gsess-1");
    assert_eq!(state.aid, 11);
    assert_eq!(
        payload_str(messages[4].payload.as_ref(), "currentIndex"),
        "1"
    );
    assert_eq!(
        payload_str(messages[4].payload.as_ref(), "listId"),
        "RDAMVM1"
    );
    assert_eq!(messages[3].name, "noop");
    assert!(messages[3].payload.is_none());

    // `]`, `}` и экранированные кавычки внутри JSON-строк.
    let tricky = r#"[[1,["setPlaylist",{"listId":"a]b}c","s":"q\"]]x"}]]]"#;
    let messages = parse_cast_messages(tricky);
    assert_eq!(messages.len(), 1);
    assert_eq!(
        payload_str(messages[0].payload.as_ref(), "listId"),
        "a]b}c"
    );
    assert_eq!(
        messages[0].payload.as_ref().unwrap()["s"].as_str(),
        Some("q\"]]x")
    );

    // Переводы строк внутри потока.
    let multiline = "[[7,[\"c\",\"SIDXYZ\",\"\",8]],\r\n[8,[\"S\",\"gsess-1\"]]]\n";
    let messages = parse_cast_messages(multiline);
    assert_eq!(messages.len(), 2);
    let mut state = LoungeSessionState::default();
    note_messages(&mut state, &messages);
    assert_eq!(state.sid, "SIDXYZ");
    assert_eq!(state.gsid, "gsess-1");

    // Несколько сообщений в одной строке + произвольные payload.
    let multi = r#"[[1,["a",1]],[2,["b","text"]],[3,["c",{"nested":[1,{"x":true}]}]]]"#;
    let messages = parse_cast_messages(multi);
    assert_eq!(messages.len(), 3);
    assert_eq!(messages[0].payload, Some(serde_json::json!(1)));
    assert_eq!(messages[1].payload, Some(serde_json::json!("text")));
    assert_eq!(
        messages[2].payload.as_ref().unwrap()["nested"][1]["x"],
        true
    );

    // Битый ввод игнорируется, валидное сообщение находится.
    let malformed = r#"garbage [x,["bad"]] [1,["unterminated] [[2,["ok"]]] trailing"#;
    let messages = parse_cast_messages(malformed);
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].aid, 2);
    assert_eq!(messages[0].name, "ok");
    assert!(parse_cast_messages("").is_empty());
    assert!(parse_cast_messages("[[]]").is_empty());
}

#[test]
fn parse_cast_messages_handles_large_malformed_input_without_quadratic_scan() {
    // Повторяющиеся незакрытые payload: наивный сдвиг на 1 даёт O(n²).
    let input = "[1,[\"a\",".repeat(64 * 1024);
    let started = std::time::Instant::now();
    let messages = parse_cast_messages(&input);
    assert!(messages.is_empty());
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "разбор {} байт занял {:?}",
        input.len(),
        started.elapsed()
    );
}

#[test]
fn bind_query_includes_screen_secret_and_kinds() {
    let mut state = LoungeSessionState {
        device_id: "device-id".into(),
        name: "Yandex Lite".into(),
        screen_id_secret: Some("screen-secret".into()),
        lounge_token: "token".into(),
        sid: "SID1".into(),
        gsid: "GS1".into(),
        aid: 7,
        rid: 41000,
        ofs: 0,
    };
    let init = parse_pairs(&bind_query(&mut state, BindKind::Init));
    assert_eq!(state.rid, 41001);
    assert_eq!(get_pair(&init, "screenIdSecret"), Some("screen-secret"));
    assert_eq!(
        get_pair(&init, "enforce_screen_id_secret_validation"),
        Some("true")
    );
    assert_eq!(get_pair(&init, "name"), Some("Yandex Lite"));
    assert_eq!(get_pair(&init, "loungeIdToken"), Some("token"));
    assert_eq!(get_pair(&init, "device"), Some("LOUNGE_SCREEN"));
    assert_eq!(get_pair(&init, "id"), Some("device-id"));
    assert_eq!(get_pair(&init, "app"), Some("ytcr"));
    assert_eq!(get_pair(&init, "theme"), Some("m"));
    assert_eq!(get_pair(&init, "capabilities"), Some("dsp,mic,dpa,ntb"));
    assert_eq!(get_pair(&init, "cst"), Some("m"));
    assert_eq!(get_pair(&init, "mdxVersion"), Some("2"));
    assert_eq!(get_pair(&init, "VER"), Some("8"));
    assert_eq!(get_pair(&init, "v"), Some("2"));
    assert_eq!(get_pair(&init, "t"), Some("1"));
    assert_eq!(get_pair(&init, "CVER"), Some("1"));
    assert_eq!(get_pair(&init, "RID"), Some("41000"));
    assert!(get_pair(&init, "deviceInfo").is_some());
    assert_eq!(get_pair(&init, "obfuscatedGaiaId"), Some(""));
    let zx = get_pair(&init, "zx").unwrap();
    assert_eq!(zx.len(), 12);
    assert!(zx.bytes().all(|byte| byte.is_ascii_hexdigit()));

    let rpc = parse_pairs(&bind_query(&mut state, BindKind::Rpc));
    assert_eq!(state.rid, 41001);
    assert_eq!(get_pair(&rpc, "RID"), Some("rpc"));
    assert_eq!(get_pair(&rpc, "SID"), Some("SID1"));
    assert_eq!(get_pair(&rpc, "CI"), Some("0"));
    assert_eq!(get_pair(&rpc, "AID"), Some("7"));
    assert_eq!(get_pair(&rpc, "gsessionid"), Some("GS1"));
    assert_eq!(get_pair(&rpc, "TYPE"), Some("xmlhttp"));
    assert!(get_pair(&rpc, "deviceInfo").is_none());
    assert_eq!(get_pair(&rpc, "screenIdSecret"), Some("screen-secret"));

    let send = parse_pairs(&bind_query(&mut state, BindKind::Send));
    assert_eq!(state.rid, 41002);
    assert_eq!(get_pair(&send, "RID"), Some("41001"));
    assert_eq!(get_pair(&send, "SID"), Some("SID1"));
    assert_eq!(get_pair(&send, "AID"), Some("7"));
    assert_eq!(get_pair(&send, "gsessionid"), Some("GS1"));
    assert!(get_pair(&send, "deviceInfo").is_some());

    let mut no_secret = LoungeSessionState {
        device_id: "d".into(),
        name: "N".into(),
        screen_id_secret: None,
        lounge_token: "tok".into(),
        sid: "s".into(),
        gsid: "g".into(),
        aid: -1,
        rid: 1,
        ofs: 0,
    };
    let query = parse_pairs(&bind_query(&mut no_secret, BindKind::Rpc));
    assert!(get_pair(&query, "screenIdSecret").is_none());
    assert!(get_pair(&query, "enforce_screen_id_secret_validation").is_none());
    no_secret.screen_id_secret = Some(String::new());
    let query = parse_pairs(&bind_query(&mut no_secret, BindKind::Rpc));
    assert!(get_pair(&query, "screenIdSecret").is_none());
}

#[test]
fn loopback_base_override_validation() {
    assert_eq!(
        valid_loopback_base("http://127.0.0.1:1234/api/lounge").as_deref(),
        Some("http://127.0.0.1:1234/api/lounge")
    );
    assert_eq!(
        valid_loopback_base("http://127.0.0.1:1234/").as_deref(),
        Some("http://127.0.0.1:1234")
    );
    assert!(valid_loopback_base("https://localhost:8443").is_some());
    assert!(valid_loopback_base("http://[::1]:9/api").is_some());
    for bad in [
        "https://www.youtube.com/api/lounge",
        "http://127.0.0.1.evil:80",
        "http://localhost@evil/",
        "http://user:pass@127.0.0.1:80",
        "ftp://127.0.0.1",
        "http://10.0.0.1:80",
        "http://[::2]:80",
        "http://127.0.0.1:80/?q=1",
        "http://127.0.0.1:80/#frag",
        "not a url",
    ] {
        assert!(valid_loopback_base(bad).is_none(), "должен отклонить {bad:?}");
    }
    {
        let _guard = EnvGuard::set(LOUNGE_BASE_ENV, "https://example.com/api/lounge");
        assert_eq!(resolve_lounge_base(), LOUNGE_BASE);
    }
    {
        let _guard = EnvGuard::set(LOUNGE_BASE_ENV, "http://127.0.0.1:9999/api/lounge/");
        assert_eq!(resolve_lounge_base(), "http://127.0.0.1:9999/api/lounge");
    }
}

#[tokio::test]
async fn lounge_client_generate_token_and_pairing() {
    let fake = FakeLounge::start().await;
    let client = LoungeClient::with_base(test_client(), fake.base());
    let screen = client.generate_screen_id().await.unwrap();
    assert_eq!(screen.screen_id, "screen-1");
    assert_eq!(screen.screen_id_secret, "secret-1");
    let token = client.lounge_token(&screen.screen_id).await.unwrap();
    assert_eq!(token.token, "token-1");
    assert_eq!(token.refresh_ms, 60000);

    client
        .register_pairing_code("screen-1", "secret-1", "Name", "device-1", "ABC123")
        .await
        .unwrap();
    assert_eq!(
        client
            .register_pairing_code("", "", "Name", "device-1", "ABC123")
            .await
            .unwrap_err(),
        "lounge session not ready"
    );
    let requests = fake.requests();
    let generate = requests
        .iter()
        .find(|r| r.path.ends_with("/pairing/generate_screen_id"))
        .unwrap();
    assert_eq!(generate.method, "GET");
    assert_eq!(
        get_pair(&generate.query, "enable_screen_id_secret_generation"),
        Some("true")
    );
    let token_req = requests
        .iter()
        .find(|r| r.path.ends_with("/pairing/get_lounge_token_batch"))
        .unwrap();
    assert_eq!(token_req.method, "POST");
    assert_eq!(get_pair(&token_req.form, "screen_ids"), Some("screen-1"));
    let pair = requests
        .iter()
        .find(|r| r.path.ends_with("/pairing/register_pairing_code"))
        .unwrap();
    assert_eq!(get_pair(&pair.form, "access_type"), Some("permanent"));
    assert_eq!(get_pair(&pair.form, "app"), Some("ytcr"));
    assert_eq!(get_pair(&pair.form, "pairing_code"), Some("ABC123"));
    assert_eq!(get_pair(&pair.form, "screen_id"), Some("screen-1"));
    assert_eq!(get_pair(&pair.form, "screen_name"), Some("Name"));
    assert_eq!(get_pair(&pair.form, "device_id"), Some("device-1"));
    assert_eq!(get_pair(&pair.form, "screenIdSecret"), Some("secret-1"));
    assert_eq!(
        get_pair(&pair.form, "enforce_screen_id_secret_validation"),
        Some("true")
    );

    fake.state.register_fail.store(true, Ordering::SeqCst);
    let error = client
        .register_pairing_code("screen-1", "secret-1", "Name", "device-1", "XYZ789")
        .await
        .unwrap_err();
    assert_eq!(error, "register_pairing_code: HTTP 403");
    assert!(!error.contains("secret-1"));
    assert!(!error.contains("XYZ789"));

    fake.state.token_fail.store(true, Ordering::SeqCst);
    let error = client.lounge_token("screen-1").await.unwrap_err();
    assert_eq!(error, "get_lounge_token_batch: HTTP 403");
    assert!(!error.contains("secret-1"));
    fake.stop().await;
}

#[tokio::test]
async fn lounge_send_form_ofs_and_reconnect() {
    let fake = FakeLounge::start().await;
    let client = LoungeClient::with_base(test_client(), fake.base());
    let state = Arc::new(Mutex::new(LoungeSessionState {
        device_id: "device-1".into(),
        name: "Cast".into(),
        screen_id_secret: Some("secret-1".into()),
        lounge_token: "token-1".into(),
        sid: "SID1".into(),
        gsid: "GS1".into(),
        aid: 5,
        rid: 41000,
        ofs: 0,
    }));
    let msgs = vec![
        CastOut::new("onStateChange").field("state", "1"),
        CastOut::new("noop"),
    ];
    client.send(&state, &msgs).await.unwrap();
    assert_eq!(state.lock().unwrap().ofs, 2);
    assert_eq!(state.lock().unwrap().rid, 41001);
    let requests = fake.requests();
    let first = requests
        .iter()
        .find(|r| r.method == "POST" && r.path.ends_with("/bc/bind"))
        .unwrap();
    assert_eq!(get_pair(&first.query, "SID"), Some("SID1"));
    assert_eq!(get_pair(&first.query, "screenIdSecret"), Some("secret-1"));
    assert_eq!(get_pair(&first.form, "count"), Some("2"));
    assert_eq!(get_pair(&first.form, "ofs"), Some("0"));
    assert_eq!(get_pair(&first.form, "req0__sc"), Some("onStateChange"));
    assert_eq!(get_pair(&first.form, "req0_state"), Some("1"));
    assert_eq!(get_pair(&first.form, "req1__sc"), Some("noop"));

    client
        .send(&state, &[CastOut::new("nowPlaying").field("videoId", "dQw4w9WgXcQ")])
        .await
        .unwrap();
    assert_eq!(state.lock().unwrap().ofs, 3);
    let second = fake
        .requests()
        .into_iter()
        .filter(|r| r.method == "POST" && r.path.ends_with("/bc/bind"))
        .last()
        .unwrap();
    assert_eq!(get_pair(&second.form, "count"), Some("1"));
    assert_eq!(get_pair(&second.form, "ofs"), Some("2"));
    assert_eq!(get_pair(&second.form, "req0__sc"), Some("nowPlaying"));
    assert_eq!(
        get_pair(&second.form, "req0_videoId"),
        Some("dQw4w9WgXcQ")
    );

    fake.state.send_status.store(410, Ordering::SeqCst);
    let error = client
        .send(&state, &[CastOut::new("onStateChange")])
        .await
        .unwrap_err();
    assert!(matches!(error, super::lounge::SendError::Reconnect(_)));
    fake.state.send_status.store(200, Ordering::SeqCst);

    let empty_sid = Arc::new(Mutex::new(LoungeSessionState::default()));
    client.send(&empty_sid, &[CastOut::new("noop")]).await.unwrap();
    fake.stop().await;
}

#[tokio::test]
async fn run_lounge_session_happy_path_and_stop() {
    let fake = FakeLounge::start().await;
    *fake.state.init_events.lock().unwrap() =
        r#"[[1,["c","SID1","",2]],[2,["S","GS1"]],[3,["loungeStatus",{"devices":"[]"}]]]"#.into();
    fake.state
        .poll_events
        .lock()
        .unwrap()
        .push(r#"[[4,["getNowPlaying"]]]"#.into());
    let dir = temp_dir("lounge-session");
    let store = Arc::new(Mutex::new(super::config::CastStore::default()));
    store.lock().unwrap().name = "Session Test".into();
    let state = Arc::new(Mutex::new(LoungeSessionState::default()));
    let got = Arc::new(Mutex::new(Vec::<String>::new()));
    let ready = Arc::new(AtomicBool::new(false));
    let client = LoungeClient::with_base(test_client(), fake.base());
    let client_cb = client.clone();
    let state_cb = state.clone();
    let got_cb = got.clone();
    let on_message: OnMessage = Arc::new(move |message: CastMessage| {
        let client = client_cb.clone();
        let state = state_cb.clone();
        let got = got_cb.clone();
        Box::pin(async move {
            got.lock().unwrap().push(message.name.clone());
            if message.name == "getNowPlaying" {
                let out = CastOut::new("nowPlaying").field("videoId", "dQw4w9WgXcQ");
                let _ = client.send(&state, &[out]).await;
            }
        })
    });
    let (stop_tx, stop_rx) = watch::channel(false);
    let (_cancel_tx, cancel_rx) = watch::channel(false);
    let ready_flag = ready.clone();
    let runner_client = client.clone();
    let runner_store = store.clone();
    let runner_state = state.clone();
    let runner_dir = dir.clone();
    let task = tokio::spawn(async move {
        runner_client
            .run_lounge_session(
                runner_state,
                runner_store,
                runner_dir,
                on_message,
                || ready_flag.store(true, Ordering::SeqCst),
                stop_rx,
                cancel_rx,
            )
            .await
    });
    wait_for(|| {
        fake.requests().iter().any(|r| {
            r.method == "POST"
                && r.path.ends_with("/bc/bind")
                && get_pair(&r.form, "req0__sc") == Some("nowPlaying")
        })
    })
    .await;
    assert!(ready.load(Ordering::SeqCst));
    let stored = store.lock().unwrap().clone();
    assert_eq!(stored.screen_id.as_deref(), Some("screen-1"));
    assert_eq!(stored.screen_id_secret.as_deref(), Some("secret-1"));
    let file = dir.join(CAST_FILE);
    assert!(file.is_file());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&file).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    let names = got.lock().unwrap().clone();
    assert!(names.contains(&"loungeStatus".to_string()));
    assert!(names.contains(&"getNowPlaying".to_string()));
    let requests = fake.requests();
    let init = requests
        .iter()
        .find(|r| r.method == "POST" && r.query.iter().any(|(k, _)| k == "CVER"))
        .unwrap();
    assert_eq!(get_pair(&init.form, "count"), Some("0"));
    assert_eq!(
        get_pair(&init.query, "enforce_screen_id_secret_validation"),
        Some("true")
    );
    assert_eq!(get_pair(&init.query, "screenIdSecret"), Some("secret-1"));
    let send = requests
        .iter()
        .find(|r| {
            r.method == "POST"
                && r.path.ends_with("/bc/bind")
                && get_pair(&r.form, "req0__sc") == Some("nowPlaying")
        })
        .unwrap();
    assert_eq!(
        get_pair(&send.form, "req0_videoId"),
        Some("dQw4w9WgXcQ")
    );
    assert_eq!(get_pair(&send.form, "count"), Some("1"));
    assert_eq!(get_pair(&send.form, "ofs"), Some("0"));
    let _ = stop_tx.send(true);
    tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    fake.stop().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn run_lounge_session_token_error_clears_screen() {
    let fake = FakeLounge::start().await;
    fake.state.token_fail.store(true, Ordering::SeqCst);
    let dir = temp_dir("lounge-token-fail");
    let store = Arc::new(Mutex::new(super::config::CastStore::default()));
    {
        let mut stored = store.lock().unwrap();
        stored.name = "Token Fail".into();
        stored.screen_id = Some("old-screen".into());
        stored.screen_id_secret = Some("old-secret".into());
    }
    let state = Arc::new(Mutex::new(LoungeSessionState::default()));
    let client = LoungeClient::with_base(test_client(), fake.base());
    let (_stop_tx, stop_rx) = watch::channel(false);
    let (_cancel_tx, cancel_rx) = watch::channel(false);
    let on_message: OnMessage = Arc::new(|_message| Box::pin(async {}));
    let error = client
        .run_lounge_session(
            state,
            store.clone(),
            dir.clone(),
            on_message,
            || {},
            stop_rx,
            cancel_rx,
        )
        .await
        .unwrap_err();
    assert_eq!(error, "get_lounge_token_batch: HTTP 403");
    let stored = store.lock().unwrap().clone();
    assert!(stored.screen_id.is_none());
    assert!(stored.screen_id_secret.is_none());
    let raw = std::fs::read_to_string(dir.join(CAST_FILE)).unwrap();
    assert!(!raw.contains("old-secret"));
    assert!(!raw.contains("old-screen"));
    assert!(
        !fake
            .requests()
            .iter()
            .any(|r| r.path.ends_with("/pairing/generate_screen_id"))
    );
    fake.stop().await;
    let _ = std::fs::remove_dir_all(&dir);
}

fn dial_post_request(port: u16, body: &str) -> Vec<u8> {
    format!(
        "POST /ytcr/apps/YouTube HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Type: application/x-www-form-urlencoded\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

async fn dial_status(port: u16, body: &str) -> u16 {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    stream
        .write_all(&dial_post_request(port, body))
        .await
        .unwrap();
    stream.shutdown().await.unwrap();
    let mut buf = Vec::new();
    tokio::time::timeout(Duration::from_secs(3), stream.read_to_end(&mut buf))
        .await
        .unwrap()
        .unwrap();
    let text = String::from_utf8_lossy(&buf);
    text.split_whitespace()
        .nth(1)
        .and_then(|code| code.parse::<u16>().ok())
        .unwrap_or(0)
}

#[tokio::test]
async fn manager_dial_pairing_registers_code_via_fake_lounge() {
    let fake = FakeLounge::start().await;
    let _env = EnvGuard::set(LOUNGE_BASE_ENV, &fake.base());
    let dir = temp_dir("manager-pair");
    let port = free_port();
    let manager = CastManager::new(dir.clone());
    manager.configure(CastConfig {
        enabled: true,
        name: "Pairing Test".into(),
        port,
        grace_sec: 0,
    });
    wait_for(|| {
        manager.status()["dial"] == true
            && manager
                .store()
                .lock()
                .unwrap()
                .screen_id
                .as_deref()
                .is_some()
    })
    .await;
    let stored = manager.store().lock().unwrap().clone();
    assert_eq!(stored.screen_id.as_deref(), Some("screen-1"));
    assert_eq!(stored.screen_id_secret.as_deref(), Some("secret-1"));
    let status = dial_status(port, "pairingCode=1234&theme=m").await;
    assert_eq!(status, 201);
    wait_for(|| {
        fake.requests()
            .iter()
            .any(|r| r.path.ends_with("/pairing/register_pairing_code"))
    })
    .await;
    let request = fake
        .requests()
        .into_iter()
        .find(|r| r.path.ends_with("/pairing/register_pairing_code"))
        .unwrap();
    assert_eq!(get_pair(&request.form, "pairing_code"), Some("1234"));
    assert_eq!(get_pair(&request.form, "screen_id"), Some("screen-1"));
    assert_eq!(get_pair(&request.form, "screenIdSecret"), Some("secret-1"));
    assert_eq!(get_pair(&request.form, "screen_name"), Some("Pairing Test"));
    assert_eq!(
        get_pair(&request.form, "device_id"),
        Some(stored.device_id.as_str())
    );
    assert_eq!(get_pair(&request.form, "access_type"), Some("permanent"));
    assert_eq!(get_pair(&request.form, "app"), Some("ytcr"));
    assert_eq!(
        get_pair(&request.form, "enforce_screen_id_secret_validation"),
        Some("true")
    );
    manager.stop_and_wait().await;
    fake.stop().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn manager_dial_pairing_without_lounge_returns_503() {
    let _env = EnvGuard::set(LOUNGE_BASE_ENV, "http://127.0.0.1:1");
    let dir = temp_dir("manager-pair-503");
    let port = free_port();
    let manager = CastManager::new(dir.clone());
    manager.configure(CastConfig {
        enabled: true,
        name: "No Lounge".into(),
        port,
        grace_sec: 0,
    });
    wait_for(|| manager.status()["dial"] == true).await;
    assert!(manager.store().lock().unwrap().screen_id.is_none());
    assert_eq!(dial_status(port, "pairingCode=5555&theme=m").await, 503);
    manager.stop_and_wait().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn manager_lounge_respects_network_route_error_without_direct_wan() {
    let fake = FakeLounge::start().await;
    let _env = EnvGuard::set(LOUNGE_BASE_ENV, &fake.base());
    let (host, calls) = recording_host(|method, _params| match method {
        "network" => Ok(serde_json::json!({"error": "vpn down"})),
        "net.status" => Ok(serde_json::json!({"ipv4": "192.0.2.10"})),
        _ => Ok(serde_json::json!({})),
    });
    let dir = temp_dir("route-error");
    let port = free_port();
    let manager = CastManager::new_with_services(dir.clone(), host);
    manager.configure(CastConfig {
        enabled: true,
        name: "Route Error".into(),
        port,
        grace_sec: 0,
    });
    wait_for(|| manager.status()["dial"] == true).await;
    wait_for(|| manager.status()["session"] == "reconnecting").await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(
        calls
            .lock()
            .unwrap()
            .iter()
            .any(|(method, _)| method == "network"),
        "должен быть запрос маршрута network"
    );
    assert!(
        fake.requests().is_empty(),
        "при ошибке network прямой запрос к Lounge недопустим: {:?}",
        fake.requests()
    );
    assert_eq!(dial_status(port, "pairingCode=1234&theme=m").await, 503);
    assert!(fake.requests().is_empty());
    manager.stop_and_wait().await;
    fake.stop().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn manager_lounge_allows_direct_when_network_route_empty() {
    let fake = FakeLounge::start().await;
    let _env = EnvGuard::set(LOUNGE_BASE_ENV, &fake.base());
    let (host, _calls) = recording_host(|method, _params| match method {
        "network" => Ok(serde_json::json!({})),
        "net.status" => Ok(serde_json::json!({"ipv4": "192.0.2.10"})),
        _ => Ok(serde_json::json!({})),
    });
    let dir = temp_dir("route-empty");
    let port = free_port();
    let manager = CastManager::new_with_services(dir.clone(), host);
    manager.configure(CastConfig {
        enabled: true,
        name: "Route Empty".into(),
        port,
        grace_sec: 0,
    });
    wait_for(|| {
        fake.requests()
            .iter()
            .any(|req| req.path.ends_with("/pairing/generate_screen_id"))
    })
    .await;
    manager.stop_and_wait().await;
    fake.stop().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn run_lounge_session_sleeps_on_immediate_empty_poll() {
    let fake = FakeLounge::start().await;
    fake.state.poll_empty.store(true, Ordering::SeqCst);
    let dir = temp_dir("lounge-empty-poll");
    let store = Arc::new(Mutex::new(super::config::CastStore::default()));
    store.lock().unwrap().name = "Empty Poll".into();
    let state = Arc::new(Mutex::new(LoungeSessionState::default()));
    let client = LoungeClient::with_base(test_client(), fake.base());
    let (stop_tx, stop_rx) = watch::channel(false);
    let (_cancel_tx, cancel_rx) = watch::channel(false);
    let ready = Arc::new(AtomicBool::new(false));
    let ready_flag = ready.clone();
    let on_message: OnMessage = Arc::new(|_message| Box::pin(async {}));
    let runner_client = client.clone();
    let runner_store = store.clone();
    let runner_state = state.clone();
    let runner_dir = dir.clone();
    let task = tokio::spawn(async move {
        runner_client
            .run_lounge_session(
                runner_state,
                runner_store,
                runner_dir,
                on_message,
                || ready_flag.store(true, Ordering::SeqCst),
                stop_rx,
                cancel_rx,
            )
            .await
    });
    wait_for(|| ready.load(Ordering::SeqCst)).await;
    tokio::time::sleep(Duration::from_millis(650)).await;
    let polls = fake
        .requests()
        .iter()
        .filter(|req| req.method == "GET" && req.path.ends_with("/bc/bind"))
        .count();
    assert!(
        (1..=4).contains(&polls),
        "пустой 200 не должен крутить tight loop, поллов: {polls}"
    );
    let _ = stop_tx.send(true);
    tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .expect("stop должен прерывать паузу между поллами")
        .unwrap()
        .unwrap();
    fake.stop().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn lounge_client_builder_matches_home_common_route_rules() {
    let empty = super::build_lounge_client(&serde_json::json!({}));
    assert!(empty.is_ok(), "пустой route должен собирать клиент");
    let valid = super::build_lounge_client(&serde_json::json!({
        "socks": "127.0.0.1:1080",
        "user": "u",
        "pass": "p"
    }));
    assert!(valid.is_ok(), "валидный loopback SOCKS route должен собираться");
    let valid_v6 = super::build_lounge_client(&serde_json::json!({
        "socks": "[::1]:1080",
        "user": "u",
        "pass": "p"
    }));
    assert!(valid_v6.is_ok());

    assert_eq!(
        super::build_lounge_client(&serde_json::json!({"error": "vpn down"}))
            .err()
            .as_deref(),
        Some("vpn down")
    );
    assert_eq!(
        super::build_lounge_client(&serde_json::json!("not-object"))
            .err()
            .as_deref(),
        Some("Нет маршрута подключения")
    );
    for bad in [
        serde_json::json!({"socks": "not-a-socket", "user": "u", "pass": "p"}),
        serde_json::json!({"socks": "192.0.2.1:1080", "user": "u", "pass": "p"}),
        serde_json::json!({"socks": "127.0.0.1:0", "user": "u", "pass": "p"}),
        serde_json::json!({"socks": "127.0.0.1:1080", "user": "", "pass": "p"}),
        serde_json::json!({"socks": "127.0.0.1:1080", "user": "u", "pass": ""}),
        serde_json::json!({"socks": "127.0.0.1:1080", "user": "u".repeat(256), "pass": "p"}),
        serde_json::json!({"socks": "127.0.0.1:1080", "user": "u", "pass": "p".repeat(256)}),
    ] {
        assert_eq!(
            super::build_lounge_client(&bad).err().as_deref(),
            Some("Неверный SOCKS VPN"),
            "должен отклонить {bad:?}"
        );
    }
    for incomplete in [
        serde_json::json!({"user": "u"}),
        serde_json::json!({"pass": "p"}),
        serde_json::json!({"socks": null}),
        serde_json::json!({"socks": 123, "user": "u", "pass": "p"}),
    ] {
        assert_eq!(
            super::build_lounge_client(&incomplete).err().as_deref(),
            Some("Неполный маршрут VPN"),
            "должен отклонить неполный route {incomplete:?}"
        );
    }
}

#[test]
fn normal_requests_keep_20s_request_timeout() {
    // Таймаут обычных запросов (generate_screen_id/token/pairing/bind init/send)
    // задаётся per-request `.timeout(REQ_TIMEOUT)` в get_limited/post_form.
    assert_eq!(super::lounge::REQ_TIMEOUT, Duration::from_secs(20));
}

#[tokio::test]
async fn lounge_long_poll_stays_open_and_delivers_message_without_reconnect() {
    let fake = FakeLounge::start().await;
    fake.state.poll_hold_ms.store(2500, Ordering::SeqCst);
    fake.state.poll_keep_open.store(true, Ordering::SeqCst);
    fake.state
        .poll_events
        .lock()
        .unwrap()
        .push(r#"[[4,["getNowPlaying"]]]"#.into());
    let dir = temp_dir("lounge-long-poll");
    let store = Arc::new(Mutex::new(super::config::CastStore::default()));
    store.lock().unwrap().name = "Long Poll".into();
    let state = Arc::new(Mutex::new(LoungeSessionState::default()));
    let got = Arc::new(Mutex::new(Vec::<String>::new()));
    let ready = Arc::new(AtomicBool::new(false));
    let client = LoungeClient::with_base(
        super::build_lounge_client(&serde_json::json!({})).unwrap(),
        fake.base(),
    );
    let got_cb = got.clone();
    let on_message: OnMessage = Arc::new(move |message: CastMessage| {
        let got = got_cb.clone();
        Box::pin(async move {
            got.lock().unwrap().push(message.name.clone());
        })
    });
    let (stop_tx, stop_rx) = watch::channel(false);
    let (_cancel_tx, cancel_rx) = watch::channel(false);
    let ready_flag = ready.clone();
    let runner_client = client.clone();
    let runner_store = store.clone();
    let runner_state = state.clone();
    let runner_dir = dir.clone();
    let started = tokio::time::Instant::now();
    let task = tokio::spawn(async move {
        runner_client
            .run_lounge_session(
                runner_state,
                runner_store,
                runner_dir,
                on_message,
                || ready_flag.store(true, Ordering::SeqCst),
                stop_rx,
                cancel_rx,
            )
            .await
    });
    wait_for(|| ready.load(Ordering::SeqCst)).await;
    wait_for(|| got.lock().unwrap().iter().any(|name| name == "getNowPlaying")).await;
    assert!(
        started.elapsed() >= Duration::from_millis(2000),
        "long-poll должен оставаться открытым до push, прошло {:?}",
        started.elapsed()
    );
    // После доставки сообщения поток всё ещё открыт: сессия не переподключалась.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!task.is_finished(), "сессия не должна завершаться/переподключаться");
    let requests = fake.requests();
    let init_count = requests
        .iter()
        .filter(|r| {
            r.method == "POST"
                && r.path.ends_with("/bc/bind")
                && r.query.iter().any(|(k, _)| k == "CVER")
        })
        .count();
    assert_eq!(init_count, 1, "bind init должен быть один (без переподключения)");
    let poll_count = requests
        .iter()
        .filter(|r| r.method == "GET" && r.path.ends_with("/bc/bind"))
        .count();
    assert_eq!(poll_count, 1, "открытый long-poll не должен переоткрываться");
    assert_eq!(
        requests
            .iter()
            .filter(|r| r.path.ends_with("/pairing/generate_screen_id"))
            .count(),
        1,
        "screen id не должен перегенерироваться"
    );
    let _ = stop_tx.send(true);
    tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .expect("stop должен прерывать открытый long-poll")
        .unwrap()
        .unwrap();
    fake.stop().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn lounge_long_poll_header_wait_is_cancelled_by_stop_and_cancel() {
    for cancel in [true, false] {
        let fake = FakeLounge::start().await;
        fake.state.poll_stall_headers.store(true, Ordering::SeqCst);
        let dir = temp_dir("lounge-stall-headers");
        let store = Arc::new(Mutex::new(super::config::CastStore::default()));
        store.lock().unwrap().name = "Stall Headers".into();
        let state = Arc::new(Mutex::new(LoungeSessionState::default()));
        let ready = Arc::new(AtomicBool::new(false));
        let client = LoungeClient::with_base(
            super::build_lounge_client(&serde_json::json!({})).unwrap(),
            fake.base(),
        );
        let on_message: OnMessage = Arc::new(|_message| Box::pin(async {}));
        let (stop_tx, stop_rx) = watch::channel(false);
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let ready_flag = ready.clone();
        let runner_client = client.clone();
        let runner_store = store.clone();
        let runner_state = state.clone();
        let runner_dir = dir.clone();
        let task = tokio::spawn(async move {
            runner_client
                .run_lounge_session(
                    runner_state,
                    runner_store,
                    runner_dir,
                    on_message,
                    || ready_flag.store(true, Ordering::SeqCst),
                    stop_rx,
                    cancel_rx,
                )
                .await
        });
        wait_for(|| ready.load(Ordering::SeqCst)).await;
        wait_for(|| {
            fake.requests()
                .iter()
                .any(|req| req.method == "GET" && req.path.ends_with("/bc/bind"))
        })
        .await;
        if cancel {
            let _ = cancel_tx.send(true);
        } else {
            let _ = stop_tx.send(true);
        }
        let result = tokio::time::timeout(Duration::from_secs(3), task)
            .await
            .expect("stop/cancel должен прерывать ожидание заголовков long-poll")
            .unwrap();
        if cancel {
            assert_eq!(result.unwrap_err(), "lounge reconnect");
        } else {
            result.unwrap();
        }
        fake.stop().await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[test]
fn message_helper_builds_cast_message() {
    let message = msg("noop", None);
    assert_eq!(message.name, "noop");
    assert!(message.payload.is_none());
}
