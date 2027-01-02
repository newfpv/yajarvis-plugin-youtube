//! Клиент YouTube Lounge (MDX): pairing, bind/init, long-poll и send.
//! Секреты (`screenIdSecret`, токены, pairing-код) не логируются и не попадают в ошибки.

use super::config::{sanitize_text, CastStore};
use serde_json::Value;
use std::{
    future::Future,
    path::PathBuf,
    pin::Pin,
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::watch;

pub const LOUNGE_BASE: &str = "https://www.youtube.com/api/lounge";
pub const LOUNGE_BASE_ENV: &str = "JARVIS_YOUTUBE_CAST_LOUNGE_BASE";
pub const LOUNGE_THEME: &str = "m";
pub const LOUNGE_APP: &str = "ytcr";
pub const DEFAULT_REFRESH_MS: i64 = 12 * 60 * 60 * 1000;
pub const MAX_REFRESH_MS: i64 = 24 * 60 * 60 * 1000;

// Таймаут обычных (не long-poll) запросов: generate_screen_id, token, pairing,
// bind init и send. Long-poll `/bc/bind` идёт без таймаута запроса — соединение
// держится открытым и отменяется через stop/cancel (см. `poll`).
pub(crate) const REQ_TIMEOUT: Duration = Duration::from_secs(20);
const SCREEN_LIMIT: usize = 4096;
const TOKEN_LIMIT: usize = 64 * 1024;
const PAIRING_LIMIT: usize = 64 * 1024;
const INIT_LIMIT: usize = 1024 * 1024;
const SEND_LIMIT: usize = 64 * 1024;
const POLL_LINE_LIMIT: usize = 1024 * 1024;
const DEVICE_INFO: &str = r#"{"brand":"Yandex","model":"Station","year":0,"os":"Linux","osVersion":"4.9","chipset":"","clientName":"TVHTML5","dialAdditionalDataSupportLevel":"unsupported","mdxDialServerType":"MDX_DIAL_SERVER_TYPE_UNKNOWN"}"#;

#[derive(Clone, Debug, PartialEq)]
pub struct CastMessage {
    pub aid: i64,
    pub name: String,
    pub payload: Option<Value>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CastOut {
    pub name: String,
    pub payload: Vec<(String, String)>,
}

impl CastOut {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            payload: Vec::new(),
        }
    }

    pub fn field(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.payload.push((key.into(), value.into()));
        self
    }

    /// Заменить значение поля (или добавить, если поля ещё нет).
    pub fn set(mut self, key: &str, value: impl Into<String>) -> Self {
        let value = value.into();
        if let Some((_, existing)) = self.payload.iter_mut().find(|(k, _)| k == key) {
            *existing = value;
        } else {
            self.payload.push((key.to_string(), value));
        }
        self
    }

    #[cfg(test)]
    pub fn get(&self, key: &str) -> Option<&str> {
        self.payload
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SendError {
    /// Сервер попросил переподключиться (HTTP 400/404/410).
    Reconnect(String),
    Failed(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScreenId {
    pub screen_id: String,
    pub screen_id_secret: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoungeToken {
    pub token: String,
    pub refresh_ms: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BindKind {
    Init,
    Send,
    Rpc,
}

#[derive(Clone, Debug)]
pub struct LoungeSessionState {
    pub device_id: String,
    pub name: String,
    pub screen_id_secret: Option<String>,
    pub lounge_token: String,
    pub sid: String,
    pub gsid: String,
    pub aid: i64,
    pub rid: i64,
    pub ofs: i64,
}

impl Default for LoungeSessionState {
    fn default() -> Self {
        Self {
            device_id: String::new(),
            name: String::new(),
            screen_id_secret: None,
            lounge_token: String::new(),
            sid: String::new(),
            gsid: String::new(),
            aid: -1,
            rid: 0,
            ofs: 0,
        }
    }
}

pub type OnMessage = Arc<
    dyn Fn(CastMessage) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync,
>;

/// Проверить, что тестовый override — loopback http(s) URL без учётных данных.
pub(crate) fn valid_loopback_base(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > 2048
        || trimmed
            .chars()
            .any(|ch| ch.is_whitespace() || ch.is_control())
    {
        return None;
    }
    let url = reqwest::Url::parse(trimmed).ok()?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return None;
    }
    let host = url.host_str()?;
    if !matches!(host, "127.0.0.1" | "localhost" | "::1" | "[::1]") {
        return None;
    }
    Some(trimmed.trim_end_matches('/').to_string())
}

pub(crate) fn resolve_lounge_base() -> String {
    if let Ok(raw) = std::env::var(LOUNGE_BASE_ENV) {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            if let Some(valid) = valid_loopback_base(trimmed) {
                return valid;
            }
            log::warn!("YouTube cast: {LOUNGE_BASE_ENV} ignored (loopback http(s) only)");
        }
    }
    LOUNGE_BASE.to_string()
}

#[derive(Clone)]
pub struct LoungeClient {
    http: reqwest::Client,
    base: String,
}

impl LoungeClient {
    pub fn new(http: reqwest::Client) -> Self {
        Self {
            http,
            base: resolve_lounge_base(),
        }
    }

    #[cfg(test)]
    pub fn with_base(http: reqwest::Client, base: impl Into<String>) -> Self {
        let base = base.into();
        Self {
            http,
            base: base.trim_end_matches('/').to_string(),
        }
    }

    async fn get_limited(&self, url: &str, limit: usize) -> Result<(Vec<u8>, u16), String> {
        let response = self
            .http
            .get(url)
            .timeout(REQ_TIMEOUT)
            .send()
            .await
            .map_err(|_| "network error".to_string())?;
        let status = response.status().as_u16();
        let bytes = read_limited(response, limit).await?;
        Ok((bytes, status))
    }

    async fn post_form(
        &self,
        url: &str,
        form: &[(String, String)],
        limit: usize,
    ) -> Result<(Vec<u8>, u16), String> {
        let body = encode_form(form);
        let response = self
            .http
            .post(url)
            .header(
                reqwest::header::CONTENT_TYPE,
                "application/x-www-form-urlencoded",
            )
            .timeout(REQ_TIMEOUT)
            .body(body)
            .send()
            .await
            .map_err(|_| "network error".to_string())?;
        let status = response.status().as_u16();
        let bytes = read_limited(response, limit).await?;
        Ok((bytes, status))
    }

    pub async fn generate_screen_id(&self) -> Result<ScreenId, String> {
        let url = format!(
            "{}/pairing/generate_screen_id?enable_screen_id_secret_generation=true",
            self.base
        );
        let (bytes, status) = self.get_limited(&url, SCREEN_LIMIT).await?;
        if status != 200 {
            return Err(format!("generate_screen_id: HTTP {status}"));
        }
        let value: Value = serde_json::from_slice(&bytes)
            .map_err(|_| "generate_screen_id: invalid response".to_string())?;
        let screen_id = value["screenId"].as_str().unwrap_or_default();
        let screen_id_secret = value["screenIdSecret"].as_str().unwrap_or_default();
        if screen_id.is_empty()
            || screen_id_secret.is_empty()
            || screen_id.len() > 200
            || screen_id_secret.len() > 1000
        {
            return Err("generate_screen_id: invalid response".into());
        }
        Ok(ScreenId {
            screen_id: screen_id.to_string(),
            screen_id_secret: screen_id_secret.to_string(),
        })
    }

    pub async fn lounge_token(&self, screen_id: &str) -> Result<LoungeToken, String> {
        let url = format!("{}/pairing/get_lounge_token_batch", self.base);
        let form = vec![("screen_ids".to_string(), screen_id.to_string())];
        let (bytes, status) = self.post_form(&url, &form, TOKEN_LIMIT).await?;
        if status != 200 {
            return Err(format!("get_lounge_token_batch: HTTP {status}"));
        }
        let value: Value = serde_json::from_slice(&bytes)
            .map_err(|_| "get_lounge_token_batch: invalid response".to_string())?;
        let first = value["screens"]
            .as_array()
            .and_then(|screens| screens.first())
            .ok_or_else(|| "get_lounge_token_batch: invalid response".to_string())?;
        let token = first["loungeToken"]
            .as_str()
            .filter(|token| !token.is_empty())
            .ok_or_else(|| "get_lounge_token_batch: invalid response".to_string())?;
        let refresh_ms = first["refreshIntervalInMillis"]
            .as_i64()
            .or_else(|| first["refreshIntervalInMillis"].as_f64().map(|v| v as i64))
            .unwrap_or(0);
        Ok(LoungeToken {
            token: token.to_string(),
            refresh_ms,
        })
    }

    pub async fn register_pairing_code(
        &self,
        screen_id: &str,
        screen_id_secret: &str,
        name: &str,
        device_id: &str,
        code: &str,
    ) -> Result<(), String> {
        if screen_id.is_empty() || screen_id_secret.is_empty() {
            return Err("lounge session not ready".into());
        }
        let url = format!("{}/pairing/register_pairing_code", self.base);
        let form = vec![
            ("access_type".into(), "permanent".into()),
            ("app".into(), LOUNGE_APP.into()),
            ("pairing_code".into(), code.to_string()),
            ("screen_id".into(), screen_id.to_string()),
            ("screen_name".into(), name.to_string()),
            ("device_id".into(), device_id.to_string()),
            ("screenIdSecret".into(), screen_id_secret.to_string()),
            (
                "enforce_screen_id_secret_validation".into(),
                "true".into(),
            ),
        ];
        let (_, status) = self.post_form(&url, &form, PAIRING_LIMIT).await?;
        if status != 200 {
            return Err(format!("register_pairing_code: HTTP {status}"));
        }
        Ok(())
    }

    /// Отправить пачку исходящих сообщений через `/bc/bind` (kind=send).
    pub async fn send(
        &self,
        state: &Arc<Mutex<LoungeSessionState>>,
        msgs: &[CastOut],
    ) -> Result<(), SendError> {
        if msgs.is_empty() {
            return Ok(());
        }
        let (query, ofs, count) = {
            let mut st = state.lock().unwrap();
            if st.sid.is_empty() {
                return Ok(());
            }
            let query = bind_query(&mut st, BindKind::Send);
            let ofs = st.ofs;
            st.ofs += msgs.len() as i64;
            (query, ofs, msgs.len())
        };
        let mut form: Vec<(String, String)> = vec![
            ("count".into(), count.to_string()),
            ("ofs".into(), ofs.to_string()),
        ];
        for (index, msg) in msgs.iter().enumerate() {
            let prefix = format!("req{index}_");
            // Формат из ytm-alice (cast.go): req{i}__sc (два подчёркивания).
            form.push((format!("{prefix}_sc"), msg.name.clone()));
            for (key, value) in &msg.payload {
                form.push((format!("{prefix}{key}"), value.clone()));
            }
        }
        let url = format!("{}/bc/bind?{}", self.base, query);
        let name = msgs[0].name.clone();
        match self.post_form(&url, &form, SEND_LIMIT).await {
            Ok((_, status)) if status == 200 => Ok(()),
            Ok((_, status)) => {
                log::debug!("YouTube cast: lounge send {name}: HTTP {status}");
                if matches!(status, 400 | 404 | 410) {
                    Err(SendError::Reconnect(format!("send {name}: HTTP {status}")))
                } else {
                    Err(SendError::Failed(format!("send {name}: HTTP {status}")))
                }
            }
            Err(_) => {
                log::debug!("YouTube cast: lounge send {name}: network error");
                Err(SendError::Failed(format!("send {name}: network error")))
            }
        }
    }

    /// Вся жизнь одной Lounge-сессии: screen id/token, bind init, long-poll до
    /// stop/cancel/ошибки. `cancel` выставляется при `SendError::Reconnect`.
    pub async fn run_lounge_session(
        &self,
        state: Arc<Mutex<LoungeSessionState>>,
        store: Arc<Mutex<CastStore>>,
        data_dir: PathBuf,
        on_message: OnMessage,
        on_ready: impl FnOnce(),
        mut stop: watch::Receiver<bool>,
        mut cancel: watch::Receiver<bool>,
    ) -> Result<(), String> {
        if super::is_stopped(&stop) {
            return Ok(());
        }
        let mut snapshot = {
            let store = store.lock().unwrap();
            (
                store.name.clone(),
                store.device_id.clone(),
                store.screen_id.clone().filter(|v| !v.is_empty()),
                store
                    .screen_id_secret
                    .clone()
                    .filter(|v| !v.is_empty()),
            )
        };
        if snapshot.2.is_none() || snapshot.3.is_none() {
            let screen = self.generate_screen_id().await?;
            {
                let mut store = store.lock().unwrap();
                store.screen_id = Some(screen.screen_id.clone());
                store.screen_id_secret = Some(screen.screen_id_secret.clone());
            }
            let saved = store.lock().unwrap().clone();
            if let Err(error) = saved.save(&data_dir) {
                log::warn!(
                    "YouTube cast: не сохранить cast.json: {}",
                    sanitize_text(&error, 120)
                );
            }
            snapshot = {
                let store = store.lock().unwrap();
                (
                    store.name.clone(),
                    store.device_id.clone(),
                    store.screen_id.clone().filter(|v| !v.is_empty()),
                    store
                        .screen_id_secret
                        .clone()
                        .filter(|v| !v.is_empty()),
                )
            };
        }
        let (name, device_id, screen_id, secret) = snapshot;
        let Some(screen_id) = screen_id else {
            return Err("lounge screen id unavailable".into());
        };
        let Some(secret) = secret else {
            return Err("lounge screen id unavailable".into());
        };
        let token = match self.lounge_token(&screen_id).await {
            Ok(token) => token,
            Err(error) => {
                // Устаревший screen id: в следующий раз начнём с нового.
                {
                    let mut store = store.lock().unwrap();
                    store.screen_id = None;
                    store.screen_id_secret = None;
                }
                let saved = store.lock().unwrap().clone();
                let _ = saved.save(&data_dir);
                return Err(error);
            }
        };
        let rid = 41000 + (unix_nanos() % 9000);
        {
            let mut st = state.lock().unwrap();
            *st = LoungeSessionState {
                device_id,
                name: name.clone(),
                screen_id_secret: Some(secret),
                lounge_token: token.token.clone(),
                sid: String::new(),
                gsid: String::new(),
                aid: -1,
                rid,
                ofs: 0,
            };
        }
        let query = {
            let mut st = state.lock().unwrap();
            bind_query(&mut st, BindKind::Init)
        };
        let url = format!("{}/bc/bind?{}", self.base, query);
        let form = vec![("count".to_string(), "0".to_string())];
        let (body, status) = self.post_form(&url, &form, INIT_LIMIT).await?;
        if status != 200 {
            return Err(format!("bind init: HTTP {status}"));
        }
        let text = String::from_utf8_lossy(&body);
        let msgs = parse_cast_messages(&text);
        let ready = {
            let mut st = state.lock().unwrap();
            note_messages(&mut st, &msgs);
            !st.sid.is_empty() && !st.gsid.is_empty()
        };
        if !ready {
            return Err("bind init: no SID/gsessionid".into());
        }
        log::info!("YouTube cast: lounge session ready as {:?}", name);
        on_ready();
        for msg in msgs {
            if msg.name != "c" && msg.name != "S" {
                on_message(msg).await;
            }
        }
        let refresh_ms = if token.refresh_ms <= 0 || token.refresh_ms > MAX_REFRESH_MS {
            DEFAULT_REFRESH_MS
        } else {
            token.refresh_ms
        };
        let deadline = Instant::now()
            .checked_add(Duration::from_millis(refresh_ms as u64))
            .unwrap_or_else(Instant::now);
        loop {
            if super::is_stopped(&stop) {
                return Ok(());
            }
            if *cancel.borrow() {
                return Err("lounge reconnect".into());
            }
            if Instant::now() >= deadline {
                return Err("lounge token refresh".into());
            }
            let poll_started = Instant::now();
            self.poll(&state, &on_message, &mut stop, &mut cancel)
                .await?;
            // Пустой 200/мгновенный EOF/короткий ответ не должны крутить цикл в tight loop.
            if poll_started.elapsed() < Duration::from_millis(500) {
                tokio::select! {
                    _ = super::wait_stop(&mut stop) => return Ok(()),
                    _ = super::wait_stop(&mut cancel) => return Err("lounge reconnect".into()),
                    _ = tokio::time::sleep(Duration::from_millis(500)) => {}
                }
            }
        }
    }

    async fn poll(
        &self,
        state: &Arc<Mutex<LoungeSessionState>>,
        on_message: &OnMessage,
        stop: &mut watch::Receiver<bool>,
        cancel: &mut watch::Receiver<bool>,
    ) -> Result<(), String> {
        let query = {
            let mut st = state.lock().unwrap();
            bind_query(&mut st, BindKind::Rpc)
        };
        let url = format!("{}/bc/bind?{}", self.base, query);
        // Без per-request и client-level total timeout: long-poll живёт, пока
        // сервер держит поток; отмена — через select! на stop/cancel, включая
        // ожидание заголовков ответа (drop future закрывает запрос).
        let mut response = tokio::select! {
            _ = super::wait_stop(stop) => return Ok(()),
            _ = super::wait_stop(cancel) => return Err("lounge reconnect".into()),
            result = self.http.get(url).send() => {
                result.map_err(|_| "bind rpc: network error".to_string())?
            }
        };
        let status = response.status().as_u16();
        if status != 200 {
            return Err(format!("bind rpc: HTTP {status}"));
        }
        let mut pending: Vec<u8> = Vec::new();
        loop {
            if super::is_stopped(stop) {
                return Ok(());
            }
            if *cancel.borrow() {
                return Err("lounge reconnect".into());
            }
            let chunk = tokio::select! {
                _ = super::wait_stop(stop) => return Ok(()),
                _ = super::wait_stop(cancel) => return Err("lounge reconnect".into()),
                result = response.chunk() => result,
            };
            match chunk {
                Ok(Some(bytes)) => {
                    pending.extend_from_slice(&bytes);
                    while let Some(pos) = pending.iter().position(|&b| b == b'\n') {
                        let line: Vec<u8> = pending.drain(..=pos).collect();
                        if line.len() > POLL_LINE_LIMIT {
                            return Err("bind rpc: line too large".into());
                        }
                        let line = String::from_utf8_lossy(&line).into_owned();
                        dispatch_line(&line, state, on_message).await;
                    }
                    if pending.len() > POLL_LINE_LIMIT {
                        return Err("bind rpc: line too large".into());
                    }
                }
                Ok(None) => {
                    if !pending.is_empty() {
                        if pending.len() > POLL_LINE_LIMIT {
                            return Err("bind rpc: line too large".into());
                        }
                        let line = String::from_utf8_lossy(&pending).into_owned();
                        dispatch_line(&line, state, on_message).await;
                    }
                    return Ok(());
                }
                Err(_) => return Err("bind rpc: stream error".into()),
            }
        }
    }
}

async fn dispatch_line(line: &str, state: &Arc<Mutex<LoungeSessionState>>, on_message: &OnMessage) {
    let msgs = parse_cast_messages(line);
    if msgs.is_empty() {
        return;
    }
    {
        let mut st = state.lock().unwrap();
        note_messages(&mut st, &msgs);
    }
    for msg in msgs {
        on_message(msg).await;
    }
}

fn unix_nanos() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .rem_euclid(9000) as i64
}

async fn read_limited(mut response: reqwest::Response, limit: usize) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| "read error".to_string())?
    {
        if out.len() + chunk.len() > limit {
            return Err("response too large".into());
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

fn percent_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char)
            }
            b' ' => out.push('+'),
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

fn encode_form(pairs: &[(String, String)]) -> String {
    let mut out = String::new();
    for (index, (key, value)) in pairs.iter().enumerate() {
        if index > 0 {
            out.push('&');
        }
        out.push_str(&percent_encode(key));
        out.push('=');
        out.push_str(&percent_encode(value));
    }
    out
}

fn encode_sorted_query(pairs: &[(String, String)]) -> String {
    let mut sorted: Vec<&(String, String)> = pairs.iter().collect();
    sorted.sort_by(|a, b| a.0.cmp(&b.0));
    let owned: Vec<(String, String)> = sorted.into_iter().cloned().collect();
    encode_form(&owned)
}

fn nonce_hex() -> String {
    match jarvis_home_common::random::<6>() {
        Ok(bytes) => hex::encode(bytes),
        Err(_) => format!("{:012x}", jarvis_home_common::now() as u64 & 0xffff_ffff_ffff),
    }
}

/// Построить query для `/bc/bind`. Для init/send увеличивает `rid` как в ytm-alice (cast.go).
pub fn bind_query(state: &mut LoungeSessionState, kind: BindKind) -> String {
    let mut pairs: Vec<(String, String)> = Vec::with_capacity(24);
    let mut push = |key: &str, value: String| pairs.push((key.to_string(), value));
    push("device", "LOUNGE_SCREEN".into());
    push("id", state.device_id.clone());
    push("obfuscatedGaiaId", String::new());
    push("name", state.name.clone());
    push("app", LOUNGE_APP.into());
    push("theme", LOUNGE_THEME.into());
    push("capabilities", "dsp,mic,dpa,ntb".into());
    push("cst", LOUNGE_THEME.into());
    push("mdxVersion", "2".into());
    push("loungeIdToken", state.lounge_token.clone());
    push("VER", "8".into());
    push("v", "2".into());
    push("zx", nonce_hex());
    push("t", "1".into());
    if let Some(secret) = state
        .screen_id_secret
        .as_deref()
        .filter(|secret| !secret.is_empty())
    {
        push("screenIdSecret", secret.to_string());
        push("enforce_screen_id_secret_validation", "true".into());
    }
    match kind {
        BindKind::Init => {
            push("deviceInfo", DEVICE_INFO.into());
            push("RID", state.rid.to_string());
            push("CVER", "1".into());
            state.rid += 1;
        }
        BindKind::Send => {
            push("deviceInfo", DEVICE_INFO.into());
            push("SID", state.sid.clone());
            push("RID", state.rid.to_string());
            push("AID", state.aid.to_string());
            push("gsessionid", state.gsid.clone());
            state.rid += 1;
        }
        BindKind::Rpc => {
            push("RID", "rpc".into());
            push("SID", state.sid.clone());
            push("CI", "0".into());
            push("AID", state.aid.to_string());
            push("gsessionid", state.gsid.clone());
            push("TYPE", "xmlhttp".into());
        }
    }
    encode_sorted_query(&pairs)
}

type CastPayload = Option<Value>;

/// Разбор потока сообщений Lounge: `[AID,["name",payload...]]`.
/// Устойчив к переводам строк, экранированию и `]` внутри JSON-строк.
pub fn parse_cast_messages(data: &str) -> Vec<CastMessage> {
    let normalized: String;
    let text: &str = if data.contains(['\r', '\n']) {
        normalized = data
            .chars()
            .filter(|ch| *ch != '\r' && *ch != '\n')
            .collect();
        &normalized
    } else {
        data
    };
    let bytes = text.as_bytes();
    let mut out = Vec::new();
    let mut index = 0usize;
    while index < bytes.len() {
        if bytes[index] != b'[' {
            index += 1;
            continue;
        }
        match parse_message_at(text, index) {
            Ok((message, next)) => {
                out.push(message);
                index = next;
            }
            Err(next) => index = next.max(index + 1),
        }
    }
    out
}

/// Разбор сообщения, начиная с `[`. При ошибке возвращает позицию, с которой
/// продолжать поиск: начала следующего кандидата или конец неудачного payload,
/// чтобы не сканировать один и тот же хвост многократно (без O(n²)).
fn parse_message_at(text: &str, start: usize) -> Result<(CastMessage, usize), usize> {
    let bytes = text.as_bytes();
    let bad = start + 1;
    let mut i = start + 1;
    let digits_start = i;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        i += 1;
    }
    if i == digits_start || i - digits_start > 18 {
        return Err(bad);
    }
    let aid: i64 = text[digits_start..i].parse().map_err(|_| bad)?;
    if bytes.get(i) != Some(&b',') || bytes.get(i + 1) != Some(&b'[') {
        return Err(bad);
    }
    i += 2;
    if bytes.get(i) != Some(&b'"') {
        return Err(bad);
    }
    let name_start = i;
    i += 1;
    let mut escaped = false;
    let mut closed = false;
    while i < bytes.len() {
        let byte = bytes[i];
        if escaped {
            escaped = false;
            i += 1;
            continue;
        }
        match byte {
            b'\\' => {
                escaped = true;
                i += 1;
            }
            b'"' => {
                i += 1;
                closed = true;
                break;
            }
            _ => i += 1,
        }
    }
    if !closed {
        return Err(text.len());
    }
    let name: String = serde_json::from_str(&text[name_start..i]).map_err(|_| bad)?;
    if name.is_empty() {
        return Err(bad);
    }
    let payload: CastPayload;
    if bytes.get(i) == Some(&b']') {
        payload = None;
        i += 1;
    } else if bytes.get(i) == Some(&b',') {
        let payload_start = i + 1;
        let mut j = payload_start;
        let mut depth = 0usize;
        let mut in_string = false;
        let mut escape = false;
        let mut end = None;
        while j < bytes.len() {
            let byte = bytes[j];
            if in_string {
                if escape {
                    escape = false;
                } else if byte == b'\\' {
                    escape = true;
                } else if byte == b'"' {
                    in_string = false;
                }
                j += 1;
                continue;
            }
            match byte {
                b'"' => in_string = true,
                b'[' | b'{' => depth += 1,
                b']' => {
                    if depth == 0 {
                        end = Some(j);
                        break;
                    }
                    depth -= 1;
                }
                b'}' => {
                    if depth == 0 {
                        return Err((j + 1).min(text.len()));
                    }
                    depth -= 1;
                }
                _ => {}
            }
            j += 1;
        }
        let end = end.ok_or(text.len())?;
        let raw = &text[payload_start..end];
        payload = parse_payload(raw);
        i = end + 1;
    } else {
        return Err(bad);
    }
    if bytes.get(i) != Some(&b']') {
        return Err(i.max(bad));
    }
    i += 1;
    Ok((CastMessage { aid, name, payload }, i))
}

fn parse_payload(raw: &str) -> Option<Value> {
    if raw.is_empty() {
        return None;
    }
    let wrapped = format!("[{raw}]");
    match serde_json::from_str::<Vec<Value>>(&wrapped) {
        Ok(mut values) if values.len() == 1 => {
            let value = values.remove(0);
            (!value.is_null()).then_some(value)
        }
        Ok(values) if !values.is_empty() => Some(Value::Array(values)),
        _ => None,
    }
}

pub fn note_messages(state: &mut LoungeSessionState, msgs: &[CastMessage]) {
    for msg in msgs {
        if msg.aid > state.aid {
            state.aid = msg.aid;
        }
        match msg.name.as_str() {
            "c" => {
                if let Some(Value::Array(values)) = &msg.payload
                    && let Some(Value::String(sid)) = values.first()
                {
                    state.sid = sid.clone();
                }
            }
            "S" => {
                if let Some(Value::String(gsid)) = &msg.payload {
                    state.gsid = gsid.clone();
                }
            }
            _ => {}
        }
    }
}

fn number_text(number: &serde_json::Number) -> String {
    if let Some(value) = number.as_i64() {
        return value.to_string();
    }
    if let Some(value) = number.as_u64() {
        return value.to_string();
    }
    if let Some(value) = number.as_f64() {
        if value.fract() == 0.0 && value.abs() < 1e15 {
            return (value as i64).to_string();
        }
        return value.to_string();
    }
    number.to_string()
}

/// Аналог pstr из ytm-alice (cast.go): строка/число/bool из объекта payload.
pub(crate) fn payload_str(payload: Option<&Value>, key: &str) -> String {
    match payload.and_then(|value| value.get(key)) {
        Some(Value::String(text)) => text.clone(),
        Some(Value::Number(number)) => number_text(number),
        Some(Value::Bool(value)) => value.to_string(),
        _ => String::new(),
    }
}

pub(crate) fn payload_f64(payload: Option<&Value>, key: &str) -> Option<f64> {
    match payload.and_then(|value| value.get(key)) {
        Some(Value::Number(number)) => number.as_f64(),
        Some(Value::String(text)) => text.trim().parse::<f64>().ok(),
        _ => None,
    }
}

pub(crate) fn payload_i64(payload: Option<&Value>, key: &str) -> Option<i64> {
    match payload.and_then(|value| value.get(key)) {
        Some(Value::Number(number)) => number
            .as_i64()
            .or_else(|| number.as_f64().map(|value| value as i64)),
        Some(Value::String(text)) => text.trim().parse::<i64>().ok(),
        _ => None,
    }
}
