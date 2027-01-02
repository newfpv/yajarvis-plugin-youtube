//! Настройки кастинга, хранилище cast.json и разделяемое состояние для панели/DIAL.

use jarvis_home_common::{load, random, save};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::{
    path::Path,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicU16, AtomicUsize, Ordering},
    },
};

pub const DEFAULT_NAME: &str = "YaJarvis YouTube";
pub const DEFAULT_PORT: u16 = 8008;
pub const DEFAULT_GRACE_SEC: u64 = 20;
pub const MIN_PORT: u16 = 1024;
pub const MAX_PORT: u16 = 65535;
pub const MAX_GRACE_SEC: u64 = 3600;
pub const MAX_NAME_CHARS: usize = 63;
pub const MAX_ERROR_CHARS: usize = 160;
pub const MAX_SESSION_CHARS: usize = 160;
pub const MAX_PANEL_CHARS: usize = 500;
pub const CAST_FILE: &str = "cast.json";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CastConfig {
    pub enabled: bool,
    pub name: String,
    pub port: u16,
    pub grace_sec: u64,
}

impl Default for CastConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            name: DEFAULT_NAME.into(),
            port: DEFAULT_PORT,
            grace_sec: DEFAULT_GRACE_SEC,
        }
    }
}

pub(crate) fn valid_name(raw: &str) -> Option<String> {
    let name = raw.trim();
    let chars = name.chars().count();
    if chars == 0 || chars > MAX_NAME_CHARS || name.chars().any(char::is_control) {
        return None;
    }
    Some(name.to_string())
}

impl CastConfig {
    pub fn from_settings(settings: &Map<String, Value>) -> Self {
        let enabled = settings
            .get("cast_enabled")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let name = settings
            .get("cast_name")
            .and_then(Value::as_str)
            .and_then(valid_name)
            .unwrap_or_else(|| DEFAULT_NAME.into());
        let port = settings
            .get("cast_port")
            .and_then(Value::as_f64)
            .filter(|port| {
                port.is_finite()
                    && port.fract() == 0.0
                    && (f64::from(MIN_PORT)..=f64::from(MAX_PORT)).contains(port)
            })
            .map(|port| port as u16)
            .unwrap_or(DEFAULT_PORT);
        let grace_sec = settings
            .get("cast_grace_sec")
            .and_then(Value::as_f64)
            .filter(|grace| grace.is_finite())
            .map(|grace| grace.clamp(0.0, MAX_GRACE_SEC as f64) as u64)
            .unwrap_or(DEFAULT_GRACE_SEC);
        Self {
            enabled,
            name,
            port,
            grace_sec,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct CastStore {
    pub dial_uuid: String,
    pub device_id: String,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub screen_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub screen_id_secret: Option<String>,
}

impl Default for CastStore {
    fn default() -> Self {
        Self {
            dial_uuid: uuid_v4(),
            device_id: uuid_v4(),
            name: DEFAULT_NAME.into(),
            screen_id: None,
            screen_id_secret: None,
        }
    }
}

impl CastStore {
    /// Загружает cast.json (ошибки/битый JSON → значения по умолчанию).
    /// Имя устройства всегда берётся из текущей настройки.
    pub fn load(data_dir: &Path, name: &str) -> Self {
        let path = data_dir.join(CAST_FILE);
        let mut store = match load(&path) {
            Ok(value) => serde_json::from_value::<CastStore>(value).unwrap_or_default(),
            Err(_) => Self::default(),
        };
        if !valid_uuid(&store.dial_uuid) {
            store.dial_uuid = uuid_v4();
        }
        if !valid_uuid(&store.device_id) {
            store.device_id = uuid_v4();
        }
        store.screen_id = store
            .screen_id
            .filter(|value| !value.is_empty() && value.len() <= 4096);
        store.screen_id_secret = store
            .screen_id_secret
            .filter(|value| !value.is_empty() && value.len() <= 4096);
        store.name = name.to_string();
        store
    }

    pub fn save(&self, data_dir: &Path) -> Result<(), String> {
        let bytes = serde_json::to_vec_pretty(self).map_err(|error| error.to_string())?;
        save(&data_dir.join(CAST_FILE), &bytes)
    }
}

pub fn valid_uuid(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() != 36 {
        return false;
    }
    for (index, byte) in bytes.iter().enumerate() {
        let hyphen = matches!(index, 8 | 13 | 18 | 23);
        if hyphen {
            if *byte != b'-' {
                return false;
            }
        } else if !byte.is_ascii_hexdigit() {
            return false;
        }
    }
    true
}

pub fn uuid_v4() -> String {
    let mut bytes = random::<16>().unwrap_or_else(|_| fallback_random());
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let hex = hex::encode(bytes);
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

fn fallback_random() -> [u8; 16] {
    use std::sync::atomic::{AtomicU64, Ordering};
    static STATE: AtomicU64 = AtomicU64::new(0x9e37_79b9_7f4a_7c15);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64;
    let mut seed = nanos ^ STATE.fetch_add(0x9e37_79b9_7f4a_7c15, Ordering::Relaxed);
    let mut out = [0u8; 16];
    for chunk in out.chunks_mut(8) {
        seed = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = seed;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94_d0_49bb_1331_11eb);
        z ^= z >> 31;
        chunk.copy_from_slice(&z.to_le_bytes());
    }
    out
}

pub fn sanitize_text(raw: &str, limit: usize) -> String {
    let mut out = String::new();
    let mut space = false;
    for ch in raw.chars() {
        if ch.is_control() || ch.is_whitespace() {
            if !out.is_empty() && !space {
                out.push(' ');
                space = true;
            }
        } else {
            out.push(ch);
            space = false;
        }
    }
    out.trim().chars().take(limit).collect()
}

struct Listen {
    epoch: u64,
    ssdp: bool,
    dial: bool,
}

/// Краткое состояние кастинга для status_json/панели. Без секретов.
pub struct CastState {
    enabled: AtomicBool,
    port: AtomicU16,
    name: Mutex<String>,
    senders: AtomicUsize,
    session: Mutex<String>,
    error: Mutex<String>,
    listen: Mutex<Listen>,
}

impl CastState {
    pub fn new(config: &CastConfig) -> Self {
        Self {
            enabled: AtomicBool::new(config.enabled),
            port: AtomicU16::new(config.port),
            name: Mutex::new(config.name.clone()),
            senders: AtomicUsize::new(0),
            session: Mutex::new(String::new()),
            error: Mutex::new(String::new()),
            listen: Mutex::new(Listen {
                epoch: 0,
                ssdp: false,
                dial: false,
            }),
        }
    }

    pub fn status_json(&self) -> Value {
        let (ssdp, dial) = {
            let listen = self.listen.lock().unwrap();
            (listen.ssdp, listen.dial)
        };
        json!({
            "enabled": self.enabled(),
            "name": self.name(),
            "port": self.port(),
            "ssdp": ssdp,
            "dial": dial,
            "senders": self.senders(),
            "session": self.session(),
            "error": self.error(),
        })
    }

    pub fn panel_message(&self) -> String {
        let enabled = self.enabled();
        let name = self.name();
        let port = self.port();
        let (ssdp, dial) = {
            let listen = self.listen.lock().unwrap();
            (listen.ssdp, listen.dial)
        };
        let senders = self.senders();
        let session = self.session();
        let error = self.error();
        let mut message = if enabled {
            format!(
                "Кастинг YouTube включён: {name}, порт {port}. DIAL: {}, SSDP: {}. Отправителей: {senders}.",
                if dial { "слушает" } else { "не запущен" },
                if ssdp { "слушает" } else { "не запущен" },
            )
        } else {
            "Кастинг YouTube выключен. Включите «Включить приёмник кастинга YouTube Music» в настройках плагина.".to_string()
        };
        if enabled && !session.is_empty() {
            message.push_str(&format!(" Сессия: {session}."));
        }
        if enabled && !error.is_empty() {
            message.push_str(&format!(" Ошибка: {error}."));
        }
        message.chars().take(MAX_PANEL_CHARS).collect()
    }

    pub fn enabled(&self) -> bool {
        self.enabled.load(Ordering::Acquire)
    }

    pub fn set_enabled(&self, value: bool) {
        self.enabled.store(value, Ordering::Release);
    }

    pub fn port(&self) -> u16 {
        self.port.load(Ordering::Acquire)
    }

    pub fn set_port(&self, value: u16) {
        self.port.store(value, Ordering::Release);
    }

    pub fn name(&self) -> String {
        self.name.lock().unwrap().clone()
    }

    pub fn set_name(&self, value: &str) {
        *self.name.lock().unwrap() = value.to_string();
    }

    pub fn senders(&self) -> usize {
        self.senders.load(Ordering::Acquire)
    }

    pub fn set_senders(&self, value: usize) {
        self.senders.store(value, Ordering::Release);
    }

    pub fn session(&self) -> String {
        self.session.lock().unwrap().clone()
    }

    pub fn set_session(&self, value: &str) {
        *self.session.lock().unwrap() = sanitize_text(value, MAX_SESSION_CHARS);
    }

    pub fn error(&self) -> String {
        self.error.lock().unwrap().clone()
    }

    pub fn set_error(&self, value: &str) {
        *self.error.lock().unwrap() = sanitize_text(value, MAX_ERROR_CHARS);
    }

    pub fn set_ssdp(&self, value: bool) {
        self.listen.lock().unwrap().ssdp = value;
    }

    pub fn set_dial(&self, value: bool) {
        self.listen.lock().unwrap().dial = value;
    }

    /// Начать новое поколение слушателей: сбрасывает флаги и отсекает запоздалые
    /// обновления от задач предыдущего запуска.
    pub(crate) fn begin_epoch(&self) -> u64 {
        let mut listen = self.listen.lock().unwrap();
        listen.epoch = listen.epoch.wrapping_add(1);
        listen.ssdp = false;
        listen.dial = false;
        listen.epoch
    }

    pub(crate) fn set_ssdp_for(&self, epoch: u64, value: bool) -> bool {
        let mut listen = self.listen.lock().unwrap();
        if listen.epoch != epoch {
            return false;
        }
        listen.ssdp = value;
        true
    }

    pub(crate) fn set_dial_for(&self, epoch: u64, value: bool) -> bool {
        let mut listen = self.listen.lock().unwrap();
        if listen.epoch != epoch {
            return false;
        }
        listen.dial = value;
        true
    }

    /// Слушает ли DIAL в этом поколении (SSDP отвечает только при живом DIAL).
    pub(crate) fn dial_for(&self, epoch: u64) -> bool {
        let listen = self.listen.lock().unwrap();
        listen.epoch == epoch && listen.dial
    }

    /// Установить ошибку компонента (DIAL/SSDP): не затирает ошибку другого компонента.
    pub(crate) fn set_component_error_for(
        &self,
        epoch: u64,
        component: &str,
        value: &str,
    ) -> bool {
        let listen = self.listen.lock().unwrap();
        if listen.epoch != epoch {
            return false;
        }
        let mut error = self.error.lock().unwrap();
        let prefix = format!("{component}: ");
        if error.is_empty() || error.starts_with(&prefix) {
            *error = sanitize_text(value, MAX_ERROR_CHARS);
            true
        } else {
            false
        }
    }

    pub(crate) fn clear_error_prefix_for(&self, epoch: u64, prefix: &str) {
        let listen = self.listen.lock().unwrap();
        if listen.epoch != epoch {
            return;
        }
        let mut error = self.error.lock().unwrap();
        if error.starts_with(prefix) {
            error.clear();
        }
    }
}
