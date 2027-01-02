//! Интеграция cast-приёмника с системными вызовами ядра: каноническая
//! громкость (`system.volume.*`), реестр внешнего источника (`system.source.*`)
//! и события `volume.changed`/`source.changed`/`net.changed`. При отсутствии
//! прав или поддержки API деградирует молча: cast-сессия продолжает работать,
//! а вызовы хоста не долбят ядро.

use super::config::{sanitize_text, CastState};
use super::session::{CastPhase, CastSession};
use super::wait_stop;
use jarvis_home_common::Callback;
use serde_json::{Value, json};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, watch};

pub const CAST_SOURCE_ID: &str = "youtube-cast";
/// Ядро принимает только `dlna`/`airplay`/`ytm`; cast YTM — это `ytm`.
pub const CAST_SOURCE_KIND: &str = "ytm";
pub const CAST_VOLUME_ORIGIN: &str = "youtube";
pub const CAST_SOURCE_CAPABILITIES: &[&str] = &[
    "pause", "resume", "play", "seek", "next", "prev", "stop", "volume", "mute",
];

const SOURCE_API_RETRY: Duration = Duration::from_secs(30);
const OWN_SET_WINDOW: Duration = Duration::from_secs(2);
const CLAIM_BACKOFF_START_MS: u64 = 500;
const CLAIM_BACKOFF_MAX_MS: u64 = 5000;
const MAX_SHORT_CHARS: usize = 160;

fn short_text(text: &str) -> String {
    text.chars().take(MAX_SHORT_CHARS).collect()
}

/// Точная ошибка моста при отсутствии права: `Метод «…» недоступен плагину`.
pub(crate) fn permission_denied(error: &str) -> bool {
    error.contains("Метод «") && error.contains("недоступен плагину")
}

/// Права на семейство системных вызовов: при отказе доступа отключаемся на
/// 30 секунд, чтобы не спамить ядро (cast при этом продолжает работать).
struct Gate {
    available: AtomicBool,
    retry_at: Mutex<Option<Instant>>,
}

impl Gate {
    fn new(available: bool) -> Self {
        Self {
            available: AtomicBool::new(available),
            retry_at: Mutex::new(None),
        }
    }

    fn ready(&self) -> bool {
        if self.available.load(Ordering::Acquire) {
            return true;
        }
        let mut retry_at = self.retry_at.lock().unwrap();
        if retry_at.is_some_and(|at| Instant::now() >= at) {
            *retry_at = None;
            drop(retry_at);
            self.available.store(true, Ordering::Release);
            return true;
        }
        false
    }

    /// Помечает API недоступным; возвращает true только на переходе available → false.
    fn deny(&self, retry: Duration) -> bool {
        let was_available = self.available.swap(false, Ordering::AcqRel);
        *self.retry_at.lock().unwrap() = Some(Instant::now() + retry);
        was_available
    }

    #[cfg(test)]
    fn expire(&self) {
        *self.retry_at.lock().unwrap() = None;
        self.available.store(true, Ordering::Release);
    }
}

/// Кэш канонической громкости (семантика как в `jarvis-cast-kit::volume::VolumeCache`):
/// хранит последний не-ducked процент, mute/ducked и момент собственной установки
/// (эхо-подавление `volume.changed`).
#[derive(Debug, Clone)]
struct VolumeState {
    last_non_ducked: u8,
    muted: bool,
    ducked: bool,
    initialized: bool,
    own_set_at: Option<Instant>,
}

impl VolumeState {
    fn new() -> Self {
        Self {
            last_non_ducked: 0,
            muted: false,
            ducked: false,
            initialized: false,
            own_set_at: None,
        }
    }

    fn apply_state(&mut self, percent: u8, muted: bool, ducked: bool) {
        self.muted = muted;
        self.ducked = ducked;
        if !ducked {
            self.last_non_ducked = percent.min(100);
        }
        self.initialized = true;
    }

    fn apply_event(&mut self, event: &Value) {
        let origin = event.get("origin").and_then(Value::as_str);
        if let Some(ducked) = event.get("ducked").and_then(Value::as_bool) {
            self.ducked = ducked;
        } else if origin == Some(CAST_VOLUME_ORIGIN) {
            self.ducked = false;
        }
        if let Some(percent) = event.get("percent").and_then(Value::as_i64)
            && !self.ducked
        {
            self.last_non_ducked = percent.clamp(0, 100) as u8;
            self.initialized = true;
        }
        if let Some(muted) = event.get("muted").and_then(Value::as_bool) {
            self.muted = muted;
        }
    }

    fn effective_percent(&self) -> u8 {
        self.last_non_ducked
    }

    fn muted(&self) -> bool {
        self.muted
    }
}

struct SourceState {
    registered: bool,
    claimed: bool,
    claim_denied: bool,
    claim_retry_at: Option<Instant>,
    claim_backoff_ms: u64,
    last_sig: Option<Value>,
}

impl SourceState {
    fn new() -> Self {
        Self {
            registered: false,
            claimed: false,
            claim_denied: false,
            claim_retry_at: None,
            claim_backoff_ms: CLAIM_BACKOFF_START_MS,
            last_sig: None,
        }
    }
}

fn reset_claim_state(state: &mut SourceState) {
    state.claimed = false;
    state.claim_denied = false;
    state.claim_retry_at = None;
    state.claim_backoff_ms = CLAIM_BACKOFF_START_MS;
}

fn record_claim_failure(state: &mut SourceState, denied: bool) -> u64 {
    let backoff = state
        .claim_backoff_ms
        .clamp(CLAIM_BACKOFF_START_MS, CLAIM_BACKOFF_MAX_MS);
    state.claim_backoff_ms = (backoff.saturating_mul(2)).min(CLAIM_BACKOFF_MAX_MS);
    state.claim_retry_at = Some(Instant::now() + Duration::from_millis(backoff));
    if denied {
        state.claim_denied = true;
    }
    state.claimed = false;
    backoff
}

/// Полезная нагрузка `system.source.register/update` по текущему состоянию cast-сессии.
fn desired_source(session: &CastSession, name: &str) -> Option<Value> {
    let state = session.player_state();
    if state.phase == CastPhase::Idle {
        return None;
    }
    let active = session.cast_driven()
        || session.senders() > 0
        || !session.list_id().is_empty()
        || session.preempted();
    if !active {
        return None;
    }
    let (state_name, playing, paused) = match state.phase {
        CastPhase::Playing => ("playing", true, false),
        CastPhase::Paused => ("paused", false, true),
        CastPhase::Loading | CastPhase::Buffering => ("buffering", false, false),
        CastPhase::Idle => return None,
    };
    let position = if state.pos.is_finite() && state.pos > 0.0 {
        state.pos.round()
    } else {
        0.0
    };
    let duration = if state.dur.is_finite() && state.dur > 0.0 {
        state.dur.round()
    } else {
        0.0
    };
    let title = sanitize_text(&state.title, 512);
    let artist = sanitize_text(&state.author, 256);
    let name = sanitize_text(name, 120);
    let name = if name.is_empty() {
        "YaJarvis YouTube".to_string()
    } else {
        name
    };
    Some(json!({
        "id": CAST_SOURCE_ID,
        "kind": CAST_SOURCE_KIND,
        "name": name,
        "title": title,
        "artist": artist,
        "album": "",
        "state": state_name,
        "playing": playing,
        "paused": paused,
        "position": position,
        "duration": duration,
        "capabilities": CAST_SOURCE_CAPABILITIES,
    }))
}

pub(crate) struct SystemClient {
    services: Option<Callback>,
    source_gate: Gate,
    volume_gate: Gate,
    source_op: tokio::sync::Mutex<()>,
    source_epoch: AtomicU64,
    source: Mutex<SourceState>,
    volume: Mutex<VolumeState>,
    wake: Notify,
}

impl SystemClient {
    pub(crate) fn new(services: Option<Callback>) -> Arc<Self> {
        let present = services.is_some();
        Arc::new(Self {
            services,
            source_gate: Gate::new(present),
            volume_gate: Gate::new(present),
            source_op: tokio::sync::Mutex::new(()),
            source_epoch: AtomicU64::new(0),
            source: Mutex::new(SourceState::new()),
            volume: Mutex::new(VolumeState::new()),
            wake: Notify::new(),
        })
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, String> {
        let Some(services) = self.services.as_ref() else {
            return Err("host unavailable".into());
        };
        services(method.to_string(), params).await
    }

    pub(crate) async fn net_status(&self) -> Result<Value, String> {
        self.call("net.status", Value::Null).await
    }

    pub(crate) fn wake_sync(&self) {
        self.wake.notify_one();
    }

    pub(crate) fn source_registered(&self) -> bool {
        self.source.lock().unwrap().registered
    }

    fn source_error(&self, method: &str, error: &str) {
        let short = short_text(error);
        if permission_denied(error) {
            if self.source_gate.deny(SOURCE_API_RETRY) {
                log::info!(
                    "YouTube cast: {method}: {short}; system.source недоступен, повтор через {} с",
                    SOURCE_API_RETRY.as_secs()
                );
            } else {
                log::debug!("YouTube cast: {method}: {short}");
            }
        } else if !error.contains("не зарегистрирован") {
            log::debug!("YouTube cast: {method}: {short}");
        }
    }

    fn volume_error(&self, method: &str, error: &str) {
        let short = short_text(error);
        if permission_denied(error) {
            if self.volume_gate.deny(SOURCE_API_RETRY) {
                log::info!(
                    "YouTube cast: {method}: {short}; system.volume недоступен, повтор через {} с",
                    SOURCE_API_RETRY.as_secs()
                );
            } else {
                log::debug!("YouTube cast: {method}: {short}");
            }
        } else {
            log::debug!("YouTube cast: {method}: {short}");
        }
    }

    /// `system.volume.get` → (последний не-ducked процент, muted).
    pub(crate) async fn volume_get(&self) -> Result<(u8, bool), String> {
        if !self.volume_gate.ready() {
            return Err("volume unavailable".into());
        }
        match self.call("system.volume.get", Value::Null).await {
            Ok(reply) => {
                let percent = reply
                    .get("percent")
                    .and_then(Value::as_i64)
                    .filter(|percent| (0..=100).contains(percent))
                    .ok_or_else(|| "invalid volume response: percent".to_string())?;
                let muted = reply
                    .get("muted")
                    .and_then(Value::as_bool)
                    .ok_or_else(|| "invalid volume response: muted".to_string())?;
                let ducked = reply
                    .get("ducked")
                    .and_then(Value::as_bool)
                    .ok_or_else(|| "invalid volume response: ducked".to_string())?;
                let mut volume = self.volume.lock().unwrap();
                volume.apply_state(percent as u8, muted, ducked);
                Ok((volume.effective_percent(), muted))
            }
            Err(error) => {
                self.volume_error("system.volume.get", &error);
                Err(short_text(&error))
            }
        }
    }

    /// `system.volume.set` с `origin: "youtube"`; процент обрезается 0..=100.
    /// Возвращает фактически применённые ядром `(percent, muted)`.
    pub(crate) async fn volume_set(&self, percent: u8) -> Result<(u8, bool), String> {
        let percent = percent.min(100);
        if !self.volume_gate.ready() {
            return Err("volume unavailable".into());
        }
        match self
            .call(
                "system.volume.set",
                json!({"percent": percent, "origin": CAST_VOLUME_ORIGIN}),
            )
            .await
        {
            Ok(reply) => {
                let applied = match reply.get("percent") {
                    None | Some(Value::Null) => percent,
                    Some(value) => value
                        .as_i64()
                        .filter(|percent| (0..=100).contains(percent))
                        .map(|percent| percent as u8)
                        .ok_or_else(|| "invalid volume response: percent".to_string())?,
                };
                let known_muted = {
                    let volume = self.volume.lock().unwrap();
                    volume.initialized.then(|| volume.muted())
                };
                let muted = match known_muted {
                    Some(muted) => muted,
                    None => {
                        // Mute state is unknown until the first snapshot: query it
                        // instead of echoing a fabricated `muted=false`.
                        match self.volume_get().await {
                            Ok((_, muted)) => muted,
                            Err(error) => {
                                // Keep the applied percent, but do not mark mute state known.
                                let mut volume = self.volume.lock().unwrap();
                                volume.last_non_ducked = applied.min(100);
                                volume.own_set_at = Some(Instant::now());
                                return Err(format!(
                                    "volume state unavailable: {}",
                                    short_text(&error)
                                ));
                            }
                        }
                    }
                };
                let mut volume = self.volume.lock().unwrap();
                volume.apply_state(applied, muted, false);
                volume.own_set_at = Some(Instant::now());
                Ok((applied, muted))
            }
            Err(error) => {
                self.volume_error("system.volume.set", &error);
                Err(short_text(&error))
            }
        }
    }

    /// `volume.changed`: обновить кэш; внешнее изменение (не эхо) донести до
    /// подключённых отправителей cast.
    /// Состояние кэша громкости для панели (None до первой успешной синхронизации).
    pub(crate) fn volume_status(&self) -> Option<(u8, bool)> {
        let volume = self.volume.lock().unwrap();
        volume
            .initialized
            .then(|| (volume.effective_percent(), volume.muted()))
    }

    pub(crate) fn handle_volume_changed(&self, event: &Value, session: &CastSession) {
        let now = Instant::now();
        let origin = event.get("origin").and_then(Value::as_str);
        let (effective, muted, echo) = {
            let mut volume = self.volume.lock().unwrap();
            volume.apply_event(event);
            let echo = origin == Some(CAST_VOLUME_ORIGIN)
                || volume
                    .own_set_at
                    .is_some_and(|at| now.saturating_duration_since(at) <= OWN_SET_WINDOW);
            (volume.effective_percent(), volume.muted(), echo)
        };
        if !echo && session.senders() > 0 {
            session.notify_volume(effective, muted);
        }
    }

    async fn release_locked(&self) {
        let was_registered = {
            let mut state = self.source.lock().unwrap();
            let was = state.registered;
            state.registered = false;
            reset_claim_state(&mut state);
            state.last_sig = None;
            was
        };
        if !was_registered || !self.source_gate.ready() {
            return;
        }
        if let Err(error) = self
            .call("system.source.release", json!({"id": CAST_SOURCE_ID}))
            .await
        {
            // Best-effort: на остановке/выключении не шумим и не блокируемся.
            if !permission_denied(&error) && !error.contains("не зарегистрирован") {
                log::debug!("YouTube cast: system.source.release: {}", short_text(&error));
            }
        }
    }

    /// Начать новое поколение источника (вызывается при старте сессии):
    /// отложенный release из старого поколения не должен снять новый источник.
    pub(crate) fn begin_source_epoch(&self) -> u64 {
        self.source_epoch
            .fetch_add(1, Ordering::AcqRel)
            .wrapping_add(1)
    }

    pub(crate) fn source_epoch(&self) -> u64 {
        self.source_epoch.load(Ordering::Acquire)
    }

    pub(crate) async fn release_source(&self) {
        let epoch = self.source_epoch();
        self.release_source_for_epoch(epoch).await;
    }

    /// Release только если поколение источника не сменилось новым старт-ом.
    pub(crate) async fn release_source_for_epoch(&self, epoch: u64) {
        if self.services.is_none() {
            return;
        }
        if self.source_epoch() != epoch {
            return;
        }
        let _op = self.source_op.lock().await;
        if self.source_epoch() != epoch || !self.source_registered() {
            return;
        }
        self.release_locked().await;
    }

    /// Сверка состояния cast-сессии с реестром источников ядра:
    /// register → update (по сигнатуре) → claim при playing → release при остановке.
    pub(crate) async fn sync_source(&self, session: &CastSession, name: &str) {
        if self.services.is_none() {
            return;
        }
        let _op = self.source_op.lock().await;
        if !self.source_gate.ready() {
            return;
        }
        let Some(payload) = desired_source(session, name) else {
            self.release_locked().await;
            return;
        };
        let track_id = session.player_state().track_id;
        let signature = json!({"track_id": track_id, "source": payload});
        let registered = self.source.lock().unwrap().registered;
        if !registered {
            if let Err(error) = self
                .call("system.source.register", payload.clone())
                .await
            {
                self.source_error("system.source.register", &error);
                return;
            }
            let mut state = self.source.lock().unwrap();
            state.registered = true;
            reset_claim_state(&mut state);
            state.last_sig = Some(signature);
        } else if self.source.lock().unwrap().last_sig.as_ref() != Some(&signature) {
            match self
                .call("system.source.update", payload.clone())
                .await
            {
                Ok(_) => {
                    self.source.lock().unwrap().last_sig = Some(signature);
                }
                Err(error) if error.contains("не зарегистрирован") => {
                    {
                        let mut state = self.source.lock().unwrap();
                        state.registered = false;
                        reset_claim_state(&mut state);
                        state.last_sig = None;
                    }
                    match self
                        .call("system.source.register", payload.clone())
                        .await
                    {
                        Ok(_) => {
                            let mut state = self.source.lock().unwrap();
                            state.registered = true;
                            reset_claim_state(&mut state);
                            state.last_sig = Some(signature);
                        }
                        Err(error) => {
                            self.source_error("system.source.register", &error);
                            return;
                        }
                    }
                }
                Err(error) => {
                    self.source_error("system.source.update", &error);
                    return;
                }
            }
        }

        let should_claim = {
            let state = self.source.lock().unwrap();
            state.registered
                && !state.claimed
                && payload["playing"] == Value::Bool(true)
                && state
                    .claim_retry_at
                    .is_none_or(|at| Instant::now() >= at)
        };
        if !should_claim || !self.source_gate.ready() {
            return;
        }
        match self
            .call("system.source.claim", json!({"id": CAST_SOURCE_ID}))
            .await
        {
            Ok(reply) => {
                if reply.get("granted").and_then(Value::as_bool).unwrap_or(false) {
                    let mut state = self.source.lock().unwrap();
                    state.claimed = true;
                    state.claim_denied = false;
                    state.claim_retry_at = None;
                    state.claim_backoff_ms = CLAIM_BACKOFF_START_MS;
                } else {
                    let backoff = record_claim_failure(&mut self.source.lock().unwrap(), true);
                    log::info!(
                        "YouTube cast: system.source.claim: отказано (granted=false), повтор через {backoff} мс"
                    );
                }
            }
            Err(error) => {
                let short = short_text(&error);
                self.source_error("system.source.claim", &error);
                let backoff = record_claim_failure(&mut self.source.lock().unwrap(), false);
                log::info!(
                    "YouTube cast: system.source.claim: {short}, повтор через {backoff} мс"
                );
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn source_api_available(&self) -> bool {
        self.source_gate.available.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn source_claimed(&self) -> bool {
        self.source.lock().unwrap().claimed
    }

    #[cfg(test)]
    pub(crate) fn volume_effective(&self) -> (u8, bool) {
        let volume = self.volume.lock().unwrap();
        (volume.effective_percent(), volume.muted())
    }

    #[cfg(test)]
    pub(crate) fn expire_source_retry(&self) {
        self.source_gate.expire();
    }

    #[cfg(test)]
    pub(crate) fn clear_claim_retry(&self) {
        self.source.lock().unwrap().claim_retry_at = None;
    }

    #[cfg(test)]
    pub(crate) fn clear_own_set(&self) {
        self.volume.lock().unwrap().own_set_at = None;
    }
}

/// Цикл синхронизации источника: раз в секунду или сразу после пробуждения
/// (`wake_sync` из preempt/stop/локальных команд).
pub(crate) async fn source_sync_loop(
    client: Arc<SystemClient>,
    session: Arc<CastSession>,
    state: Arc<CastState>,
    mut stop: watch::Receiver<bool>,
) {
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = wait_stop(&mut stop) => return,
            _ = tick.tick() => {}
            _ = client.wake.notified() => {}
        }
        if super::is_stopped(&stop) {
            return;
        }
        client.sync_source(&session, &state.name()).await;
    }
}
