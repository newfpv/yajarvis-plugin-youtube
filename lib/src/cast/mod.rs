//! Опциональный cast-приёмник YouTube Music: DIAL/SSDP, Lounge-сессия и
//! интеграция с `system.source.*`, `system.volume.*` и событиями сети.
//! При cast_enabled=false ничего не открывается.

mod client;
mod config;
mod dial;
mod lounge;
mod session;
mod ssdp;

#[cfg(test)]
mod tests_client;
#[cfg(test)]
mod tests_config;
#[cfg(test)]
mod tests_dial;
#[cfg(test)]
mod tests_lounge;
#[cfg(test)]
mod tests_manager;
#[cfg(test)]
mod tests_session;
#[cfg(test)]
mod tests_ssdp;
#[cfg(test)]
mod tests_youtube;

pub use client::{
    CAST_SOURCE_CAPABILITIES, CAST_SOURCE_ID, CAST_SOURCE_KIND, CAST_VOLUME_ORIGIN,
};
use client::SystemClient;
pub use config::{CastConfig, CastState, CastStore};
pub use dial::{DialContext, DialServer, PairingFn};
pub use session::{
    CastPhase, CastPlayer, CastPlayerState, CastSession, GetVolumeFn, SetVolumeFn,
};
pub(crate) use session::YoutubePlayer;

pub(crate) use config::{sanitize_text, valid_name};
use jarvis_home_common::Callback;
use lounge::{
    CastMessage, CastOut, LoungeClient, LoungeSessionState, OnMessage, SendError,
};
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU16, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
};

pub fn xml_escape(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            _ => out.push(ch),
        }
    }
    out
}

#[cfg(test)]
pub(crate) mod test_env {
    use std::sync::{Mutex, MutexGuard};

    static ENV_LOCK: Mutex<()> = Mutex::new(());

    /// Сериализует тесты, которые читают/меняют `JARVIS_YOUTUBE_CAST_LOUNGE_BASE`
    /// (или запускают Lounge-сессию, читающую env): держать на весь тест.
    pub(crate) struct Lock(MutexGuard<'static, ()>);

    pub(crate) fn lock() -> Lock {
        Lock(ENV_LOCK.lock().unwrap_or_else(|error| error.into_inner()))
    }
}

#[cfg(test)]
pub(crate) fn temp_dir(tag: &str) -> PathBuf {
    let suffix = jarvis_home_common::random::<8>()
        .map(hex::encode)
        .unwrap_or_else(|_| std::process::id().to_string());
    let dir = std::env::temp_dir().join(format!(
        "jarvis-yt-cast-{tag}-{}-{suffix}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

pub(crate) fn is_stopped(stop: &watch::Receiver<bool>) -> bool {
    *stop.borrow()
}

pub(crate) async fn wait_stop(stop: &mut watch::Receiver<bool>) -> bool {
    loop {
        if *stop.borrow() {
            return true;
        }
        if stop.changed().await.is_err() {
            return true;
        }
    }
}

#[derive(Clone)]
struct ActiveLounge {
    client: LoungeClient,
    state: Arc<Mutex<LoungeSessionState>>,
    cancel: watch::Sender<bool>,
}

/// Собрать HTTP-клиент Lounge по правилам `jarvis_home_common::http_client`,
/// но БЕЗ общего `.timeout()`: long-poll `/bc/bind` держит соединение открытым
/// (как `http.Client{Timeout: 0}` в ytm-alice), а обычные запросы задают
/// per-request `.timeout(REQ_TIMEOUT)` в `LoungeClient`.
pub(crate) fn build_lounge_client(network: &Value) -> Result<reqwest::Client, String> {
    if let Some(error) = network["error"].as_str() {
        return Err(error.into());
    }
    if !network.is_object() {
        return Err("Нет маршрута подключения".into());
    }
    let mut builder = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .cookie_store(true)
        .connect_timeout(Duration::from_secs(8));
    if let Some(socks) = network["socks"].as_str() {
        let addr: std::net::SocketAddr = socks.parse().map_err(|_| "Неверный SOCKS VPN")?;
        let user = network["user"].as_str().unwrap_or("");
        let pass = network["pass"].as_str().unwrap_or("");
        if !addr.ip().is_loopback()
            || addr.port() == 0
            || !(1..=255).contains(&user.len())
            || !(1..=255).contains(&pass.len())
        {
            return Err("Неверный SOCKS VPN".into());
        }
        builder = builder.proxy(
            reqwest::Proxy::all(format!("socks5h://{addr}"))
                .map_err(|_| "Неверный SOCKS VPN")?
                .basic_auth(user, pass),
        );
    } else if ["socks", "user", "pass"]
        .iter()
        .any(|k| network.get(*k).is_some())
    {
        return Err("Неполный маршрут VPN".into());
    }
    builder.build().map_err(|_| "Не создать HTTP-клиент".into())
}

/// Клиент для Lounge. При наличии services маршрут ядра обязателен: ошибка
/// `network`/`http_client` возвращается как ошибка (сессия уходит в backoff),
/// прямого fallback в WAN нет. Прямой клиент — только без services (unit-тесты).
async fn lounge_http(services: Option<&Callback>) -> Result<reqwest::Client, String> {
    let Some(callback) = services else {
        return build_lounge_client(&json!({}))
            .map_err(|_| "lounge http client unavailable".to_string());
    };
    let network = callback("network".into(), json!({}))
        .await
        .map_err(|error| format!("network unavailable: {}", sanitize_text(&error, 80)))?;
    if let Some(error) = network["error"].as_str() {
        return Err(format!(
            "network route unavailable: {}",
            sanitize_text(error, 80)
        ));
    }
    build_lounge_client(&network)
        .map_err(|error| format!("network client unavailable: {}", sanitize_text(&error, 80)))
}

const STOP_WAIT_TIMEOUT: Duration = Duration::from_millis(400);
const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_millis(300);
const SOURCE_RELEASE_TIMEOUT: Duration = Duration::from_millis(300);

struct Running {
    stop: watch::Sender<bool>,
    supervisor: JoinHandle<()>,
}

/// Жизненный цикл cast-серверов, cast.json и общий статус для панели/DIAL.
pub struct CastManager {
    data_dir: PathBuf,
    config: Mutex<CastConfig>,
    state: Arc<CastState>,
    store: Arc<Mutex<CastStore>>,
    pairing: Arc<Mutex<Option<PairingFn>>>,
    session: Arc<CastSession>,
    services: Option<Callback>,
    client: Arc<SystemClient>,
    ssdp_bind_port: AtomicU16,
    running: Mutex<Option<Running>>,
}

impl CastManager {
    /// Ничего не читает с диска и не запускает: безопасно для Youtube::new.
    pub fn new(data_dir: PathBuf) -> Arc<Self> {
        Self::build(data_dir, None)
    }

    /// Вариант с host services (для HTTP-клиента Lounge через маршрут ядра).
    pub fn new_with_services(data_dir: PathBuf, services: Callback) -> Arc<Self> {
        Self::build(data_dir, Some(services))
    }

    fn build(data_dir: PathBuf, services: Option<Callback>) -> Arc<Self> {
        let config = CastConfig::default();
        let state = Arc::new(CastState::new(&config));
        let session = CastSession::new(
            Arc::new(session::NullPlayer),
            state.clone(),
            config.grace_sec,
        );
        let client = SystemClient::new(services.clone());
        let get_client = client.clone();
        let get: GetVolumeFn = Arc::new(move || {
            let client = get_client.clone();
            Box::pin(async move { client.volume_get().await })
        });
        let set_client = client.clone();
        let set: SetVolumeFn = Arc::new(move |percent| {
            let client = set_client.clone();
            Box::pin(async move { client.volume_set(percent).await })
        });
        session.set_volume_port(get, set);
        Arc::new(Self {
            data_dir,
            config: Mutex::new(config),
            state,
            store: Arc::new(Mutex::new(CastStore::default())),
            pairing: Arc::new(Mutex::new(None)),
            session,
            services,
            client,
            ssdp_bind_port: AtomicU16::new(if cfg!(test) { 0 } else { ssdp::SSDP_PORT }),
            running: Mutex::new(None),
        })
    }

    /// Тестовый хук: порт bind SSDP (0 — эфемерный), чтобы не занимать :1900
    /// на интерфейсах хоста во время `cargo test`. В production всегда 1900.
    #[cfg(test)]
    pub fn set_ssdp_bind_port(&self, port: u16) {
        self.ssdp_bind_port.store(port, Ordering::Release);
    }

    pub fn configure(self: &Arc<Self>, cfg: CastConfig) {
        self.session.set_grace_sec(cfg.grace_sec);
        let (prev, running) = {
            let mut current = self.config.lock().unwrap();
            let prev = std::mem::replace(&mut *current, cfg.clone());
            let running = self.running.lock().unwrap().is_some();
            (prev, running)
        };
        self.state.set_enabled(cfg.enabled);
        self.state.set_port(cfg.port);
        self.state.set_name(&cfg.name);
        self.store.lock().unwrap().name = cfg.name.clone();
        if !cfg.enabled {
            self.stop();
            return;
        }
        if !running {
            self.start_inner(&cfg);
            return;
        }
        if prev.port != cfg.port {
            self.stop();
            self.start_inner(&cfg);
        }
        // Смена только имени: DIAL/SSDP читают имя из состояния, перезапуск не нужен.
    }

    pub fn start(self: &Arc<Self>) {
        let cfg = self.config.lock().unwrap().clone();
        if !cfg.enabled {
            return;
        }
        if self.running.lock().unwrap().is_some() {
            return;
        }
        self.start_inner(&cfg);
    }

    pub fn stop(self: &Arc<Self>) {
        if let Some(running) = self.take_running(true) {
            running.supervisor.abort();
        }
        self.spawn_release_source();
    }

    /// Остановка в бюджет shutdown ядра (~1 с до SIGKILL): abort задач и release
    /// источника выполняются параллельно с короткими таймаутами (≤~500 мс).
    pub async fn stop_and_wait(self: &Arc<Self>) {
        let stop = async {
            if let Some(mut running) = self.take_running(true) {
                if tokio::time::timeout(STOP_WAIT_TIMEOUT, &mut running.supervisor)
                    .await
                    .is_err()
                {
                    running.supervisor.abort();
                    let _ = tokio::time::timeout(
                        Duration::from_millis(100),
                        &mut running.supervisor,
                    )
                    .await;
                }
            }
        };
        let release = self.release_source_best_effort();
        tokio::join!(stop, release);
    }

    /// Best-effort снять источник `system.source` (короткий таймаут, ошибки не фатальны).
    pub async fn release_source_best_effort(&self) {
        let _ = tokio::time::timeout(SOURCE_RELEASE_TIMEOUT, self.client.release_source()).await;
    }

    fn spawn_release_source(self: &Arc<Self>) {
        if !self.client.source_registered() {
            return;
        }
        let client = self.client.clone();
        let epoch = client.source_epoch();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let _ = tokio::time::timeout(
                    SOURCE_RELEASE_TIMEOUT,
                    client.release_source_for_epoch(epoch),
                )
                .await;
            });
        }
    }

    /// Перебиндить DIAL/SSDP (например, после net.changed). Выключенный cast — no-op.
    pub fn rebind(self: &Arc<Self>) {
        self.rebind_with_hint(None);
    }

    fn rebind_with_hint(self: &Arc<Self>, net_hint: Option<bool>) {
        let cfg = self.config.lock().unwrap().clone();
        if !cfg.enabled {
            return;
        }
        self.stop();
        self.start_inner_with_hint(&cfg, net_hint);
    }

    pub fn status(&self) -> Value {
        self.state.status_json()
    }

    pub fn panel_message(&self) -> String {
        let mut message = self.state.panel_message();
        if self.client.source_registered() {
            message.push_str(" Источник: youtube-cast.");
        }
        if let Some((percent, muted)) = self.client.volume_status() {
            message.push_str(&format!(
                " Громкость: {percent}%{}.",
                if muted { " (без звука)" } else { "" }
            ));
        }
        message.chars().take(config::MAX_PANEL_CHARS).collect()
    }

    pub fn state(&self) -> Arc<CastState> {
        self.state.clone()
    }

    pub fn config(&self) -> CastConfig {
        self.config.lock().unwrap().clone()
    }

    /// Общее хранилище cast.json (для Lounge: screen_id/screen_id_secret).
    pub fn store(&self) -> Arc<Mutex<CastStore>> {
        self.store.clone()
    }

    /// Атомарно сохранить текущее хранилище в cast.json (0600).
    pub fn save_store(&self) -> Result<(), String> {
        let store = self.store.lock().unwrap().clone();
        store.save(&self.data_dir)
    }

    pub fn data_dir(&self) -> PathBuf {
        self.data_dir.clone()
    }

    pub fn set_pairing(&self, callback: PairingFn) {
        *self.pairing.lock().unwrap() = Some(callback);
    }

    pub fn session(&self) -> Arc<CastSession> {
        self.session.clone()
    }

    pub fn set_player(&self, player: Arc<dyn CastPlayer>) {
        self.session.set_player(player);
    }

    /// Порт громкости для `system.volume` (по умолчанию — недоступен).
    pub fn set_volume_port(&self, get: GetVolumeFn, set: SetVolumeFn) {
        self.session.set_volume_port(get, set);
    }

    /// Толкнуть onVolumeChanged отправителям (для события `volume.changed`).
    pub fn notify_volume(&self, percent: u8, muted: bool) {
        self.session.notify_volume(percent, muted);
    }

    /// Локальное управление вне cast (голос/панель/обычный YouTube).
    pub fn on_local_command(&self) {
        self.session.on_local_command();
        self.client.wake_sync();
    }

    pub async fn pause_for_preempt(&self) {
        self.session.pause_for_preempt().await;
        self.client.wake_sync();
    }

    pub async fn stop_for_preempt(&self) {
        self.session.stop_for_preempt().await;
        self.client.wake_sync();
    }

    /// Событие `volume.changed`: кэш громкости + `onVolumeChanged` отправителям.
    pub fn handle_volume_changed(&self, event: &Value) {
        self.client.handle_volume_changed(event, &self.session);
    }

    /// Событие `source.preempt` от ядра: pause/stop только для своего источника.
    pub async fn handle_preempt(&self, params: &Value) {
        let id = params["id"].as_str().unwrap_or("");
        if id != CAST_SOURCE_ID {
            if !id.is_empty() {
                log::debug!(
                    "YouTube cast: source.preempt для чужого источника '{}' проигнорирован",
                    sanitize_text(id, 64)
                );
            }
            return;
        }
        match params["action"].as_str().unwrap_or("") {
            "pause" => self.pause_for_preempt().await,
            "stop" => self.stop_for_preempt().await,
            other => log::debug!(
                "YouTube cast: source.preempt с action '{}' проигнорирован",
                sanitize_text(other, 32)
            ),
        }
    }

    /// Событие `net.changed`: перебиндить DIAL/SSDP/Lounge (выключенный cast — no-op).
    pub fn handle_net_changed(self: &Arc<Self>, params: &Value) {
        let enabled = self.config.lock().unwrap().enabled;
        if !enabled {
            return;
        }
        let hint = match params.get("ipv4") {
            Some(Value::Null) => Some(false),
            Some(Value::String(ip)) if !ip.trim().is_empty() => Some(true),
            _ => None,
        };
        log::info!(
            "YouTube cast: net.changed, rebind (ipv4={})",
            hint.unwrap_or(params.get("ipv4").is_some())
        );
        self.rebind_with_hint(hint);
    }

    fn take_running(&self, clear_error: bool) -> Option<Running> {
        let running = self.running.lock().unwrap().take();
        if let Some(running) = &running {
            let _ = running.stop.send(true);
        }
        self.state.begin_epoch();
        if clear_error {
            self.state.set_error("");
        }
        if running.is_some() {
            self.session.reset_after_stop();
            self.state.set_senders(0);
            self.state.set_session("stopped");
        }
        running
    }

    fn start_inner(self: &Arc<Self>, cfg: &CastConfig) {
        self.start_inner_with_hint(cfg, None);
    }

    fn start_inner_with_hint(self: &Arc<Self>, cfg: &CastConfig, net_hint: Option<bool>) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            log::debug!("YouTube cast: нет tokio runtime, запуск отложен");
            return;
        };
        // Инвалидировать отложенные release от предыдущего stop()/rebind():
        // новое поколение сессии само синхронизирует источник ядра.
        self.client.begin_source_epoch();
        let name = if valid_name(&cfg.name).is_some() {
            cfg.name.trim().to_string()
        } else {
            config::DEFAULT_NAME.to_string()
        };
        let store = CastStore::load(&self.data_dir, &name);
        if let Err(error) = store.save(&self.data_dir) {
            log::warn!(
                "YouTube cast: не сохранить cast.json: {}",
                sanitize_text(&error, 160)
            );
        }
        *self.store.lock().unwrap() = store.clone();
        self.state.set_enabled(true);
        self.state.set_name(&name);
        self.state.set_port(cfg.port);
        self.state.set_error("");
        self.session.set_grace_sec(cfg.grace_sec);
        self.session.reset_for_start();
        self.state.set_session("connecting");
        let epoch = self.state.begin_epoch();
        let (stop_tx, stop_rx) = watch::channel(false);

        let pairing_store = self.store.clone();
        let pairing_services = self.services.clone();
        let pairing: PairingFn = Arc::new(move |code: String| {
            let store = pairing_store.clone();
            let services = pairing_services.clone();
            Box::pin(async move {
                let (screen_id, secret, name, device_id) = {
                    let store = store.lock().unwrap();
                    (
                        store.screen_id.clone().unwrap_or_default(),
                        store.screen_id_secret.clone().unwrap_or_default(),
                        store.name.clone(),
                        store.device_id.clone(),
                    )
                };
                if screen_id.is_empty() || secret.is_empty() {
                    return Err("lounge session not ready".into());
                }
                let http = lounge_http(services.as_ref()).await?;
                let client = LoungeClient::new(http);
                client
                    .register_pairing_code(&screen_id, &secret, &name, &device_id, &code)
                    .await
            })
        });
        self.set_pairing(pairing);

        let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Vec<CastOut>>();
        self.session.set_outbox(Arc::new(move |msgs| {
            let _ = out_tx.send(msgs);
        }));
        let active: Arc<Mutex<Option<ActiveLounge>>> = Arc::new(Mutex::new(None));

        let supervisor_client = self.client.clone();
        let supervisor_session = self.session.clone();
        let supervisor_state = self.state.clone();
        let supervisor_store = self.store.clone();
        let supervisor_data = self.data_dir.clone();
        let supervisor_services = self.services.clone();
        let supervisor_active = active.clone();
        let supervisor_pairing = self.pairing.clone();
        let uuid = store.dial_uuid.clone();
        let dial_port = cfg.port;
        let ssdp_port = cfg.port;
        let ssdp_bind_port = self.ssdp_bind_port.load(Ordering::Acquire);

        let supervisor = handle.spawn(async move {
            let mut gate_stop = stop_rx;
            loop {
                if is_stopped(&gate_stop) {
                    return;
                }
                let ready = network_ready(&supervisor_client).await;
                if ready || net_hint == Some(true) {
                    break;
                }
                supervisor_state.set_session("waiting for network");
                tokio::select! {
                    _ = wait_stop(&mut gate_stop) => return,
                    _ = tokio::time::sleep(Duration::from_secs(5)) => {}
                }
            }
            if is_stopped(&gate_stop) {
                return;
            }
            let mut tasks = tokio::task::JoinSet::new();

            let sender_active = supervisor_active.clone();
            let mut sender_stop = gate_stop.clone();
            tasks.spawn(async move {
                loop {
                    tokio::select! {
                        _ = wait_stop(&mut sender_stop) => break,
                        batch = out_rx.recv() => {
                            let Some(msgs) = batch else { break; };
                            let link = sender_active.lock().unwrap().clone();
                            let Some(link) = link else { continue; };
                            match link.client.send(&link.state, &msgs).await {
                                Ok(()) => {}
                                Err(SendError::Reconnect(reason)) => {
                                    log::warn!(
                                        "YouTube cast: lounge reconnect: {}",
                                        sanitize_text(&reason, 120)
                                    );
                                    let _ = link.cancel.send(true);
                                }
                                Err(SendError::Failed(reason)) => {
                                    log::debug!(
                                        "YouTube cast: lounge send: {}",
                                        sanitize_text(&reason, 120)
                                    );
                                }
                            }
                        }
                    }
                }
            });

            let session_arc = supervisor_session.clone();
            let session_state = supervisor_state.clone();
            let session_store = supervisor_store.clone();
            let session_data = supervisor_data.clone();
            let session_services = supervisor_services.clone();
            let session_active = supervisor_active.clone();
            let mut session_stop = gate_stop.clone();
            tasks.spawn(async move {
                let mut backoff = Duration::from_secs(5);
                loop {
                    if is_stopped(&session_stop) {
                        break;
                    }
                    let started = Instant::now();
                    let http = match lounge_http(session_services.as_ref()).await {
                        Ok(http) => http,
                        Err(error) => {
                            session_state.set_session("reconnecting");
                            log::warn!(
                                "YouTube cast: lounge route: {}; retry in {}s",
                                sanitize_text(&error, 120),
                                backoff.as_secs()
                            );
                            tokio::select! {
                                _ = wait_stop(&mut session_stop) => break,
                                _ = tokio::time::sleep(backoff) => {}
                            }
                            backoff = (backoff * 2).min(Duration::from_secs(300));
                            continue;
                        }
                    };
                    let client = LoungeClient::new(http);
                    let lounge_state = Arc::new(Mutex::new(LoungeSessionState::default()));
                    let (cancel_tx, cancel_rx) = watch::channel(false);
                    *session_active.lock().unwrap() = Some(ActiveLounge {
                        client: client.clone(),
                        state: lounge_state.clone(),
                        cancel: cancel_tx,
                    });
                    let on_message: OnMessage = {
                        let session = session_arc.clone();
                        Arc::new(move |msg: CastMessage| {
                            let session = session.clone();
                            Box::pin(async move {
                                session.handle(msg).await;
                            })
                        })
                    };
                    let on_ready = {
                        let session = session_arc.clone();
                        let state = session_state.clone();
                        move || {
                            session.set_ready(true);
                            state.set_session("connected");
                        }
                    };
                    let result = client
                        .run_lounge_session(
                            lounge_state,
                            session_store.clone(),
                            session_data.clone(),
                            on_message,
                            on_ready,
                            session_stop.clone(),
                            cancel_rx,
                        )
                        .await;
                    session_arc.on_session_end();
                    *session_active.lock().unwrap() = None;
                    if is_stopped(&session_stop) {
                        break;
                    }
                    let error = result
                        .err()
                        .unwrap_or_else(|| "lounge session ended".to_string());
                    session_state.set_session("reconnecting");
                    if started.elapsed() > Duration::from_secs(120) {
                        backoff = Duration::from_secs(5);
                    }
                    log::warn!(
                        "YouTube cast: lounge session ended: {}; retry in {}s",
                        sanitize_text(&error, 120),
                        backoff.as_secs()
                    );
                    tokio::select! {
                        _ = wait_stop(&mut session_stop) => break,
                        _ = tokio::time::sleep(backoff) => {}
                    }
                    backoff = (backoff * 2).min(Duration::from_secs(300));
                }
                session_arc.on_session_end();
                *session_active.lock().unwrap() = None;
                session_state.set_senders(0);
                session_state.set_session("stopped");
            });

            let report_session = supervisor_session.clone();
            let report_stop = gate_stop.clone();
            tasks.spawn(async move {
                report_session
                    .report_loop(Duration::from_secs(1), report_stop)
                    .await;
            });

            let sync_client = supervisor_client.clone();
            let sync_session = supervisor_session.clone();
            let sync_state = supervisor_state.clone();
            let sync_stop = gate_stop.clone();
            tasks.spawn(async move {
                client::source_sync_loop(sync_client, sync_session, sync_state, sync_stop).await;
            });

            let ctx = DialContext {
                state: supervisor_state.clone(),
                store: supervisor_store.clone(),
                pairing: supervisor_pairing.clone(),
            };
            let dial_state = supervisor_state.clone();
            let mut dial_stop = gate_stop.clone();
            tasks.spawn(async move {
                let mut attempts = 0u32;
                let server = loop {
                    if is_stopped(&dial_stop) {
                        return;
                    }
                    match DialServer::bind(dial_port).await {
                        Ok(server) => break server,
                        Err(error)
                            if error.kind() == std::io::ErrorKind::AddrInUse && attempts < 8 =>
                        {
                            attempts += 1;
                            tokio::select! {
                                _ = wait_stop(&mut dial_stop) => return,
                                _ = tokio::time::sleep(Duration::from_millis(25)) => {}
                            }
                        }
                        Err(error) => {
                            if dial_state.set_component_error_for(
                                epoch,
                                "DIAL",
                                &format!("DIAL: {error}"),
                            ) {
                                log::warn!("YouTube cast: DIAL не запущен: {error}");
                            }
                            return;
                        }
                    }
                };
                if is_stopped(&dial_stop) || !dial_state.set_dial_for(epoch, true) {
                    return;
                }
                dial_state.clear_error_prefix_for(epoch, "DIAL:");
                log::info!("YouTube cast: DIAL слушает {}", server.local_addr());
                server.serve(ctx, dial_stop).await;
                dial_state.set_dial_for(epoch, false);
            });

            let ssdp_state = supervisor_state.clone();
            let ssdp_stop = gate_stop.clone();
            tasks.spawn(async move {
                ssdp::serve(
                    ssdp_state,
                    epoch,
                    ssdp_port,
                    ssdp_bind_port,
                    uuid,
                    ssdp_stop,
                )
                .await;
            });

            loop {
                tokio::select! {
                    _ = wait_stop(&mut gate_stop) => {
                        let drain = async { while tasks.join_next().await.is_some() {} };
                        if tokio::time::timeout(SHUTDOWN_DRAIN_TIMEOUT, drain).await.is_err() {
                            tasks.abort_all();
                            while tasks.join_next().await.is_some() {}
                        }
                        return;
                    }
                    joined = tasks.join_next() => {
                        if joined.is_none() {
                            return;
                        }
                    }
                }
            }
        });

        *self.running.lock().unwrap() = Some(Running {
            stop: stop_tx,
            supervisor,
        });
    }
}

async fn network_ready(client: &SystemClient) -> bool {
    match client.net_status().await {
        Ok(reply) => !matches!(reply.get("ipv4"), Some(Value::Null)),
        Err(error) => {
            log::debug!(
                "YouTube cast: net.status недоступен ({})",
                sanitize_text(&error, 120)
            );
            true
        }
    }
}
