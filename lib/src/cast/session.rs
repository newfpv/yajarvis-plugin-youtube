//! CastSession: маппинг сообщений Lounge на существующий плеер `Youtube`,
//! grace-пауза, отчёт о состоянии, порт громкости и хуки системных событий.

use super::config::{sanitize_text, CastState};
use super::lounge::{
    payload_f64, payload_i64, payload_str, CastMessage, CastOut,
};
use crate::remote::{valid_id, Track};
use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    sync::{mpsc, watch},
    task::AbortHandle,
};

const CPN: &str = "jarcast";
const VOLUME_PUSH_THROTTLE: Duration = Duration::from_millis(300);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CastPhase {
    Idle,
    Loading,
    Buffering,
    Playing,
    Paused,
}

#[derive(Clone, Debug, PartialEq)]
pub struct CastPlayerState {
    pub phase: CastPhase,
    pub track_id: String,
    pub title: String,
    pub author: String,
    pub pos: f64,
    pub dur: f64,
    pub queue_len: usize,
    pub played_len: usize,
    pub index: Option<usize>,
}

impl Default for CastPlayerState {
    fn default() -> Self {
        Self {
            phase: CastPhase::Idle,
            track_id: String::new(),
            title: String::new(),
            author: String::new(),
            pos: 0.0,
            dur: 0.0,
            queue_len: 0,
            played_len: 0,
            index: None,
        }
    }
}

pub type PlayerFuture = Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'static>>;
pub type TracksFuture = Pin<Box<dyn Future<Output = Vec<Track>> + Send + 'static>>;
pub type GetVolumeFn = Arc<
    dyn Fn() -> Pin<Box<dyn Future<Output = Result<(u8, bool), String>> + Send>> + Send + Sync,
>;
pub type SetVolumeFn = Arc<
    dyn Fn(u8) -> Pin<Box<dyn Future<Output = Result<(u8, bool), String>> + Send>> + Send + Sync,
>;
pub(crate) type OutboxFn = Arc<dyn Fn(Vec<CastOut>) + Send + Sync>;

/// Абстракция плеера: в продакшене `YoutubePlayer`, в тестах — FakePlayer.
pub trait CastPlayer: Send + Sync {
    fn state(&self) -> CastPlayerState;
    fn play(&self, tracks: Vec<Track>, index: usize, offset_secs: f64) -> PlayerFuture;
    fn update_queue(&self, tracks: Vec<Track>) -> PlayerFuture;
    fn pause(&self) -> PlayerFuture;
    fn resume(&self) -> PlayerFuture;
    fn stop(&self) -> PlayerFuture;
    fn next(&self) -> PlayerFuture;
    fn prev(&self) -> PlayerFuture;
    fn seek(&self, secs: f64) -> PlayerFuture;
    fn enrich_tracks(&self, tracks: Vec<Track>) -> TracksFuture {
        Box::pin(async move { tracks })
    }
}

pub(crate) struct NullPlayer;

fn unavailable() -> PlayerFuture {
    Box::pin(async { Err("player not ready".to_string()) })
}

impl CastPlayer for NullPlayer {
    fn state(&self) -> CastPlayerState {
        CastPlayerState::default()
    }
    fn play(&self, _tracks: Vec<Track>, _index: usize, _offset_secs: f64) -> PlayerFuture {
        unavailable()
    }
    fn update_queue(&self, _tracks: Vec<Track>) -> PlayerFuture {
        Box::pin(async { Ok(()) })
    }
    fn pause(&self) -> PlayerFuture {
        unavailable()
    }
    fn resume(&self) -> PlayerFuture {
        unavailable()
    }
    fn stop(&self) -> PlayerFuture {
        unavailable()
    }
    fn next(&self) -> PlayerFuture {
        unavailable()
    }
    fn prev(&self) -> PlayerFuture {
        unavailable()
    }
    fn seek(&self, _secs: f64) -> PlayerFuture {
        unavailable()
    }
}

/// Мост к существующему `Youtube` через слабую ссылку (без цикла владения).
pub(crate) struct YoutubePlayer(pub(crate) std::sync::Weak<crate::Youtube>);

impl CastPlayer for YoutubePlayer {
    fn state(&self) -> CastPlayerState {
        self.0
            .upgrade()
            .map(|yt| yt.cast_player_state())
            .unwrap_or_default()
    }

    fn play(&self, tracks: Vec<Track>, index: usize, offset_secs: f64) -> PlayerFuture {
        let Some(yt) = self.0.upgrade() else {
            return unavailable();
        };
        Box::pin(async move { yt.cast_play(tracks, index, offset_secs).await })
    }

    fn update_queue(&self, tracks: Vec<Track>) -> PlayerFuture {
        let Some(yt) = self.0.upgrade() else {
            return unavailable();
        };
        Box::pin(async move { yt.cast_update_queue(tracks) })
    }

    fn pause(&self) -> PlayerFuture {
        let Some(yt) = self.0.upgrade() else {
            return unavailable();
        };
        Box::pin(async move { yt.cast_pause().await })
    }

    fn resume(&self) -> PlayerFuture {
        let Some(yt) = self.0.upgrade() else {
            return unavailable();
        };
        Box::pin(async move { yt.cast_resume().await })
    }

    fn stop(&self) -> PlayerFuture {
        let Some(yt) = self.0.upgrade() else {
            return unavailable();
        };
        Box::pin(async move { yt.cast_stop_playback().await })
    }

    fn next(&self) -> PlayerFuture {
        let Some(yt) = self.0.upgrade() else {
            return unavailable();
        };
        Box::pin(async move { yt.cast_next().await })
    }

    fn prev(&self) -> PlayerFuture {
        let Some(yt) = self.0.upgrade() else {
            return unavailable();
        };
        Box::pin(async move { yt.cast_prev().await })
    }

    fn seek(&self, secs: f64) -> PlayerFuture {
        let Some(yt) = self.0.upgrade() else {
            return unavailable();
        };
        Box::pin(async move { yt.cast_seek(secs).await })
    }

    fn enrich_tracks(&self, tracks: Vec<Track>) -> TracksFuture {
        let Some(yt) = self.0.upgrade() else {
            return Box::pin(async move { tracks });
        };
        Box::pin(async move { yt.cast_enrich_tracks(tracks).await })
    }
}

fn default_get_volume() -> GetVolumeFn {
    Arc::new(|| Box::pin(async { Err("volume unavailable".to_string()) }))
}

fn default_set_volume() -> SetVolumeFn {
    Arc::new(|_percent| Box::pin(async { Err("volume unavailable".to_string()) }))
}

/// Код состояния для Lounge (как castStatus в ytm-alice).
pub fn cast_status_code(state: &CastPlayerState) -> i32 {
    match state.phase {
        CastPhase::Playing => 1,
        CastPhase::Paused => 2,
        CastPhase::Loading | CastPhase::Buffering => 3,
        CastPhase::Idle => {
            if state.queue_len > 0 || state.played_len > 0 || state.index.is_some() {
                4
            } else {
                -1
            }
        }
    }
}

fn duration_secs(state: &CastPlayerState) -> i64 {
    if state.dur.is_finite() && state.dur > 0.0 {
        state.dur.round() as i64
    } else {
        0
    }
}

pub(crate) fn state_change(state: &CastPlayerState) -> CastOut {
    let dur = duration_secs(state).to_string();
    CastOut::new("onStateChange")
        .field("state", cast_status_code(state).to_string())
        .field("currentTime", format!("{:.3}", state.pos))
        .field("duration", dur.clone())
        .field("loadedTime", dur.clone())
        .field("seekableStartTime", "0")
        .field("seekableEndTime", dur)
        .field("cpn", CPN)
}

pub(crate) fn nav_info(state: &CastPlayerState) -> CastOut {
    let index = state.index.unwrap_or(state.played_len);
    let total = state.played_len + 1 + state.queue_len;
    let has_previous = index > 0 && (state.played_len + state.queue_len) > 0;
    let has_next = index + 1 < total;
    CastOut::new("onHasPreviousNextChanged")
        .field("hasPrevious", has_previous.to_string())
        .field("hasNext", has_next.to_string())
}

pub(crate) fn volume_out(percent: u8, muted: bool) -> CastOut {
    CastOut::new("onVolumeChanged")
        .field("volume", percent.min(100).to_string())
        .field("muted", muted.to_string())
}

struct SessionInner {
    senders: usize,
    cast_driven: bool,
    list_id: String,
    tracks: Vec<Track>,
    last_sig: String,
    last_report: Instant,
    last_pos_ms: i64,
    last_pos_at: Instant,
    grace_gen: u64,
    grace_handle: Option<AbortHandle>,
}

impl SessionInner {
    fn new() -> Self {
        let now = Instant::now();
        Self {
            senders: 0,
            cast_driven: false,
            list_id: String::new(),
            tracks: Vec::new(),
            last_sig: String::new(),
            last_report: now
                .checked_sub(Duration::from_secs(60))
                .unwrap_or(now),
            last_pos_ms: 0,
            last_pos_at: now,
            grace_gen: 0,
            grace_handle: None,
        }
    }
}

type PlayerOp = Box<dyn FnOnce(Arc<dyn CastPlayer>) -> PlayerFuture + Send>;

struct QueuedOp {
    generation: u64,
    label: &'static str,
    player: Arc<dyn CastPlayer>,
    make: PlayerOp,
}

pub struct CastSession {
    player: Mutex<Arc<dyn CastPlayer>>,
    state: Arc<CastState>,
    grace_sec: AtomicU64,
    inner: Arc<Mutex<SessionInner>>,
    outbox: Mutex<OutboxFn>,
    get_volume: Mutex<GetVolumeFn>,
    set_volume: Mutex<SetVolumeFn>,
    volume_latest: Arc<Mutex<Option<u8>>>,
    volume_busy: Arc<AtomicBool>,
    volume_push: Mutex<Option<Instant>>,
    command_tx: Mutex<Option<mpsc::UnboundedSender<QueuedOp>>>,
    command_gen: Arc<AtomicU64>,
    ready: AtomicBool,
    preempted: AtomicBool,
}

impl CastSession {
    pub fn new(
        player: Arc<dyn CastPlayer>,
        state: Arc<CastState>,
        grace_sec: u64,
    ) -> Arc<Self> {
        Arc::new(Self {
            player: Mutex::new(player),
            state,
            grace_sec: AtomicU64::new(grace_sec),
            inner: Arc::new(Mutex::new(SessionInner::new())),
            outbox: Mutex::new(Arc::new(|_msgs| {})),
            get_volume: Mutex::new(default_get_volume()),
            set_volume: Mutex::new(default_set_volume()),
            volume_latest: Arc::new(Mutex::new(None)),
            volume_busy: Arc::new(AtomicBool::new(false)),
            volume_push: Mutex::new(None),
            command_tx: Mutex::new(None),
            command_gen: Arc::new(AtomicU64::new(0)),
            ready: AtomicBool::new(false),
            preempted: AtomicBool::new(false),
        })
    }

    pub fn set_player(&self, player: Arc<dyn CastPlayer>) {
        *self.player.lock().unwrap() = player;
    }

    pub fn set_grace_sec(&self, sec: u64) {
        self.grace_sec.store(sec, Ordering::Release);
    }

    pub fn player_state(&self) -> CastPlayerState {
        self.player.lock().unwrap().state()
    }

    pub fn senders(&self) -> usize {
        self.inner.lock().unwrap().senders
    }

    pub fn cast_driven(&self) -> bool {
        self.inner.lock().unwrap().cast_driven
    }

    pub fn list_id(&self) -> String {
        self.inner.lock().unwrap().list_id.clone()
    }

    pub fn tracks(&self) -> Vec<Track> {
        self.inner.lock().unwrap().tracks.clone()
    }

    /// Активна ли Lounge-сессия с подключённым отправителем.
    pub fn active(&self) -> bool {
        self.ready.load(Ordering::Acquire) && self.senders() > 0
    }

    /// Пауза/остановка была вызвана `source.preempt` (голос/звонок/другой источник).
    pub fn preempted(&self) -> bool {
        self.preempted.load(Ordering::Acquire)
    }

    pub(crate) fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::Release);
    }

    pub(crate) fn set_outbox(&self, outbox: OutboxFn) {
        *self.outbox.lock().unwrap() = outbox;
    }

    pub(crate) fn set_volume_port(&self, get: GetVolumeFn, set: SetVolumeFn) {
        *self.get_volume.lock().unwrap() = get;
        *self.set_volume.lock().unwrap() = set;
    }

    pub(crate) fn reset_for_start(&self) {
        self.cancel_grace();
        self.command_gen.fetch_add(1, Ordering::AcqRel);
        self.ready.store(false, Ordering::Release);
        self.preempted.store(false, Ordering::Release);
        {
            let mut inner = self.inner.lock().unwrap();
            inner.senders = 0;
            inner.cast_driven = false;
            inner.list_id.clear();
            inner.tracks.clear();
            inner.last_sig.clear();
            let now = Instant::now();
            inner.last_report = now
                .checked_sub(Duration::from_secs(60))
                .unwrap_or(now);
            inner.last_pos_ms = 0;
            inner.last_pos_at = now;
        }
        *self.volume_push.lock().unwrap() = None;
        self.state.set_senders(0);
    }

    pub(crate) fn on_session_end(&self) {
        self.ready.store(false, Ordering::Release);
        self.cancel_grace();
        let mut inner = self.inner.lock().unwrap();
        inner.senders = 0;
        drop(inner);
        self.state.set_senders(0);
    }

    pub(crate) fn reset_after_stop(&self) {
        self.on_session_end();
        self.command_gen.fetch_add(1, Ordering::AcqRel);
        self.preempted.store(false, Ordering::Release);
        let mut inner = self.inner.lock().unwrap();
        inner.cast_driven = false;
        inner.list_id.clear();
        inner.tracks.clear();
        inner.last_sig.clear();
    }

    fn player(&self) -> Arc<dyn CastPlayer> {
        self.player.lock().unwrap().clone()
    }

    fn send_all(&self, msgs: Vec<CastOut>) {
        if msgs.is_empty() {
            return;
        }
        let outbox = self.outbox.lock().unwrap().clone();
        outbox(msgs);
    }

    fn send(&self, msg: CastOut) {
        self.send_all(vec![msg]);
    }

    fn cancel_grace(&self) -> bool {
        let mut inner = self.inner.lock().unwrap();
        if let Some(handle) = inner.grace_handle.take() {
            handle.abort();
            inner.grace_gen = inner.grace_gen.wrapping_add(1);
            log::debug!("YouTube cast: grace cancelled");
            true
        } else {
            false
        }
    }

    fn arm_grace(&self, sec: u64) {
        if sec == 0 {
            log::debug!("YouTube cast: grace disabled");
            return;
        }
        let player = self.player();
        let mut inner = self.inner.lock().unwrap();
        if let Some(previous) = inner.grace_handle.take() {
            previous.abort();
        }
        inner.grace_gen = inner.grace_gen.wrapping_add(1);
        let generation = inner.grace_gen;
        let inner_task = self.inner.clone();
        let player_task = player.clone();
        let join = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(sec)).await;
            let fire = {
                let mut guard = inner_task.lock().unwrap();
                if guard.grace_gen == generation && guard.senders == 0 && guard.cast_driven {
                    guard.grace_handle = None;
                    true
                } else {
                    false
                }
            };
            if !fire {
                return;
            }
            let state = player_task.state();
            if !matches!(
                state.phase,
                CastPhase::Playing | CastPhase::Buffering | CastPhase::Loading
            ) {
                return;
            }
            match player_task.pause().await {
                Ok(()) => log::info!("cast: grace pause"),
                Err(error) => log::debug!(
                    "YouTube cast: grace pause failed: {}",
                    sanitize_text(&error, 80)
                ),
            }
        });
        inner.grace_handle = Some(join.abort_handle());
    }

    fn spawn_op<F>(&self, label: &'static str, make: F)
    where
        F: FnOnce(Arc<dyn CastPlayer>) -> PlayerFuture + Send + 'static,
    {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            log::debug!("YouTube cast: player {label}: нет tokio runtime");
            return;
        };
        let generation = self.command_gen.load(Ordering::Acquire);
        let op = QueuedOp {
            generation,
            label,
            player: self.player(),
            make: Box::new(make),
        };
        let mut guard = self.command_tx.lock().unwrap();
        if let Some(tx) = guard.as_ref().filter(|tx| !tx.is_closed()) {
            let _ = tx.send(op);
            return;
        }
        let (tx, mut rx) = mpsc::unbounded_channel::<QueuedOp>();
        let command_gen = self.command_gen.clone();
        handle.spawn(async move {
            while let Some(op) = rx.recv().await {
                if op.generation != command_gen.load(Ordering::Acquire) {
                    continue;
                }
                let QueuedOp {
                    label,
                    player,
                    make,
                    ..
                } = op;
                if let Err(error) = make(player).await {
                    log::debug!(
                        "YouTube cast: player {label}: {}",
                        sanitize_text(&error, 80)
                    );
                }
            }
        });
        let _ = tx.send(op);
        *guard = Some(tx);
    }

    /// Локальное управление (голос/панель/обычный YouTube): отменяет grace и
    /// снимает признак cast-driven.
    pub fn on_local_command(&self) {
        self.cancel_grace();
        self.preempted.store(false, Ordering::Release);
        self.inner.lock().unwrap().cast_driven = false;
    }

    /// Пауза по source.preempt: cast_driven не сбрасываем, чтобы
    /// источник остался зарегистрирован как paused и возобновился после голоса/звонка.
    pub async fn pause_for_preempt(&self) {
        self.cancel_grace();
        self.preempted.store(true, Ordering::Release);
        let player = self.player();
        if let Err(error) = player.pause().await {
            log::debug!(
                "YouTube cast: preempt pause: {}",
                sanitize_text(&error, 80)
            );
        }
    }

    /// Стоп по source.preempt.
    pub async fn stop_for_preempt(&self) {
        self.on_local_command();
        {
            let mut inner = self.inner.lock().unwrap();
            inner.list_id.clear();
            inner.tracks.clear();
        }
        let player = self.player();
        if let Err(error) = player.stop().await {
            log::debug!("YouTube cast: preempt stop: {}", sanitize_text(&error, 80));
        }
    }

    /// Отправить onVolumeChanged подключённым отправителям (throttle ~300 мс).
    pub fn notify_volume(&self, percent: u8, muted: bool) {
        if !self.active() {
            return;
        }
        let now = Instant::now();
        {
            let mut last = self.volume_push.lock().unwrap();
            if let Some(previous) = *last
                && now.saturating_duration_since(previous) < VOLUME_PUSH_THROTTLE
            {
                return;
            }
            *last = Some(now);
        }
        self.send(volume_out(percent, muted));
    }

    /// Один worker latest-wins: быстрый слайдер коалесцируется в последнее
    /// значение, `system.volume.set` идут упорядоченно (без задачи на сообщение).
    fn request_set_volume(&self, percent: u8) {
        *self.volume_latest.lock().unwrap() = Some(percent);
        if self.volume_busy.swap(true, Ordering::AcqRel) {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            self.volume_busy.store(false, Ordering::Release);
            return;
        };
        let latest = self.volume_latest.clone();
        let busy = self.volume_busy.clone();
        let set = self.set_volume.lock().unwrap().clone();
        let inner = self.inner.clone();
        let outbox = self.outbox.lock().unwrap().clone();
        handle.spawn(async move {
            loop {
                let next = latest.lock().unwrap().take();
                match next {
                    Some(percent) => {
                        match set(percent).await {
                            Ok((applied, muted)) => {
                                if inner.lock().unwrap().senders > 0 {
                                    outbox(vec![volume_out(applied, muted)]);
                                }
                            }
                            Err(error) => {
                                log::debug!(
                                    "YouTube cast: setVolume failed: {}",
                                    sanitize_text(&error, 80)
                                );
                            }
                        }
                    }
                    None => {
                        busy.store(false, Ordering::Release);
                        if latest.lock().unwrap().is_some()
                            && !busy.swap(true, Ordering::AcqRel)
                        {
                            continue;
                        }
                        break;
                    }
                }
            }
        });
    }

    async fn volume_message(&self) -> CastOut {
        let get = self.get_volume.lock().unwrap().clone();
        match get().await {
            Ok((percent, muted)) => volume_out(percent, muted),
            Err(error) => {
                log::debug!(
                    "YouTube cast: volume unavailable: {}",
                    sanitize_text(&error, 80)
                );
                volume_out(0, false)
            }
        }
    }

    fn now_playing_out(&self, state: &CastPlayerState) -> Option<CastOut> {
        let status = cast_status_code(state);
        if status == -1 {
            return None;
        }
        let dur = duration_secs(state).to_string();
        let mut out = CastOut::new("nowPlaying")
            .field("videoId", state.track_id.clone())
            .field("currentTime", format!("{:.3}", state.pos))
            .field("duration", dur.clone())
            .field("state", status.to_string())
            .field("cpn", CPN)
            .field("loadedTime", dur.clone())
            .field("seekableStartTime", "0")
            .field("seekableEndTime", dur);
        let (list_id, tracks) = {
            let inner = self.inner.lock().unwrap();
            (inner.list_id.clone(), inner.tracks.clone())
        };
        if !list_id.is_empty() {
            let index = tracks
                .iter()
                .position(|track| track.id == state.track_id)
                .or(state.index)
                .unwrap_or(state.played_len);
            out = out
                .field("listId", list_id)
                .field("currentIndex", index.to_string());
        }
        Some(out)
    }

    pub(crate) async fn handle(&self, msg: CastMessage) {
        if msg.name != "noop" {
            log::debug!("YouTube cast: <- {}", sanitize_text(&msg.name, 40));
        }
        if msg.name != "remoteDisconnected" {
            self.cancel_grace();
        }
        let payload = msg.payload.as_ref();
        match msg.name.as_str() {
            "noop" => {}
            "loungeStatus" => {
                let devices = payload_str(payload, "devices");
                let parsed: Vec<serde_json::Value> =
                    serde_json::from_str(&devices).unwrap_or_default();
                let count = parsed
                    .iter()
                    .filter(|device| device["type"].as_str() == Some("REMOTE_CONTROL"))
                    .count();
                {
                    let mut inner = self.inner.lock().unwrap();
                    inner.senders = count;
                    inner.last_sig.clear();
                }
                self.state.set_senders(count);
                let state = self.player().state();
                let mut batch = vec![nav_info(&state)];
                if let Some(now) = self.now_playing_out(&state) {
                    batch.push(now);
                }
                batch.push(state_change(&state));
                batch.push(
                    CastOut::new("onAutoplayModeChanged").field("autoplayMode", "UNSUPPORTED"),
                );
                batch.push(self.volume_message().await);
                self.send_all(batch);
            }
            "remoteConnected" => {
                let senders = {
                    let mut inner = self.inner.lock().unwrap();
                    inner.senders = inner.senders.saturating_add(1);
                    inner.last_sig.clear();
                    inner.senders
                };
                self.state.set_senders(senders);
                let state = self.player().state();
                let mut batch = vec![nav_info(&state)];
                if let Some(now) = self.now_playing_out(&state) {
                    batch.push(now);
                }
                batch.push(state_change(&state));
                batch.push(self.volume_message().await);
                self.send_all(batch);
            }
            "remoteDisconnected" => {
                let (senders, driven) = {
                    let mut inner = self.inner.lock().unwrap();
                    inner.senders = inner.senders.saturating_sub(1);
                    (inner.senders, inner.cast_driven)
                };
                self.state.set_senders(senders);
                let state = self.player().state();
                let playing = matches!(
                    state.phase,
                    CastPhase::Playing | CastPhase::Buffering | CastPhase::Loading
                );
                if senders == 0 && driven && playing {
                    let sec = self.grace_sec.load(Ordering::Acquire);
                    if sec == 0 {
                        log::debug!("YouTube cast: grace disabled");
                    } else {
                        self.arm_grace(sec);
                    }
                }
            }
            "getNowPlaying" => {
                let state = self.player().state();
                if let Some(now) = self.now_playing_out(&state) {
                    self.send(now);
                }
            }
            "getVolume" => {
                let volume = self.volume_message().await;
                self.send(volume);
            }
            "setVolume" => {
                if let Some(volume) = payload_i64(payload, "volume") {
                    let percent = volume.clamp(0, 100) as u8;
                    self.request_set_volume(percent);
                } else {
                    log::debug!("YouTube cast: invalid setVolume payload");
                }
            }
            "setAutoplayMode" => {
                self.send(
                    CastOut::new("onAutoplayModeChanged").field("autoplayMode", "UNSUPPORTED"),
                );
            }
            "setPlaylist" | "updatePlaylist" => {
                self.preempted.store(false, Ordering::Release);
                self.inner.lock().unwrap().cast_driven = true;
                self.load_playlist(&msg.name, payload).await;
            }
            "play" => {
                self.preempted.store(false, Ordering::Release);
                self.inner.lock().unwrap().cast_driven = true;
                self.spawn_op("resume", |player| player.resume());
            }
            "pause" => {
                self.preempted.store(false, Ordering::Release);
                self.inner.lock().unwrap().cast_driven = true;
                self.spawn_op("pause", |player| player.pause());
            }
            "stopVideo" => {
                self.preempted.store(false, Ordering::Release);
                {
                    let mut inner = self.inner.lock().unwrap();
                    inner.list_id.clear();
                    inner.cast_driven = false;
                }
                self.spawn_op("stop", |player| player.stop());
            }
            "next" => {
                self.preempted.store(false, Ordering::Release);
                self.inner.lock().unwrap().cast_driven = true;
                self.spawn_op("next", |player| player.next());
            }
            "previous" => {
                self.preempted.store(false, Ordering::Release);
                self.inner.lock().unwrap().cast_driven = true;
                self.spawn_op("prev", |player| player.prev());
            }
            "seekTo" => {
                if let Some(new_time) = payload_f64(payload, "newTime")
                    .filter(|value| value.is_finite() && (0.0..=7200.0).contains(value))
                {
                    let ms = (new_time * 1000.0) as i64;
                    let state = self.player().state();
                    let ack = state_change(&state)
                        .set("state", "3")
                        .set("currentTime", format!("{new_time:.3}"));
                    {
                        let mut inner = self.inner.lock().unwrap();
                        inner.last_sig.clear();
                        inner.cast_driven = true;
                        inner.last_pos_ms = ms;
                        inner.last_pos_at = Instant::now();
                    }
                    self.preempted.store(false, Ordering::Release);
                    self.send(ack);
                    self.spawn_op("seek", move |player| player.seek(new_time));
                }
            }
            _ => {}
        }
    }

    async fn load_playlist(&self, name: &str, payload: Option<&serde_json::Value>) {
        let list_id = payload_str(payload, "listId");
        let valid_list = !list_id.is_empty()
            && list_id.len() <= 128
            && !list_id.chars().any(char::is_control);
        let mut ids = Vec::new();
        for id in payload_str(payload, "videoIds").split(',') {
            let id = id.trim();
            if valid_id(id) && ids.len() < 100 {
                ids.push(id.to_string());
            }
        }
        if !valid_list || ids.is_empty() {
            if name == "updatePlaylist" {
                self.inner.lock().unwrap().list_id.clear();
            }
            return;
        }
        let raw: Vec<Track> = ids
            .into_iter()
            .map(|id| Track {
                id,
                title: String::new(),
                author: String::new(),
            })
            .collect();
        let tracks = self.player().enrich_tracks(raw).await;
        {
            let mut inner = self.inner.lock().unwrap();
            inner.list_id = list_id;
            inner.last_sig.clear();
            inner.tracks = tracks.clone();
        }
        if name == "updatePlaylist" {
            let player = self.player();
            if let Err(error) = player.update_queue(tracks).await {
                log::debug!(
                    "YouTube cast: update queue: {}",
                    sanitize_text(&error, 80)
                );
            }
            return;
        }
        let mut index = payload_i64(payload, "currentIndex").unwrap_or(0);
        let want = payload_str(payload, "videoId");
        if !want.is_empty()
            && (index < 0
                || index as usize >= tracks.len()
                || tracks[index as usize].id != want)
        {
            if let Some(position) = tracks.iter().position(|track| track.id == want) {
                index = position as i64;
            }
        }
        if index < 0 || index as usize >= tracks.len() {
            index = 0;
        }
        let index = index as usize;
        let current = self.player().state();
        let same_track = matches!(
            current.phase,
            CastPhase::Playing | CastPhase::Paused | CastPhase::Buffering | CastPhase::Loading
        ) && current.track_id == tracks[index].id;
        if same_track {
            let player = self.player();
            if let Err(error) = player.update_queue(tracks).await {
                log::debug!(
                    "YouTube cast: update queue: {}",
                    sanitize_text(&error, 80)
                );
            }
            return;
        }
        let offset = payload_f64(payload, "currentTime")
            .filter(|value| value.is_finite() && (1.0..=7200.0).contains(value))
            .unwrap_or(0.0);
        self.spawn_op("play", move |player| player.play(tracks, index, offset));
    }

    /// Цикл отчётов: раз в `interval` сверяет состояние плеера и шлёт
    /// nowPlaying/onStateChange/onHasPreviousNextChanged при изменениях.
    pub(crate) async fn report_loop(
        self: &Arc<Self>,
        interval: Duration,
        mut stop: watch::Receiver<bool>,
    ) {
        loop {
            tokio::select! {
                _ = super::wait_stop(&mut stop) => return,
                _ = tokio::time::sleep(interval) => {}
            }
            if !self.active() {
                continue;
            }
            let state = self.player().state();
            let current = if cast_status_code(&state) != -1 {
                state.track_id.clone()
            } else {
                String::new()
            };
            let signature = format!(
                "{:?}|{}|{}|{}",
                state.phase,
                current,
                state.index.unwrap_or(usize::MAX),
                state.queue_len
            );
            let now = Instant::now();
            let (changed, periodic) = {
                let mut inner = self.inner.lock().unwrap();
                let mut changed = signature != inner.last_sig;
                let pos_ms = (state.pos * 1000.0) as i64;
                let expected = inner.last_pos_ms
                    + if state.phase == CastPhase::Playing {
                        now.saturating_duration_since(inner.last_pos_at).as_millis() as i64
                    } else {
                        0
                    };
                if (pos_ms - expected).abs() > 3000 {
                    changed = true;
                }
                inner.last_pos_ms = pos_ms;
                inner.last_pos_at = now;
                let periodic = state.phase == CastPhase::Playing
                    && now.saturating_duration_since(inner.last_report) > Duration::from_secs(15);
                if changed || periodic {
                    inner.last_sig = signature;
                    inner.last_report = now;
                }
                (changed, periodic)
            };
            if changed {
                let mut batch = Vec::new();
                if let Some(now_playing) = self.now_playing_out(&state) {
                    batch.push(now_playing);
                }
                batch.push(state_change(&state));
                batch.push(nav_info(&state));
                self.send_all(batch);
            } else if periodic {
                self.send(state_change(&state));
            }
        }
    }
}
