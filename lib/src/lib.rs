mod account;
mod cast;
mod media;
mod player_script;
mod remote;
mod uncensored;
pub mod sponsorblock;
pub use cast::{CAST_SOURCE_CAPABILITIES, CAST_SOURCE_ID, CAST_SOURCE_KIND, CAST_VOLUME_ORIGIN, CastConfig, CastManager, CastPhase, CastPlayer, CastPlayerState, CastSession, CastState, CastStore, GetVolumeFn, PairingFn, SetVolumeFn};
use cast::{CastPhase as PlayerPhase, CastPlayerState as PlayerState};

use account::{Account, COOKIES};
use base64::{Engine, engine::general_purpose::STANDARD};
use flate2::{Compression, read::GzDecoder, write::GzEncoder};
use jarvis_home_common::{Host, load, normal, random, save, text};
use remote::{
    Playlist, Remote, SearchFilter, SearchItem, SearchPage, Stream, Track,
    normalize_playlist_id, playlist_id_from_url, valid_id, video_id,
};
use reqwest::header::HeaderMap;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    io::{Read, Write},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU32, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    sync::{Mutex as AsyncMutex, Notify, OnceCell, oneshot},
    task::JoinHandle,
};

const HISTORY: &str = "youtube-progress.json";
const LIKED_CACHE_FILE: &str = "liked-cache.json.gz";
const LIBRARY_CACHE_TTL: Duration = Duration::from_secs(300);
// Per-page timeout for chunked/background playlist pagination.
const PAGE_FETCH_TIMEOUT: Duration = Duration::from_secs(20);
const MAX_CONTINUATION_PAGES: usize = 200;
const CAST_META_CAP: usize = 512;
const CAST_TITLE_MAX: usize = 512;
const CAST_AUTHOR_MAX: usize = 256;
const CAST_EMBED_CONCURRENCY: usize = 6;
const CAST_EMBED_MAX: usize = 60;
const CAST_EMBED_BUDGET: Duration = Duration::from_millis(1500);

#[derive(Clone, Copy, PartialEq, Eq, Default, Debug)]
enum SyncState {
    #[default]
    Idle,
    Growing,
    Refreshing,
}

fn merge_tracks_front(head: Vec<Track>, existing: &[Track]) -> Vec<Track> {
    let mut out = Vec::with_capacity(head.len() + existing.len());
    let mut seen = HashSet::with_capacity(head.len() + existing.len());
    for t in head {
        if seen.insert(t.id.clone()) {
            out.push(t);
        }
    }
    for t in existing {
        if seen.insert(t.id.clone()) {
            out.push(t.clone());
        }
    }
    out
}

fn reported_total(len: usize, sync: SyncState) -> usize {
    if sync == SyncState::Growing {
        len.saturating_add(1)
    } else {
        len
    }
}

#[derive(Default)]
struct LibraryCache {
    liked: Option<(Instant, Vec<Track>)>,
    liked_gen: u64,
    liked_sync: SyncState,
    liked_follow_gen: Option<u64>,
    playlists: Option<(Instant, Vec<Playlist>)>,
    items: BTreeMap<String, (Instant, Vec<Track>)>,
    playlist_gen: BTreeMap<String, u64>,
    playlist_sync: BTreeMap<String, SyncState>,
}

impl LibraryCache {
    fn clear(&mut self) {
        self.liked = None;
        self.liked_gen = self.liked_gen.wrapping_add(1);
        self.liked_sync = SyncState::Idle;
        self.liked_follow_gen = None;
        self.playlists = None;
        self.items.clear();
        self.playlist_gen.clear();
        self.playlist_sync.clear();
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Saved {
    track: Track,
    pos: f64,
    dur: f64,
    updated: String,
    complete: bool,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Phase {
    #[default]
    Idle,
    Loading,
    Buffering,
    Playing,
    Paused,
}

struct ShortsSearch {
    query: String,
    cursor: String,
    seen_tracks: HashSet<String>,
    seen_cursors: HashSet<String>,
}

impl ShortsSearch {
    fn add_page(&mut self, page: &Value, queue: &mut VecDeque<Track>) {
        self.seen_cursors.insert(std::mem::take(&mut self.cursor));
        let next = page["continuation"].as_str().unwrap_or_default();
        if next.len() <= 8192 && !self.seen_cursors.contains(next) {
            self.cursor = next.to_owned();
        }
        for item in page["items"].as_array().into_iter().flatten() {
            if item["is_short"] == true
                && let Ok(track) = serde_json::from_value::<Track>(item.clone())
                && valid_id(&track.id)
                && self.seen_tracks.insert(track.id.clone())
            {
                queue.push_back(track);
            }
        }
    }
}

#[derive(Default)]
struct State {
    phase: Phase,
    generation: u64,
    track: Track,
    pos: f64,
    stream: Option<Stream>,
    replacement_original: Option<(Track, Stream)>,
    queue: VecDeque<Track>,
    original_order: Vec<String>,
    related: VecDeque<Track>,
    history: BTreeMap<String, Saved>,
    liked_ids: HashSet<String>,
    liked_loaded: bool,
    saved: Option<Instant>,
    proposal: Option<(Instant, VecDeque<Track>)>,
    personal: bool,
    repeat: bool,
    repeat_all: bool,
    playlist: bool,
    shorts: Option<ShortsSearch>,
    paused_seek: bool,
    played: VecDeque<Track>,
    back: Vec<Track>,
    forward: Vec<Track>,
    error: String,
    task: Option<JoinHandle<()>>,
}

impl State {
    // Append only. The user can move or remove tracks while a mix is loading.
    fn append_related(&mut self, items: Vec<Track>, seen: &mut HashSet<String>) -> usize {
        seen.insert(self.track.id.clone());
        seen.extend(self.queue.iter().chain(&self.related).map(|t| t.id.clone()));
        let before = self.related.len();
        for t in items {
            if self.queue.len() + self.related.len() >= 50 { break; }
            if !self.history.contains_key(&t.id) && seen.insert(t.id.clone()) {
                self.related.push_back(t);
            }
        }
        self.related.len() - before
    }

    fn repeat_mode(&self) -> &'static str {
        if self.repeat { "one" } else if self.repeat_all { "all" } else { "off" }
    }

    fn set_repeat(&mut self, args: &Value) {
        self.repeat_all = args["mode"] == "all";
        self.repeat = match args["mode"].as_str() {
            Some(mode) => mode == "one",
            None => args["on"].as_bool().unwrap_or(!self.repeat),
        };
        // A temporary loop must not turn a radio session into a finite playlist.
        if !self.repeat_all && !self.playlist {
            self.played.clear();
        }
    }

    fn remember_current(&mut self) {
        if !self.track.id.is_empty() && (self.playlist || self.repeat_all || !self.queue.is_empty()) {
            self.played.push_back(self.track.clone());
        }
    }

    fn push_back(&mut self) {
        if !self.track.id.is_empty() && !self.back.last().is_some_and(|t| t.id == self.track.id) {
            self.back.push(self.track.clone());
            if self.back.len() > 50 {
                self.back.remove(0);
            }
        }
    }

    fn remember_previous(&mut self) {
        self.push_back();
        self.forward.clear();
    }

    fn step_back(&mut self) -> Option<Track> {
        let previous = self.back.pop()?;
        if !self.track.id.is_empty() && !self.forward.last().is_some_and(|t| t.id == self.track.id) {
            self.forward.push(self.track.clone());
            if self.forward.len() > 50 {
                self.forward.remove(0);
            }
        }
        Some(previous)
    }

    /// Старая панель для YouTube присылала «назад» как play_id предыдущего трека.
    fn step_back_to(&mut self, id: &str) -> Option<Track> {
        if self.back.last().is_some_and(|t| t.id == id) {
            self.step_back()
        } else {
            None
        }
    }

    fn step_forward(&mut self) -> Option<Track> {
        let next = self.forward.pop()?;
        self.push_back();
        Some(next)
    }

    fn advance_queue(&mut self) -> Option<Track> {
        if let Some(next) = self.step_forward() {
            return Some(next);
        }
        if self.queue.is_empty() && !self.repeat_all {
            return None;
        }
        self.remember_previous();
        self.remember_current();
        if self.queue.is_empty() {
            if !self.playlist && !self.related.is_empty() {
                return self.related.pop_front();
            }
            self.queue = std::mem::take(&mut self.played);
        }
        self.queue.pop_front()
    }

    fn set_shuffle(&mut self, on: bool, radio: bool) -> Result<(), &'static str> {
        if self.phase == Phase::Idle {
            return Err("Сейчас нет активной очереди");
        }
        if !on {
            let original_order = std::mem::take(&mut self.original_order);
            if !original_order.is_empty() {
                // Repeated IDs occupy separate slots. Never recreate a skipped item.
                let mut ordered = VecDeque::with_capacity(self.queue.len());
                for id in original_order {
                    if let Some(i) = self.queue.iter().position(|track| track.id == id) {
                        ordered.push_back(self.queue.remove(i).unwrap());
                    }
                }
                ordered.append(&mut self.queue);
                self.queue = ordered;
            }
            return Ok(());
        }
        let include_related = radio && !self.playlist;
        let count = self.forward.len() + self.queue.len()
            + if include_related { self.related.len() } else { 0 };
        if count < 2 {
            return Err("Для перемешивания нужны хотя бы два предстоящих трека");
        }
        if self.original_order.is_empty() {
            self.original_order = self.forward.iter().rev()
                .chain(&self.queue)
                .chain(self.related.iter().filter(|_| include_related))
                .map(|track| track.id.clone())
                .collect();
        }
        self.queue.extend(self.forward.drain(..).rev());
        if include_related {
            self.queue.append(&mut self.related);
        }
        shuffle_tracks(self.queue.make_contiguous());
        Ok(())
    }

    // Indices refer to the displayed prefix of the queue, followed by radio picks.
    fn edit_queue(&mut self, op: &str, args: &Value, radio: bool) -> Result<Track, String> {
        let changed = "Очередь уже изменилась";
        let index = |field: &str| args[field].as_u64().and_then(|v| usize::try_from(v).ok()).ok_or(changed);
        let from = index("index")?;
        let to = if op == "queue_move" { index("to")? } else { from };
        let get = |i| self.queue.get(i).or_else(|| {
            if radio { self.related.get(i.checked_sub(self.queue.len())?) } else { None }
        });
        let item = get(from).ok_or(changed)?;
        if args["expected"].as_str().is_some_and(|id| id != item.id)
            || (op == "queue_move" && args["target"].as_str() != Some(&get(to).ok_or(changed)?.id))
        {
            return Err(changed.into());
        }
        let count = self.queue.len();
        let item = if from < count {
            self.queue.remove(from).unwrap()
        } else {
            self.related.remove(from - count).unwrap()
        };
        if op == "queue_move" {
            if from >= count && to >= count {
                self.related.insert(to - count, item.clone());
            } else {
                // A manual move across the boundary pins the chosen order.
                while self.queue.len() < to {
                    self.queue.push_back(self.related.pop_front().unwrap());
                }
                self.queue.insert(to, item.clone());
            }
        }
        Ok(item)
    }

    fn playing(&self) -> bool {
        matches!(self.phase, Phase::Playing | Phase::Buffering)
    }
    fn dur(&self) -> f64 {
        self.stream.as_ref().map_or(0.0, |v| v.duration)
    }
    fn proposals(&self) -> bool {
        self.proposal
            .as_ref()
            .is_some_and(|(until, tracks)| Instant::now() < *until && !tracks.is_empty())
    }
    fn censor_target(&self) -> &str {
        self.replacement_original.as_ref().map_or(&self.track.id, |(track, _)| &track.id)
    }
    fn current(&self) -> Value {
        let active = self.phase != Phase::Idle;
        let status = match self.phase {
            Phase::Idle if !self.error.is_empty() => self.error.clone(),
            Phase::Idle => "Сейчас ничего не играет".into(),
            Phase::Loading => "Загружаю YouTube".into(),
            Phase::Paused => format!("На паузе «{}»", self.track.title),
            Phase::Playing | Phase::Buffering => format!("Играет «{}»", self.track.title),
        };
        json!({
            "playing":self.playing(), "active":active, "paused":self.phase==Phase::Paused,
            "proposal":self.proposals(), "personal_search":self.personal, "repeat":self.repeat,
            "cur":self.track, "pos":(self.pos*10.0).round()/10.0, "status":status
        })
    }
    fn snapshot(&self, radio: bool) -> Value {
        let active = self.phase != Phase::Idle;
        let next: Vec<_> = self
            .forward
            .iter()
            .rev()
            .chain(self.queue.iter())
            .chain(self.related.iter().filter(|_| radio))
            .take(50)
            .collect();
        let mut history: Vec<_> = self.history.values().collect();
        history.sort_by_key(|entry| std::cmp::Reverse(&entry.updated));
        let history: Vec<_> = history
            .iter()
            .take(30)
            .map(|entry| {
                let mut item = json!(entry.track);
                if let Some(obj) = item.as_object_mut()
                    && !entry.updated.is_empty()
                {
                    obj.insert("Updated".into(), json!(entry.updated));
                }
                item
            })
            .collect();
        let liked = active && self.liked_ids.contains(&self.track.id);
        let liked_ids: Vec<_> = self.liked_ids.iter().cloned().collect();
        let can_next = !self.forward.is_empty() || !self.queue.is_empty() || self.repeat || self.repeat_all
            || (radio && !self.track.id.is_empty()) || !self.playlist;
        json!({
            "source":"youtube", "playing":self.playing(), "paused":self.phase==Phase::Paused,
            "loading":matches!(self.phase, Phase::Loading | Phase::Buffering), "track":if active{self.track.clone()}else{Track::default()},
            "pos":if active{self.pos}else{0.0}, "dur":if active{self.dur()}else{0.0},
            "client":self.stream.as_ref().map_or("",|v|v.client), "next":next, "queue":self.queue.len(),
            "radio":radio, "can_reorder":true, "can_prev":!self.back.is_empty(), "can_next":can_next,
            "repeat_mode":self.repeat_mode(), "repeat":self.repeat, "liked":liked, "liked_ids":liked_ids, "history":history, "error":self.error
        })
    }
}

pub struct Youtube {
    host: Arc<Host>,
    account: Arc<Account>,
    remote: Arc<Remote>,
    cast: Arc<CastManager>,
    uncensored: uncensored::Uncensored,
    sponsorblock: Arc<sponsorblock::SponsorBlock>,
    state: Mutex<State>,
    cast_meta: Mutex<HashMap<String, (String, String)>>,
    ready: OnceCell<()>,
    request: AsyncMutex<()>,
    shorts_refill: AsyncMutex<()>,
    library_cache: AsyncMutex<LibraryCache>,
    liked_init_lock: AsyncMutex<()>,
    playlist_init_lock: AsyncMutex<()>,
    liked_notify: Arc<Notify>,
    playlist_notify: Arc<Notify>,
    save_lock: Arc<AsyncMutex<()>>,
    wake: Notify,
    closed: AtomicBool,
    gain: AtomicU32,
    music_first: AtomicBool,
    uncensored_enabled: AtomicBool,
}

impl Youtube {
    pub fn new(host: Host) -> Self {
        let cast = CastManager::new_with_services(host.data.clone(), host.services.clone());
        let host = Arc::new(host);
        Self {
            remote: Arc::new(Remote::new(host.clone())),
            cast,
            uncensored: uncensored::Uncensored::new(&host.data),
            account: Arc::new(Account::new(host.clone())),
            sponsorblock: Arc::new(sponsorblock::SponsorBlock::new(
                host.clone(),
                sponsorblock::Config { enabled: false, ..Default::default() },
            )),
            host,
            state: Mutex::default(),
            cast_meta: Mutex::default(),
            ready: OnceCell::default(),
            request: AsyncMutex::default(),
            shorts_refill: AsyncMutex::default(),
            library_cache: AsyncMutex::default(),
            liked_init_lock: AsyncMutex::default(),
            playlist_init_lock: AsyncMutex::default(),
            liked_notify: Arc::new(Notify::new()),
            playlist_notify: Arc::new(Notify::new()),
            save_lock: Arc::new(AsyncMutex::default()),
            wake: Notify::new(),
            closed: AtomicBool::new(false),
            gain: AtomicU32::new(0.475f32.to_bits()),
            music_first: AtomicBool::new(false),
            uncensored_enabled: AtomicBool::new(false),
        }
    }

    pub fn configure(&self, settings: &serde_json::Map<String, Value>) {
        self.sponsorblock.configure(settings);
        self.music_first.store(settings.get("music_first").and_then(Value::as_bool).unwrap_or(false), Ordering::Release);
        self.uncensored_enabled.store(settings.get("uncensored_enabled").and_then(Value::as_bool).unwrap_or(false), Ordering::Release);
        self.cast.configure(CastConfig::from_settings(settings));
    }

    async fn init(&self) -> Result<(), String> {
        self.ready
            .get_or_try_init(|| async {
                let marker = self.host.data.join(".migrated");
                if !marker.is_file() {
                    for name in [COOKIES, HISTORY] {
                        let path = self.host.data.join(name);
                        if path.exists() {
                            continue;
                        }
                        match (self.host.services)("legacy".into(), json!({"name":name})).await {
                            Ok(raw) => {
                                if let Some(encoded) = raw.as_str() {
                                    save(
                                        &path,
                                        &STANDARD
                                            .decode(encoded)
                                            .map_err(|_| "Повреждены данные YouTube")?,
                                    )?;
                                }
                            }
                            Err(error) => log::debug!("YouTube: нет legacy-данных ({error})"),
                        }
                    }
                    save(&marker, b"rust\n")?;
                }
                let history_path = self.host.data.join(HISTORY);
                let history = if history_path.is_file() {
                    load(&history_path).unwrap_or_else(|e| {
                        log::warn!("YouTube: {e}");
                        Value::Null
                    })
                } else {
                    Value::Null
                };
                self.state.lock().unwrap().history =
                    serde_json::from_value(history).unwrap_or_default();
                Ok(())
            })
            .await
            .map(|_| ())
    }

    pub fn watch(self: &Arc<Self>) {
        self.cast
            .set_player(Arc::new(cast::YoutubePlayer(Arc::downgrade(self))));
        let warm_weak = Arc::downgrade(self);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(10)).await;
            if let Some(service) = warm_weak.upgrade()
                && !service.closed.load(Ordering::Acquire)
            {
                service.remote.warm_background().await;
            }
        });
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut last = Value::Null;
            loop {
                let Some(service) = weak.upgrade() else { break };
                if service.closed.load(Ordering::Acquire) {
                    break;
                }
                let (mut state, playing) = {
                    let st = service.state.lock().unwrap();
                    (st.current(), st.playing())
                };
                state["pos"] = state["pos"].as_f64().unwrap_or_default().floor().into();
                if state != last {
                    if state["playing"] == true && last["playing"] != true {
                        service.event("music.play", Value::Null).await;
                    }
                    service.event("music.state", state.clone()).await;
                    last = state;
                }
                if playing {
                    tokio::select! {
                        _ = service.wake.notified() => {}
                        _ = tokio::time::sleep(Duration::from_millis(500)) => {}
                    }
                } else {
                    tokio::select! {
                        _ = service.wake.notified() => {}
                        _ = tokio::time::sleep(Duration::from_secs(1800)) => {
                            service.remote.evict_idle(Duration::from_secs(1800)).await;
                        }
                    }
                }
            }
        });
    }

    pub fn volume(&self, input: &Value) -> Value {
        if let Some(value) = input["v"].as_f64().filter(|v| (0.0..=1.0).contains(v)) {
            self.gain.store((value as f32).to_bits(), Ordering::Relaxed);
        }
        true.into()
    }

    pub fn cast_status(&self) -> Value {
        self.cast.status()
    }

    pub fn panel_action(&self, action: &str) -> Value {
        match action {
            "status" => json!({"message": self.cast.panel_message()}),
            _ => json!({"message": "Неизвестное действие"}),
        }
    }

    /// Остановить cast-серверы (DIAL/SSDP/Lounge) и снять источник `system.source`.
    /// Плеер/воспроизведение не трогает — для плеера есть `cast_stop_playback`.
    pub async fn cast_stop(&self) {
        self.cast.stop_and_wait().await;
        self.cast.release_source_best_effort().await;
    }

    /// События ядра (`volume.changed`, `source.preempt`, `source.changed`,
    /// `net.changed`). Неизвестные методы игнорируются.
    pub async fn handle_event(&self, method: &str, params: &Value) -> Value {
        match method {
            "volume.changed" => self.cast.handle_volume_changed(params),
            "source.preempt" => self.cast.handle_preempt(params).await,
            "source.changed" => {
                let source = &params["source"];
                if source["id"].as_str() == Some(CAST_SOURCE_ID) {
                    let reason = params["reason"].as_str().unwrap_or("");
                    let preempted = source["preempted"].as_str().unwrap_or("");
                    log::debug!(
                        "YouTube cast: source.changed reason={} preempted={}",
                        cast::sanitize_text(reason, 32),
                        cast::sanitize_text(preempted, 32)
                    );
                }
            }
            "net.changed" => self.cast.handle_net_changed(params),
            _ => {}
        }
        Value::Null
    }

    pub fn cast(&self) -> Arc<CastManager> {
        self.cast.clone()
    }

    pub(crate) fn cast_player_state(&self) -> PlayerState {
        let state = self.state.lock().unwrap();
        let phase = match state.phase {
            Phase::Idle => PlayerPhase::Idle,
            Phase::Loading => PlayerPhase::Loading,
            Phase::Buffering => PlayerPhase::Buffering,
            Phase::Playing => PlayerPhase::Playing,
            Phase::Paused => PlayerPhase::Paused,
        };
        PlayerState {
            phase,
            track_id: state.track.id.clone(),
            title: state.track.title.clone(),
            author: state.track.author.clone(),
            pos: state.pos,
            dur: state.dur(),
            queue_len: state.queue.len(),
            played_len: state.played.len(),
            index: if state.phase == Phase::Idle {
                None
            } else {
                Some(state.played.len())
            },
        }
    }

    pub(crate) fn cast_play_layout(
        tracks: &[Track],
        index: usize,
    ) -> Result<(VecDeque<Track>, Track, VecDeque<Track>), String> {
        if tracks.is_empty() {
            return Err("В списке нет доступных треков".into());
        }
        if index >= tracks.len() {
            return Err("Трек не найден в списке".into());
        }
        let played: VecDeque<Track> = tracks[..index].iter().cloned().collect();
        let mut rest: Vec<Track> = tracks[index..].to_vec();
        rest.truncate(100);
        let first = rest.remove(0);
        Ok((played, first, rest.into()))
    }

    pub(crate) async fn cast_play(
        self: &Arc<Self>,
        tracks: Vec<Track>,
        index: usize,
        offset_secs: f64,
    ) -> Result<(), String> {
        let lock = self.request.lock().await;
        let (played, first, queue) = Self::cast_play_layout(&tracks, index)?;
        self.state.lock().unwrap().remember_previous();
        let (_, generation) = self.halt(false).await;
        {
            let mut state = self.state.lock().unwrap();
            if state.generation == generation {
                state.personal = false;
                state.related.clear();
                state.playlist = true;
                state.shorts = None;
                state.played = played;
                state.queue = queue;
            }
        }
        let finished = self.launch(
            generation,
            vec![first],
            offset_secs.max(0.0),
            None,
            false,
            false,
            false,
        );
        drop(lock);
        finished.await.map_err(|_| "Воспроизведение отменено".to_string())??;
        Ok(())
    }

    pub(crate) fn cast_update_queue(&self, tracks: Vec<Track>) -> Result<(), String> {
        let mut state = self.state.lock().unwrap();
        let current = state.track.id.clone();
        if let Some(index) = tracks.iter().position(|track| track.id == current) {
            state.played = tracks[..index].iter().cloned().collect();
            state.queue = tracks[index + 1..].iter().cloned().collect();
            self.wake.notify_one();
        }
        Ok(())
    }

    pub(crate) async fn cast_pause(&self) -> Result<(), String> {
        self.halt(true).await;
        Ok(())
    }

    pub(crate) async fn cast_resume(self: &Arc<Self>) -> Result<(), String> {
        self.change_position("resume", &json!({"abs": false, "delta": 0.0}))
            .await
            .map(|_| ())
    }

    pub(crate) async fn cast_stop_playback(&self) -> Result<(), String> {
        self.halt(false).await;
        Ok(())
    }

    pub(crate) async fn cast_next(self: &Arc<Self>) -> Result<(), String> {
        self.launch_query("next", &Value::Null).await.map(|_| ())
    }

    pub(crate) async fn cast_prev(self: &Arc<Self>) -> Result<(), String> {
        self.launch_query("prev", &Value::Null).await.map(|_| ())
    }

    pub(crate) async fn cast_seek(self: &Arc<Self>, secs: f64) -> Result<(), String> {
        self.change_position("seek", &json!({"abs": true, "delta": secs}))
            .await
            .map(|_| ())
    }

    fn remember_cast_meta(&self, id: &str, title: &str, author: &str) {
        let title: String = title.trim().chars().take(CAST_TITLE_MAX).collect();
        let author: String = author.trim().chars().take(CAST_AUTHOR_MAX).collect();
        if title.is_empty() || title == id {
            return;
        }
        let mut cache = self.cast_meta.lock().unwrap();
        if cache.len() >= CAST_META_CAP && !cache.contains_key(id) {
            cache.clear();
        }
        cache.insert(id.to_string(), (title, author));
    }

    /// Обогащает очередь cast метаданными: кэш → локальные данные → ограниченный oEmbed.
    pub(crate) async fn cast_enrich_tracks(
        self: &Arc<Self>,
        mut tracks: Vec<Track>,
    ) -> Vec<Track> {
        let mut pending_remote: Vec<(usize, String)> = Vec::new();
        for (index, track) in tracks.iter_mut().enumerate() {
            let id = track.id.clone();
            if !needs_title(track) && !track.author.trim().is_empty() {
                continue;
            }
            if let Some((title, author)) = self.cast_meta.lock().unwrap().get(&id).cloned() {
                apply_meta(track, &title, &author);
            }
            if needs_title(track) || track.author.trim().is_empty() {
                if let Some(known) = self.lookup_known_track(&id).await {
                    apply_meta(track, &known.title, &known.author);
                    self.remember_cast_meta(&id, &known.title, &known.author);
                }
            }
            if needs_title(track) || track.author.trim().is_empty() {
                pending_remote.push((index, id));
            }
        }
        pending_remote.truncate(CAST_EMBED_MAX);
        if !pending_remote.is_empty() {
            let mut results: Vec<(usize, Result<Track, String>)> = Vec::new();
            let remote = self.remote.clone();
            let work = async {
                let mut set = tokio::task::JoinSet::new();
                let mut pending = pending_remote.into_iter();
                loop {
                    while set.len() < CAST_EMBED_CONCURRENCY {
                        let Some((index, id)) = pending.next() else {
                            break;
                        };
                        let remote = remote.clone();
                        set.spawn(async move {
                            let result = remote.oembed(&id).await;
                            (index, result)
                        });
                    }
                    match set.join_next().await {
                        Some(Ok(item)) => results.push(item),
                        Some(Err(_)) => {}
                        None => break,
                    }
                }
            };
            let _ = tokio::time::timeout(CAST_EMBED_BUDGET, work).await;
            for (index, result) in results {
                if let Ok(meta) = result
                    && let Some(track) = tracks.get_mut(index)
                {
                    let title = meta.title.trim().to_string();
                    let author = meta.author.trim().to_string();
                    apply_meta(track, &title, &author);
                    self.remember_cast_meta(&track.id, &title, &author);
                }
            }
        }
        let mut filled = 0usize;
        for track in &mut tracks {
            if track.title.trim().is_empty() {
                track.title = track.id.clone();
            }
            if !needs_title(track) {
                filled += 1;
            }
        }
        log::debug!(
            "YouTube cast: enriched {filled}/{} queue tracks",
            tracks.len()
        );
        tracks
    }

    pub async fn stop(&self) {
        self.closed.store(true, Ordering::Release);
        self.wake.notify_one();
        self.account.close();
        self.cast.stop_and_wait().await;
        self.cast.release_source_best_effort().await;
        self.halt(false).await;
        self.emit_state().await;
        self.host.close();
    }

    async fn event(&self, method: &str, value: Value) {
        let _ = (self.host.services)(method.into(), value).await;
    }

    async fn emit_state(&self) {
        let state = self.state.lock().unwrap().current();
        self.event("music.state", state).await;
    }

    fn record_progress(&self, state: &mut State, complete: bool) -> Option<Vec<u8>> {
        if !valid_id(&state.track.id) || state.pos <= 0.0 {
            return None;
        }
        state.saved = Some(Instant::now());
        let previous = state.history.get(&state.track.id);
        if previous.is_some_and(|entry| entry.complete)
            && !complete
            && state.pos >= state.dur() - 20.0
        {
            return None;
        }
        let mut track = state.track.clone();
        if let Some(prev) = previous {
            if needs_title(&track) && !needs_title(&prev.track) {
                track.title = prev.track.title.clone();
            }
            if track.author.is_empty() && !prev.track.author.is_empty() {
                track.author = prev.track.author.clone();
            }
        }
        let entry = Saved {
            track,
            pos: state.pos,
            dur: state.dur(),
            updated: jiff::Timestamp::now().to_string(),
            complete,
        };
        state.history.insert(entry.track.id.clone(), entry);
        if state.history.len() > 100 {
            if let Some(id) = state
                .history
                .iter()
                .min_by_key(|(_, item)| &item.updated)
                .map(|(id, _)| id.clone())
            {
                state.history.remove(&id);
            }
        }
        match serde_json::to_vec(&state.history) {
            Ok(data) => Some(data),
            Err(error) => {
                log::warn!("YouTube: сохранить позицию: {error}");
                None
            }
        }
    }

    fn persist_progress_bg(self: &Arc<Self>, bytes: Vec<u8>) {
        let Ok(guard) = self.save_lock.clone().try_lock_owned() else {
            return;
        };
        let path = self.host.data.join(HISTORY);
        tokio::spawn(async move {
            let _guard = guard;
            if let Err(error) = tokio::task::spawn_blocking(move || save(&path, &bytes))
                .await
                .unwrap_or_else(|e| Err(e.to_string()))
            {
                log::warn!("YouTube: сохранить позицию: {error}");
            }
        });
    }

    async fn persist_progress_sync(&self, bytes: Vec<u8>) {
        let _guard = self.save_lock.lock().await;
        let path = self.host.data.join(HISTORY);
        if let Err(error) = tokio::task::spawn_blocking(move || save(&path, &bytes))
            .await
            .unwrap_or_else(|e| Err(e.to_string()))
        {
            log::warn!("YouTube: сохранить позицию: {error}");
        }
    }

    async fn halt(&self, pause: bool) -> (bool, u64) {
        let (active, generation, task, save_bytes) = {
            let mut state = self.state.lock().unwrap();
            let active = state.phase != Phase::Idle;
            let save_bytes = if active {
                self.record_progress(&mut state, false)
            } else {
                None
            };
            state.generation = state.generation.wrapping_add(1);
            if pause && (state.stream.is_some() || valid_id(&state.track.id)) && active {
                state.phase = Phase::Paused;
            } else {
                state.phase = Phase::Idle;
                state.stream = None;
                state.replacement_original = None;
                state.track = Track::default();
                state.pos = 0.0;
            }
            if !pause {
                state.proposal = None;
                state.paused_seek = false;
                state.error.clear();
            }
            (active, state.generation, state.task.take(), save_bytes)
        };
        self.wake.notify_one();
        if let Some(task) = task {
            task.abort();
            let _ = task.await;
        }
        if let Some(bytes) = save_bytes {
            self.persist_progress_sync(bytes).await;
        }
        (active, generation)
    }

    async fn halt_transition(self: &Arc<Self>, pos: f64) -> u64 {
        let (generation, task, save_bytes) = {
            let mut state = self.state.lock().unwrap();
            let save_bytes = if state.phase != Phase::Idle {
                self.record_progress(&mut state, false)
            } else {
                None
            };
            state.generation = state.generation.wrapping_add(1);
            state.phase = Phase::Buffering;
            state.pos = pos;
            state.error.clear();
            (state.generation, state.task.take(), save_bytes)
        };
        self.wake.notify_one();
        if let Some(task) = task {
            task.abort();
            let _ = task.await;
        }
        if let Some(bytes) = save_bytes {
            self.persist_progress_bg(bytes);
        }
        generation
    }

    async fn radio(&self) -> bool {
        self.host
            .config()
            .await
            .ok()
            .is_some_and(|config| config["radio_off"] != true)
    }

    async fn search(&self, query: &str, personal: bool) -> Result<Vec<Track>, String> {
        let query = query.trim();
        if query.len() > 2048 {
            return Err("Слишком длинный запрос".into());
        }
        if query.is_empty() {
            return Err("Что включить?".into());
        }
        if let Some(id) = video_id(query).or_else(|| valid_id(query).then(|| query.into())) {
            return Ok(vec![Track::from_id(id)]);
        }
        if self.music_first.load(Ordering::Acquire) {
            match self.remote.search_music(query).await {
                Ok(results) if !results.is_empty() => return Ok(results),
                Ok(_) => {}
                Err(error) => log::debug!("YouTube: поиск в YouTube Music не удался: {error}"),
            }
        }
        if personal {
            let headers = self.account.web_headers();
            if !headers.is_empty() {
                match self.remote.search(query, headers).await {
                    Ok(results) if !results.is_empty() => return Ok(results),
                    Ok(_) => {}
                    Err(error) => log::debug!("YouTube: персональный поиск не удался: {error}"),
                }
            }
        }
        let auth = if self.account.is_signed_in().await {
            self.auth_headers().await.unwrap_or_default()
        } else {
            HeaderMap::new()
        };
        self.remote.search(query, auth).await
    }

    async fn lookup_known_track(&self, id: &str) -> Option<Track> {
        let mut out = Track::from_id(id.to_string());
        let merge = |dst: &mut Track, src: &Track| {
            if needs_title(dst) && !needs_title(src) {
                dst.title = src.title.clone();
            }
            if dst.author.is_empty() && !src.author.is_empty() {
                dst.author = src.author.clone();
            }
        };
        {
            let state = self.state.lock().unwrap();
            if state.track.id == id {
                merge(&mut out, &state.track);
            }
            for t in state.queue.iter().chain(state.related.iter()) {
                if t.id == id {
                    merge(&mut out, t);
                }
            }
            if let Some(saved) = state.history.get(id) {
                merge(&mut out, &saved.track);
            }
        }
        if needs_title(&out) || out.author.is_empty() {
            let cache = self.library_cache.lock().await;
            if let Some((_, liked)) = &cache.liked {
                for t in liked {
                    if t.id == id {
                        merge(&mut out, t);
                    }
                }
            }
            for (_, (_, list)) in &cache.items {
                for t in list {
                    if t.id == id {
                        merge(&mut out, t);
                    }
                }
            }
        }
        (!needs_title(&out) || !out.author.is_empty()).then_some(out)
    }

    async fn resolve(&self, track: Track, prefer_tv: bool) -> Result<(Track, Stream, Option<(Track, Stream)>), String> {
        let auth = match self.account.headers(false).await {
            Ok(headers) => headers,
            Err(error) => {
                log::warn!("YouTube: не удалось получить токен аккаунта ({error}), пробую без авторизации");
                HeaderMap::new()
            }
        };
        let (mut info, stream) = if !auth.is_empty() {
            match self.remote.resolve(&track.id, auth.clone(), true).await {
                Ok(value) => value,
                Err(error) => {
                    log::warn!("YouTube: авторизованный TVHTML5 не сработал ({error}), пробую резервный путь");
                    match self.remote.resolve(&track.id, HeaderMap::new(), prefer_tv).await {
                        Ok(value) => value,
                        Err(_) => return Err(error),
                    }
                }
            }
        } else {
            self.remote.resolve(&track.id, HeaderMap::new(), prefer_tv).await?
        };
        if needs_title(&info) && !needs_title(&track) {
            info.title = track.title;
        }
        if info.author.is_empty() && !track.author.is_empty() {
            info.author = track.author;
        }
        if needs_title(&info) || info.author.is_empty() {
            if let Some(known) = self.lookup_known_track(&info.id).await {
                if needs_title(&info) && !needs_title(&known) {
                    info.title = known.title;
                }
                if info.author.is_empty() && !known.author.is_empty() {
                    info.author = known.author;
                }
            }
        }
        if (needs_title(&info) || info.author.is_empty())
            && let Ok(meta) = self.remote.oembed(&info.id).await
        {
            if needs_title(&info) && !needs_title(&meta) {
                info.title = meta.title;
            }
            if info.author.is_empty() && !meta.author.is_empty() {
                info.author = meta.author;
            }
        }
        if info.title.trim().is_empty() {
            info.title = info.id.clone();
        }

        if self.uncensored_enabled.load(Ordering::Acquire)
            && let Some(replacement) = self.find_replacement(&info, stream.duration).await
        {
            match self.resolve_replacement(&info, &replacement.id, auth, prefer_tv).await {
                Ok((replacement_info, replacement_stream)) => {
                    log::info!("YouTube: заменяю цензурированную версию на {}", replacement.id);
                    return Ok((replacement_info, replacement_stream, Some((info, stream))));
                }
                Err(error) => log::debug!("YouTube: версия без цензуры недоступна, оставляю исходный трек: {error}"),
            }
        }
        Ok((info, stream, None))
    }

    async fn resolve_replacement(
        &self,
        original: &Track,
        id: &str,
        auth: HeaderMap,
        prefer_tv: bool,
    ) -> Result<(Track, Stream), String> {
        let prefer_tv = prefer_tv || !auth.is_empty();
        let (_, stream) = tokio::time::timeout(
            Duration::from_secs(8),
            self.remote.resolve(id, auth, prefer_tv),
        )
        .await
        .map_err(|_| "таймаут загрузки версии без цензуры".to_string())??;
        Ok((Track { id: id.into(), ..original.clone() }, stream))
    }

    async fn find_replacement(&self, track: &Track, duration: f64) -> Option<uncensored::Replacement> {
        self.uncensored.find(
            track,
            duration,
            async |query| self.remote.search_songs(&query, "").await,
            async |query| self.remote.search_filtered(
                &query,
                &SearchFilter { kind: "video".into(), ..Default::default() },
                HeaderMap::new(),
            ).await,
        ).await
    }

    async fn switch_replacement(
        self: &Arc<Self>,
        generation: u64,
        original_id: &str,
        mark: Option<String>,
        track: Track,
        stream: Stream,
    ) {
        let _request = self.request.lock().await;
        let (generation, pos, paused, task, save_bytes) = {
            let mut state = self.state.lock().unwrap();
            if state.generation != generation
                || self.closed.load(Ordering::Acquire)
                || state.censor_target() != original_id
                || state.track.id == track.id
                || !matches!(state.phase, Phase::Playing | Phase::Paused)
                || !self.uncensored_enabled.load(Ordering::Acquire)
                || self.uncensored.mark(original_id) != Some(mark)
            {
                return;
            }
            let Some(current_stream) = state.stream.clone() else { return };
            let save_bytes = self.record_progress(&mut state, false);
            if state.replacement_original.is_none() {
                state.replacement_original = Some((state.track.clone(), current_stream));
            }
            let paused = state.phase == Phase::Paused;
            state.generation = state.generation.wrapping_add(1);
            state.track = track.clone();
            state.stream = Some(stream.clone());
            if stream.duration > 0.0 {
                state.pos = state.pos.min((stream.duration - 0.1).max(0.0));
            }
            if !paused {
                state.phase = Phase::Buffering;
            }
            state.saved = None;
            state.error.clear();
            (state.generation, state.pos, paused, state.task.take(), save_bytes)
        };
        self.wake.notify_one();
        if let Some(task) = task {
            task.abort();
            let _ = task.await;
        }
        if let Some(bytes) = save_bytes {
            self.persist_progress_bg(bytes);
        }
        log::info!("YouTube: применяю сохранённую замену на {}", track.id);
        if !paused {
            self.launch(generation, vec![track], pos, Some(stream), true, false, false);
        }
    }

    fn launch(
        self: &Arc<Self>,
        generation: u64,
        tracks: Vec<Track>,
        start: f64,
        stream: Option<Stream>,
        keep_playing: bool,
        from_search: bool,
        manual_seek: bool,
    ) -> oneshot::Receiver<Result<Track, String>> {
        let (notify, result) = oneshot::channel();
        let mut state = self.state.lock().unwrap();
        if state.generation != generation || self.closed.load(Ordering::Acquire) {
            let _ = notify.send(Err("Воспроизведение отменено".into()));
            return result;
        }
        state.phase = if keep_playing {
            Phase::Buffering
        } else {
            Phase::Loading
        };
        state.track = tracks.first().cloned().unwrap_or_default();
        if stream.is_none() {
            state.replacement_original = None;
        }
        state.stream = stream.clone();
        state.pos = start;
        state.error.clear();
        state.saved = None;
        self.wake.notify_one();
        let service = self.clone();
        state.task = Some(tokio::spawn(async move {
            service
                .run(
                    generation,
                    tracks,
                    start,
                    stream,
                    keep_playing,
                    from_search,
                    manual_seek,
                    notify,
                )
                .await;
        }));
        result
    }

    async fn run(
        self: Arc<Self>,
        generation: u64,
        tracks: Vec<Track>,
        mut start: f64,
        mut stream: Option<Stream>,
        mut keep_playing: bool,
        mut from_search: bool,
        mut manual_seek: bool,
        notify: oneshot::Sender<Result<Track, String>>,
    ) {
        let mut notify = Some(notify);
        self.emit_state().await;
        let mut pending: VecDeque<_> = tracks.into();
        let mut last = String::new();
        let mut retries = 0;
        let mut preplay_skips = 0usize;
        let mut force_tv = false;
        let mut finished_selection = None;
        while let Some(track) = pending.pop_front() {
            let reused_stream = stream.is_some();
            let resolved = if let Some(ready) = stream.take() {
                Ok((track, ready, None))
            } else {
                self.resolve(track, force_tv).await
            };
            let (track, source, mut original) = match resolved {
                Ok(value) => value,
                Err(e) => {
                    last = e;
                    force_tv = false;
                    if pending.is_empty()
                        && preplay_skips < 5
                        && let Some(next) = self.pop_next_queued(generation)
                    {
                        preplay_skips += 1;
                        pending.push_back(next);
                    }
                    continue;
                }
            };
            if from_search {
                pending.clear();
                from_search = false;
            }
            if source.duration > 0.0 {
                start = start.min((source.duration - 0.1).max(0.0));
            }
            let client = match self.host.client().await {
                Ok(client) => client,
                Err(e) => {
                    last = e;
                    break;
                }
            };
            let radio = self.radio().await;
            let needs_related = {
                let mut state = self.state.lock().unwrap();
                if state.generation != generation {
                    return;
                }
                if reused_stream && state.track.id == track.id {
                    original = state.replacement_original.clone();
                } else {
                    state.replacement_original = original.clone();
                }
                state.track = track.clone();
                state.stream = Some(source.clone());
                state.pos = start;
                state.phase = if keep_playing {
                    Phase::Buffering
                } else {
                    Phase::Loading
                };
                self.wake.notify_one();
                state.personal |= interesting("", &track);
                if !radio || state.personal || state.playlist {
                    state.related.clear();
                } else if !pending.is_empty() {
                    state.related = pending.clone();
                }
                radio
                    && !state.repeat_all
                    && !state.personal
                    && !state.playlist
                    && state.queue.len() + state.related.len() < 50
            };
            let loud = source
                .loudness_db
                .map(|v| format!(", loudness {v:+.1} дБ"))
                .unwrap_or_default();
            let avail = if source.available_summary.is_empty() {
                String::new()
            } else {
                format!(" [форматы: {}]", source.available_summary)
            };
            log::info!(
                "YouTube: аудио {} Opus itag={} {} кбит/с 48 кГц стерео{}{}",
                source.client,
                source.itag,
                source.bitrate / 1000,
                loud,
                avail
            );
            let repeat_source = source.clone();
            let mut sent = false;
            struct AbortOnDrop(Option<JoinHandle<()>>);
            impl Drop for AbortOnDrop {
                fn drop(&mut self) {
                    if let Some(task) = self.0.take() {
                        task.abort();
                    }
                }
            }
            let manual_seek_pos = if manual_seek { Some(start) } else { None };
            manual_seek = false;
            let (sb_guard, sb_task) =
                self.sponsorblock
                    .attach(&track.id, !keep_playing, manual_seek_pos);
            let _sb_task_guard = AbortOnDrop(sb_task);
            // The audio task owns aplay. Dropping it on pause or stop closes the pipe and kills the child.
            let helper = media::mini1_helper(&self.host.data);
            let outcome = media::play(
                client,
                source,
                start,
                helper.as_deref(),
                &self.host.services,
                Some(sb_guard),
                |pos| {
                    let (first, save_bytes) = {
                        let mut state = self.state.lock().unwrap();
                        if state.generation != generation {
                            return;
                        }
                        let first = !sent;
                        sent = true;
                        state.phase = Phase::Playing;
                        state.pos = pos;
                        let save_bytes = if state
                            .saved
                            .is_none_or(|when| when.elapsed() >= Duration::from_secs(30))
                        {
                            self.record_progress(&mut state, false)
                        } else {
                            None
                        };
                        (first, save_bytes)
                    };
                    if let Some(bytes) = save_bytes {
                        self.persist_progress_bg(bytes);
                    }
                    if first {
                        self.wake.notify_one();
                        if !self.state.lock().unwrap().liked_loaded {
                            let service = self.clone();
                            tokio::spawn(async move {
                                service.ensure_liked_loaded().await;
                            });
                        }
                        if self.state.lock().unwrap().shorts.is_some() {
                            let service = self.clone();
                            tokio::spawn(async move {
                                if let Err(err) = service.refill_shorts(generation, 2).await {
                                    log::debug!("YouTube: не удалось подгрузить Shorts: {err}");
                                }
                            });
                        }
                        if needs_related {
                            let service = self.clone();
                            let seed = track.id.clone();
                            tokio::spawn(async move {
                                service.fill_related(generation, seed).await;
                            });
                        }
                        if let Some(notify) = notify.take() {
                            let _ = notify.send(Ok(track.clone()));
                        }
                    }
                },
                || f32::from_bits(self.gain.load(Ordering::Relaxed)),
            )
            .await;
            match outcome {
                Err(error) => {
                    last = error.to_string();
                    log::warn!("YouTube: воспроизведение {last}");
                    if let Some((original_track, original_stream)) = original {
                        if sent {
                            start = self.state.lock().unwrap().pos;
                        }
                        stream = Some(original_stream);
                        pending.push_front(original_track);
                        continue;
                    }
                    let (retry, next_force_tv) = should_retry_playback(
                        sent,
                        reused_stream,
                        force_tv,
                        retries as u8,
                        &repeat_source.client,
                        &last,
                    );
                    if retry {
                        retries += 1;
                        if sent {
                            start = self.state.lock().unwrap().pos;
                        }
                        if repeat_source.client == "ANDROID_VR" && last.contains("(403") {
                            log::warn!("YouTube: ANDROID_VR отдал 403 (вероятно нужен PO-токен), переключаюсь на TVHTML5");
                        }
                        if repeat_source.client != "ANDROID_VR" && last.contains("(403") {
                            self.remote.invalidate_player_cache();
                        }
                        if last == media::OUTPUT_TIMEOUT {
                            stream = Some(repeat_source);
                        }
                        force_tv = next_force_tv;
                        keep_playing = true;
                        pending.push_front(track.clone());
                        continue;
                    }
                    if sent {
                        break;
                    }
                    force_tv = false;
                    if pending.is_empty()
                        && preplay_skips < 5
                        && let Some(next) = self.pop_next_queued(generation)
                    {
                        preplay_skips += 1;
                        pending.push_back(next);
                    }
                    continue;
                }
                Ok(()) => {
                    last.clear();
                    retries = 0;
                    preplay_skips = 0;
                    start = 0.0;
                    force_tv = false;
                    keep_playing = true;
                }
            }
            let (save_bytes, repeat_now) = {
                let mut state = self.state.lock().unwrap();
                if state.generation != generation {
                    return;
                }
                if let Some(stream) = state.stream.as_ref().filter(|st| st.duration > 0.0) {
                    state.pos = stream.duration;
                }
                (self.record_progress(&mut state, true), state.repeat)
            };
            if let Some(bytes) = save_bytes {
                self.persist_progress_sync(bytes).await;
            }
            // The shared list may have been edited while playing, even on repeat.
            pending.clear();
            if repeat_now {
                if repeat_source.ready.elapsed() < Duration::from_secs(1800) {
                    stream = Some(repeat_source);
                }
                keep_playing = false;
                pending.push_front(track);
                continue;
            }
            if let Err(err) = self.refill_shorts(generation, 0).await {
                log::warn!("YouTube: не удалось подгрузить Shorts: {err}");
            }
            let radio = self.radio().await;
            let (next, related_end, candidates) = {
                let mut state = self.state.lock().unwrap();
                if state.generation != generation {
                    return;
                }
                if let Some(next) = state.advance_queue() {
                    (Some(next), false, VecDeque::new())
                } else if state.playlist {
                    break;
                } else if state.personal {
                    (None, true, VecDeque::new())
                } else if radio {
                    let candidates = std::mem::take(&mut state.related);
                    if !candidates.is_empty() {
                        state.remember_previous();
                    }
                    (None, false, candidates)
                } else {
                    (None, false, VecDeque::new())
                }
            };
            if let Some(next) = next {
                pending.push_front(next);
                continue;
            }
            if related_end {
                finished_selection = Some(track.id.clone());
            } else if radio {
                if !candidates.is_empty() {
                    pending = candidates;
                    continue;
                }
                match self.related(&track.id).await {
                    Ok(related) if !related.is_empty() => {
                        self.state.lock().unwrap().remember_previous();
                        pending = related.into();
                        continue;
                    }
                    _ => {}
                }
            }
            break;
        }
        {
            let mut state = self.state.lock().unwrap();
            if state.generation != generation {
                return;
            }
            state.phase = Phase::Idle;
            state.task.take();
            state.related.clear();
            state.error = last.clone();
        }
        self.wake.notify_one();
        if let Some(notify) = notify {
            let _ = notify.send(Err(if last.is_empty() {
                "YouTube ничего не нашёл".into()
            } else {
                last
            }));
        }
        self.emit_state().await;
        if let Some(id) = finished_selection {
            self.event("music.related_end", id.into()).await;
        }
    }

    async fn refill_shorts(&self, generation: u64, threshold: usize) -> Result<(), String> {
        let pending = |state: &State| {
            state.generation == generation && state.queue.len() <= threshold
                && state.shorts.as_ref().is_some_and(|search| !search.cursor.is_empty())
        };
        if !pending(&self.state.lock().unwrap()) {
            return Ok(());
        }
        let _refill = self.shorts_refill.lock().await;
        for _ in 0..3 {
            let args = {
                let state = self.state.lock().unwrap();
                if !pending(&state) {
                    return Ok(());
                }
                let search = state.shorts.as_ref().unwrap();
                json!({"query": search.query, "type": "shorts", "continuation": search.cursor})
            };
            let page = tokio::time::timeout(Duration::from_secs(5), self.search_op(&args))
                .await.map_err(|_| "YouTube долго загружает следующие Shorts")??;
            let mut state = self.state.lock().unwrap();
            if state.generation != generation {
                return Ok(());
            }
            let State { shorts, queue, .. } = &mut *state;
            let Some(search) = shorts else { return Ok(()) };
            search.seen_tracks.extend(queue.iter().map(|track| track.id.clone()));
            let before = queue.len();
            search.add_page(&page, queue);
            if queue.len() > before {
                self.wake.notify_one();
                return Ok(());
            }
        }
        Ok(())
    }

    async fn fill_related(&self, generation: u64, seed: String) {
        // Publish the first page immediately. Supplement short pages using
        // only mixes from this queue, never the home recommendations feed.
        let mut seen = HashSet::new();
        let mut queried = HashSet::new();
        let valid = |s: &State| {
            s.track.id == seed && !s.playlist && !s.personal && !s.repeat_all
                && ((s.generation == generation && s.playing())
                    || (s.generation == generation.wrapping_add(1) && s.phase == Phase::Paused))
        };
        for page in 0..5 {
            let id = {
                let state = self.state.lock().unwrap();
                if !valid(&state) || state.related.len() + state.queue.len() >= 50 { return; }
                seen.extend(state.queue.iter().chain(&state.related).map(|t| t.id.clone()));
                if page == 0 && state.related.is_empty() {
                    seed.clone()
                } else if let Some(t) = state.related.iter().rev().find(|t| !queried.contains(&t.id)) {
                    t.id.clone()
                } else {
                    return;
                }
            };
            queried.insert(id.clone());
            let items = if id == seed {
                self.related(&id).await
            } else {
                self.remote.mix(&id, self.account.web_headers()).await
            };
            let Ok(items) = items else { return };
            let mut state = self.state.lock().unwrap();
            if !valid(&state) { return; }
            if state.append_related(items, &mut seen) > 0 {
                self.wake.notify_one();
            }
        }
    }

    async fn related(&self, id: &str) -> Result<Vec<Track>, String> {
        let auth = self.account.web_headers();
        let tracks = match self.remote.related(id, auth.clone()).await {
            Ok(tracks) => tracks,
            Err(_) if !auth.is_empty() => self.remote.related(id, HeaderMap::new()).await?,
            Err(error) => return Err(error),
        };
        let state = self.state.lock().unwrap();
        Ok(tracks
            .into_iter()
            .filter(|t| !state.history.contains_key(&t.id))
            .take(50)
            .collect())
    }

    fn pop_next_queued(&self, generation: u64) -> Option<Track> {
        let mut state = self.state.lock().unwrap();
        if state.generation == generation {
            state.queue.pop_front()
        } else {
            None
        }
    }

    async fn launch_query(self: &Arc<Self>, op: &str, args: &Value) -> Result<Value, String> {
        let lock = self.request.lock().await;
        let query = text(&args["query"]);
        let mut history_step = false;
        let (tracks, start) = match op {
            "play" => {
                if let Some(pid) = playlist_id_from_url(&query) {
                    drop(lock);
                    let res = self.play_playlist_op(&json!({"id": pid, "shuffle": args["shuffle"]})).await?;
                    return Ok(res["track"].clone());
                }
                if is_supermix_query(&query) {
                    drop(lock);
                    let res = self.play_supermix_op(args).await?;
                    return Ok(res["track"].clone());
                }
                if is_similar_query(&query) {
                    let seed = {
                        let st = self.state.lock().unwrap();
                        st.track.id.clone()
                    };
                    if valid_id(&seed) {
                        let related = self.remote.mix(&seed, self.account.web_headers()).await?;
                        let filtered = filter_seed_tracks(related, &seed);
                        if !filtered.is_empty() {
                            let (started, _) = self.play_track_list(lock, filtered, 0, false, false, None).await?;
                            return Ok(json!(started));
                        }
                        return Err("Не удалось подобрать похожие треки".into());
                    }
                    return Err("Сначала включите трек, чтобы подобрать похожие".into());
                }
                let tracks = self.search(&query, false).await?;
                if args["shuffle"] == true {
                    let (started, _) = self.play_track_list(lock, tracks, 0, true, false, None).await?;
                    return Ok(json!(started));
                }
                self.state.lock().unwrap().personal = false;
                (tracks, 0.0)
            }
            "play_id" => {
                if let Some(shorts) = args["shorts"].as_array() {
                    let mut seen = HashSet::new();
                    let tracks = shorts.iter().filter_map(|item| {
                        let track: Track = serde_json::from_value(item.clone()).ok()?;
                        (valid_id(&track.id) && seen.insert(track.id.clone())).then_some(track)
                    }).take(100).collect();
                    let query = text(&args["query"]);
                    let cursor = text(&args["continuation"]);
                    let search = (!query.is_empty() && query.len() <= 2048 && !cursor.is_empty() && cursor.len() <= 8192)
                        .then(|| ShortsSearch { query, cursor, seen_tracks: seen, seen_cursors: HashSet::new() });
                    let (started, _) = self.play_track_list(lock, tracks, 0, false, false, search).await?;
                    return Ok(json!(started));
                }
                let id = text(&args["id"]);
                let id = video_id(&id)
                    .or_else(|| valid_id(&id).then_some(id))
                    .ok_or("Неверный ID видео YouTube")?;
                if let Some(previous) = self.state.lock().unwrap().step_back_to(&id) {
                    history_step = true;
                    (vec![previous], 0.0)
                } else {
                    let mut track = Track {
                        id: id.clone(),
                        title: text(&args["title"]).trim().to_string(),
                        author: text(&args["author"]).trim().to_string(),
                    };
                    if track.title == track.id {
                        track.title.clear();
                    }
                    if (needs_title(&track) || track.author.is_empty())
                        && let Some(known) = self.lookup_known_track(&id).await
                    {
                        if needs_title(&track) && !needs_title(&known) {
                            track.title = known.title;
                        }
                        if track.author.is_empty() && !known.author.is_empty() {
                            track.author = known.author;
                        }
                    }
                    self.state.lock().unwrap().personal = false;
                    (vec![track], 0.0)
                }
            }
            "prev" => {
                let previous = self.state.lock().unwrap().step_back();
                let Some(track) = previous else {
                    return Err("Предыдущего трека нет".into());
                };
                (vec![track], 0.0)
            }
            "queue_play" => {
                let radio = self.radio().await;
                let mut state = self.state.lock().unwrap();
                let track = state.edit_queue(op, args, radio)?;
                state.remember_previous();
                state.remember_current();
                (vec![track], 0.0)
            }
            "next" => {
                let generation = self.state.lock().unwrap().generation;
                self.refill_shorts(generation, 0).await?;
                let radio = self.radio().await;
                let (queued, seed, radio) = {
                    let mut state = self.state.lock().unwrap();
                    let radio = radio && !state.playlist;
                    let next = state.advance_queue().or_else(|| {
                        if radio {
                            let next = state.related.pop_front();
                            if next.is_some() {
                                state.remember_previous();
                            }
                            next
                        } else {
                            None
                        }
                    });
                    (next, state.track.id.clone(), radio)
                };
                let tracks = if let Some(next) = queued {
                    vec![next]
                } else if valid_id(&seed) && radio {
                    let related = self.related(&seed).await?;
                    if !related.is_empty() {
                        self.state.lock().unwrap().remember_previous();
                    }
                    related
                } else {
                    return Err("В очереди ничего нет".into());
                };
                (tracks, 0.0)
            }
            "resume_saved" => {
                let query = query.to_lowercase();
                let state = self.state.lock().unwrap();
                let entry = state
                    .history
                    .values()
                    .filter(|entry| {
                        !entry.complete
                            && entry.pos > 0.0
                            && (query.is_empty()
                                || entry.track.title.to_lowercase().contains(&query)
                                || entry.track.author.to_lowercase().contains(&query))
                    })
                    .max_by_key(|entry| &entry.updated)
                    .ok_or("Сохранённая позиция не найдена")?;
                (vec![entry.track.clone()], entry.pos)
            }
            _ => return Err("Неизвестная команда YouTube".into()),
        };
        if tracks.is_empty() {
            return Err("YouTube ничего не нашёл".into());
        }
        let from_search = op == "play" && tracks.len() > 1;
        let keep_queue = matches!(op, "next" | "queue_play" | "prev") || history_step;
        if !keep_queue {
            self.state.lock().unwrap().remember_previous();
        }
        let (_, generation) = self.halt(false).await;
        if !keep_queue {
            let mut state = self.state.lock().unwrap();
            if state.generation == generation {
                state.played.clear();
                state.playlist = false;
                state.shorts = None;
                state.repeat_all = false;
                state.queue.clear();
                state.original_order.clear();
                state.related.clear();
            }
        }
        let finished = self.launch(
            generation,
            tracks.into_iter().take(12).collect(),
            start,
            None,
            false,
            from_search,
            false,
        );
        drop(lock);
        let track = finished.await.map_err(|_| "Воспроизведение отменено")??;
        if op == "resume_saved" {
            Ok(format!("Продолжаю «{}» с сохранённого места.", track.title).into())
        } else {
            Ok(json!(track))
        }
    }

    async fn change_position(self: &Arc<Self>, op: &str, args: &Value) -> Result<Value, String> {
        let lock = self.request.lock().await;
        let (track, pos, stream, paused) = {
            let state = self.state.lock().unwrap();
            if state.phase == Phase::Idle {
                return Err("Сейчас ничего не играет".into());
            }
            if op == "resume" && state.phase != Phase::Paused {
                return Ok(Value::Null);
            }
            let delta = args["delta"].as_f64().unwrap_or(0.0);
            let position = if args["abs"] == true {
                delta
            } else {
                state.pos + delta
            };
            let max = if state.dur() > 0.0 {
                (state.dur() - 0.1).max(0.0)
            } else {
                f64::MAX
            };
            (
                state.track.clone(),
                position.clamp(0.0, max),
                state.stream.clone(),
                state.phase == Phase::Paused,
            )
        };
        if paused && op == "seek" {
            let (_, generation) = self.halt(true).await;
            let save_bytes = {
                let mut state = self.state.lock().unwrap();
                if state.generation == generation {
                    state.pos = pos;
                    state.paused_seek = true;
                    self.record_progress(&mut state, false)
                } else {
                    None
                }
            };
            if let Some(bytes) = save_bytes {
                self.persist_progress_sync(bytes).await;
            }
        } else {
            let manual_seek = {
                let mut state = self.state.lock().unwrap();
                let was_paused_seek = std::mem::take(&mut state.paused_seek);
                op == "seek" || (op == "resume" && was_paused_seek)
            };
            let generation = self.halt_transition(pos).await;
            let stream = stream.filter(|st| st.ready.elapsed() < Duration::from_secs(1800));
            let started = self.launch(generation, vec![track], pos, stream, true, false, manual_seek);
            drop(lock);
            match tokio::time::timeout(Duration::from_millis(1200), started).await {
                Ok(Ok(Ok(_))) | Ok(Err(_)) | Err(_) => {}
                Ok(Ok(Err(err))) => {
                    if self.state.lock().unwrap().generation == generation {
                        return Err(err);
                    }
                }
            }
        }
        Ok(Value::Null)
    }

    async fn proposal(self: &Arc<Self>, op: &str, args: &Value) -> Result<Value, String> {
        let lock = self.request.lock().await;
        if op == "respond" {
            let reply = text(&args["text"]).to_lowercase();
            let words: Vec<_> = reply
                .split(|c: char| !c.is_alphanumeric())
                .filter(|w| !w.is_empty())
                .collect();
            let clean = words.join(" ");
            let answer = {
                let mut state = self.state.lock().unwrap();
                if !state.proposals() || words.len() > 8 || words.is_empty() {
                    return Ok(json!({"ok":false}));
                }
                if ["отмена", "отбой", "забей", "не включай", "не сейчас"]
                    .iter()
                    .any(|w| clean.contains(w))
                {
                    state.proposal = None;
                    return Ok(json!({"ok":true,"answer":"Ладно, оставляю на паузе."}));
                }
                if ["нет", "дальше", "следующий", "другое", "неа"]
                    .iter()
                    .any(|w| words.contains(w))
                    && !["почему нет", "почему бы и нет"].contains(&clean.as_str())
                {
                    let (until, items) = state.proposal.as_mut().unwrap();
                    items.pop_front();
                    *until = Instant::now() + Duration::from_secs(180);
                    let answer = items
                        .front()
                        .map(describe)
                        .unwrap_or_else(|| "Варианты закончились. Назови другую тему.".into());
                    return Ok(json!({"ok":true,"answer":answer}));
                }
                if (words.contains(&"не") && !clean.contains("не против"))
                    || !words.iter().any(|w| {
                        [
                            "да",
                            "давай",
                            "ага",
                            "включай",
                            "погнали",
                            "окей",
                            "согласен",
                            "можно",
                        ]
                        .contains(w)
                    }) && !["не против", "почему нет", "почему бы и нет"]
                        .contains(&clean.as_str())
                {
                    return Ok(json!({"ok":false}));
                }
                state.proposal.take().unwrap().1.pop_front().unwrap()
            };
            self.state.lock().unwrap().remember_previous();
            let (_, generation) = self.halt(false).await;
            {
                let mut state = self.state.lock().unwrap();
                if state.generation == generation {
                    state.queue.clear();
                    state.original_order.clear();
                    state.played.clear();
                    state.playlist = false;
                    state.shorts = None;
                    state.repeat_all = false;
                    state.related.clear();
                }
            }
            let started = self.launch(generation, vec![answer], 0.0, None, false, false, false);
            drop(lock);
            let track = started.await.map_err(|_| "Воспроизведение отменено")??;
            return Ok(json!({"ok":true,"answer":format!("Включил «{}».",track.title)}));
        }
        let generation = self.state.lock().unwrap().generation;
        let items = if op == "related" {
            let expected = text(&args["expected"]);
            let id = {
                let state = self.state.lock().unwrap();
                if !expected.is_empty() && (state.track.id != expected || state.phase != Phase::Idle) {
                    return Ok(Value::Null);
                }
                state.track.id.clone()
            };
            if !valid_id(&id) {
                return Err("Нет текущего видео YouTube".into());
            }
            self.related(&id).await?
        } else {
            let query = text(&args["query"]);
            let headers = self.account.headers(false).await?;
            let feed = self
                .remote
                .recommendations(headers)
                .await
                .unwrap_or_default();
            let (mut candidates, unplayed) = {
                let state = self.state.lock().unwrap();
                let unplayed: Vec<_> = feed
                    .into_iter()
                    .filter(|track| !state.history.contains_key(&track.id))
                    .collect();
                let matched: Vec<_> = unplayed
                    .iter()
                    .filter(|track| interesting(&query, track))
                    .cloned()
                    .collect();
                (matched, unplayed)
            };
            if candidates.is_empty() && !unplayed.is_empty() && genre_terms(&query).is_none() {
                candidates = unplayed;
            }
            if candidates.is_empty() {
                candidates = self.search(&query, true).await?;
            }
            candidates
        };
        if op == "related" && args["play"] == true {
            let mut iter = items.into_iter();
            let first = iter.next().ok_or("Подходящих видео YouTube нет")?;
            let rest: VecDeque<Track> = iter.collect();
            self.state.lock().unwrap().remember_previous();
            let (_, generation) = self.halt(false).await;
            {
                let mut state = self.state.lock().unwrap();
                if state.generation == generation {
                    state.personal = false;
                    state.proposal = None;
                    state.played.clear();
                    state.queue.clear();
                    state.original_order.clear();
                    state.playlist = false;
                    state.shorts = None;
                    state.repeat_all = false;
                    state.related = rest;
                }
            }
            let started = self.launch(generation, vec![first], 0.0, None, false, false, false);
            drop(lock);
            let track = started.await.map_err(|_| "Воспроизведение отменено")??;
            return Ok(json!({"track": track}));
        }
        let Some(first) = items.first() else {
            return Err("Подходящих видео YouTube нет".into());
        };
        let answer = describe(first);
        if self.state.lock().unwrap().generation != generation {
            return Ok(Value::Null);
        }
        let (_, generation) = self.halt(true).await;
        let mut state = self.state.lock().unwrap();
        if state.generation != generation {
            return Err("Подбор отменён".into());
        }
        state.personal = true;
        state.proposal = Some((Instant::now() + Duration::from_secs(180), items.into()));
        Ok(answer.into())
    }

    pub async fn music(self: &Arc<Self>, input: Value) -> Result<Value, String> {
        self.init().await?;
        let op = input["op"].as_str().unwrap_or_default();
        let result = self.command(op, &input["args"]).await;
        let state = self.state.lock().unwrap().current();
        match result {
            Ok(value) => Ok(json!({"value":value,"state":state})),
            Err(error) => {
                Ok(json!({"error":error,"login":remote::login_required(&error),"state":state}))
            }
        }
    }

    async fn command(self: &Arc<Self>, op: &str, args: &Value) -> Result<Value, String> {
        if matches!(
            op,
            "play"
                | "play_id"
                | "queue_play"
                | "next"
                | "prev"
                | "resume_saved"
                | "play_liked"
                | "play_playlist"
                | "stop"
                | "pause"
                | "resume"
                | "seek"
        ) {
            self.cast.on_local_command();
        }
        match op {
            "state" => Ok(Value::Null),
            "shuffle" => {
                let _lock = self.request.lock().await;
                let radio = self.radio().await;
                self.state.lock().unwrap().set_shuffle(args["on"] != false, radio)?;
                Ok(Value::Null)
            }
            "snapshot" => {
                let radio = self.radio().await;
                let state = self.state.lock().unwrap();
                let mut snapshot = state.snapshot(radio);
                let enabled = self.uncensored_enabled.load(Ordering::Acquire);
                let id = state.censor_target();
                if enabled || state.replacement_original.is_some() {
                    snapshot["censor_target"] = json!(id);
                }
                if enabled {
                    snapshot["uncensored_enabled"] = true.into();
                    if let Some(replacement) = self.uncensored.mark(id) {
                        snapshot["censored"] = true.into();
                        if replacement.is_none() && let Some(suggestions) = self.uncensored.suggestions(id) {
                            snapshot["uncensored_suggestions"] = json!(suggestions);
                        }
                        snapshot["uncensored_replacement"] = json!(replacement);
                    }
                }
                Ok(snapshot)
            }
            "censored_list" => self.censored_list(),
            "save_censored" => {
                let raw = args["id"].as_str().unwrap_or("").trim();
                let id = video_id(raw)
                    .or_else(|| valid_id(raw).then(|| raw.to_owned()))
                    .ok_or("Укажите ссылку или ID исходного видео YouTube")?;
                let marked = args["marked"].as_bool().ok_or("Укажите состояние отметки")?;
                let replacement = args["replacement"].as_str().unwrap_or("");
                self.uncensored.set_mark(&id, marked, replacement)?;
                self.censored_list()
            }
            "mark_censored" => {
                if !self.uncensored_enabled.load(Ordering::Acquire) {
                    return Err("Включите поиск версий без цензуры в настройках YouTube".into());
                }
                let id = args["id"].as_str().filter(|id| valid_id(id)).ok_or("Неверный ID видео YouTube")?;
                let marked = args["marked"].as_bool().ok_or("Укажите состояние отметки")?;
                let replacement = args["replacement"].as_str().unwrap_or("");
                let (track, playing_id, duration, generation, mark) = {
                    let state = self.state.lock().unwrap();
                    if state.censor_target() != id || !matches!(state.phase, Phase::Playing | Phase::Paused) {
                        return Err("Трек уже сменился".into());
                    }
                    self.uncensored.set_mark(id, marked, replacement)?;
                    (
                        Track { id: id.into(), ..state.track.clone() },
                        state.track.id.clone(),
                        state.dur(),
                        state.generation,
                        self.uncensored.mark(id),
                    )
                };
                if let Some(mark) = mark
                    && let Some(replacement) = self.find_replacement(&track, duration).await
                    && replacement.id != playing_id
                {
                    let auth = self.account.headers(false).await.unwrap_or_default();
                    match self.resolve_replacement(&track, &replacement.id, auth, false).await {
                        Ok((track, stream)) => self.switch_replacement(generation, id, mark, track, stream).await,
                        Err(error) => log::debug!("YouTube: сохранить замену удалось, переключение отложено: {error}"),
                    }
                }
                Ok(Value::Null)
            }
            "play" | "play_id" | "queue_play" | "next" | "prev" | "resume_saved" => self.launch_query(op, args).await,
            "library" => self.load_library(
                args["refresh"] == true,
                args["offset"].as_u64().unwrap_or(0) as usize,
                Self::page_limit(args),
            ).await,
            "playlist_items" => {
                let raw_id = text(&args["id"]);
                let id = normalize_playlist_id(&raw_id).unwrap_or_else(|| raw_id.trim().to_string());
                let offset = args["offset"].as_u64().unwrap_or(0) as usize;
                let limit = Self::page_limit(args);
                let (mut tracks, mut sync) = self
                    .load_playlist_items(&id, args["refresh"] == true)
                    .await?;
                if sync == SyncState::Growing {
                    if offset == 0 && tracks.len() < limit.clamp(1, 50) {
                        (tracks, sync) = self
                            .wait_playlist_for_page(&id, 0, limit, Duration::from_secs(3))
                            .await;
                    } else if offset > 0 && offset >= tracks.len() {
                        (tracks, sync) = self
                            .wait_playlist_for_page(&id, offset, limit, Duration::from_secs(15))
                            .await;
                    }
                }
                let total = reported_total(tracks.len(), sync);
                Ok(json!({"id": id, "tracks": Self::page_tracks(tracks, offset, limit), "total": total}))
            }
            "play_liked" => self.play_liked_op(args).await,
            "play_supermix" | "wave" => self.play_supermix_op(args).await,
            "play_playlist" => self.play_playlist_op(args).await,
            "enqueue" => {
                let _lock = self.request.lock().await;
                let id = text(&args["id"]);
                let mut track = if valid_id(&id) {
                    Track { id, ..Default::default() }
                } else {
                    self.search(&text(&args["query"]), false)
                        .await?
                        .into_iter()
                        .next()
                        .ok_or("YouTube ничего не нашёл")?
                };
                let hint_title = text(&args["title"]).trim().to_string();
                let hint_author = text(&args["author"]).trim().to_string();
                if needs_title(&track) && !hint_title.is_empty() && hint_title != track.id {
                    track.title = hint_title;
                }
                if track.author.is_empty() && !hint_author.is_empty() {
                    track.author = hint_author;
                }
                if (needs_title(&track) || track.author.is_empty())
                    && let Some(known) = self.lookup_known_track(&track.id).await
                {
                    if needs_title(&track) && !needs_title(&known) {
                        track.title = known.title;
                    }
                    if track.author.is_empty() && !known.author.is_empty() {
                        track.author = known.author;
                    }
                }
                if (needs_title(&track) || track.author.is_empty())
                    && let Ok(meta) = self.remote.oembed(&track.id).await
                {
                    if needs_title(&track) && !needs_title(&meta) {
                        track.title = meta.title;
                    }
                    if track.author.is_empty() && !meta.author.is_empty() {
                        track.author = meta.author;
                    }
                }
                if track.title.is_empty() {
                    track.title = track.id.clone();
                }
                let mut state = self.state.lock().unwrap();
                if state.queue.len() >= 100 {
                    return Err("Очередь заполнена".into());
                }
                state.queue.push_back(track.clone());
                Ok(json!(track))
            }
            "like" => self.like_op(args).await,
            "dislike" => self.dislike_op(args).await,
            "search" => self.search_op(args).await,
            "suggest" => self.suggest_op(args).await,
            "unqueue" | "queue_move" => {
                let _lock = self.request.lock().await;
                let radio = self.radio().await;
                self.state.lock().unwrap().edit_queue(op, args, radio)?;
                Ok(Value::Null)
            }
            "stop" | "pause" => Ok(self.halt(op == "pause").await.0.into()),
            "resume" | "seek" => self.change_position(op, args).await,
            "propose" | "related" | "respond" => self.proposal(op, args).await,
            "radio_reset" => {
                let mut state = self.state.lock().unwrap();
                state.queue.clear();
                state.original_order.clear();
                state.related.clear();
                state.personal = false;
                Ok(Value::Null)
            }
            "repeat" => {
                let mut state = self.state.lock().unwrap();
                state.set_repeat(args);
                self.wake.notify_one();
                Ok(state.repeat.into())
            }
            "warm" => {
                self.remote.warm().await?;
                Ok(Value::Null)
            }
            "cookies_set" => {
                self.account
                    .set_cookies(&self.remote, args["cookies"].as_str().unwrap_or_default())
                    .await?;
                self.account.clear_profile_cache().await;
                self.clear_liked_cache_and_disk().await;
                let mut state = self.state.lock().unwrap();
                state.liked_ids.clear();
                state.liked_loaded = false;
                self.wake.notify_one();
                Ok(Value::Null)
            }
            "cookies_clear" => {
                self.account.clear_cookies()?;
                self.account.clear_profile_cache().await;
                self.clear_liked_cache_and_disk().await;
                let mut state = self.state.lock().unwrap();
                state.liked_ids.clear();
                state.liked_loaded = false;
                self.wake.notify_one();
                Ok(Value::Null)
            }
            "account" => {
                Ok(json!({"set":self.account.has_cookies(),"account":self.account.state(&self.remote).await?}))
            }
            "account_begin" => self.account.begin(&self.remote).await,
            "account_logout" => {
                self.account.logout().await?;
                let _ = self.account.clear_cookies();
                self.clear_liked_cache_and_disk().await;
                let mut state = self.state.lock().unwrap();
                state.liked_ids.clear();
                state.liked_loaded = false;
                self.wake.notify_one();
                Ok(Value::Null)
            }
            _ => Err("Неизвестная команда плеера".into()),
        }
    }

    fn censored_list(&self) -> Result<Value, String> {
        let marks = self.uncensored.marks()?;
        let state = self.state.lock().unwrap();
        let items: Vec<_> = marks
            .into_iter()
            .map(|(id, replacement)| {
                let track = if state.track.id == id {
                    Some(&state.track)
                } else {
                    state.history.get(&id).map(|entry| &entry.track)
                };
                json!({
                    "id": id, "replacement": replacement,
                    "title": track.filter(|track| !needs_title(track)).map(|track| &track.title),
                    "author": track.map(|track| &track.author)
                })
            })
            .collect();
        Ok(json!({"items":items, "enabled": self.uncensored_enabled.load(Ordering::Acquire)}))
    }

    async fn auth_headers(&self) -> Result<HeaderMap, String> {
        if !self.account.is_signed_in().await {
            return Ok(HeaderMap::new());
        }
        self.account.headers(false).await
    }

    fn liked_cache_path(&self) -> std::path::PathBuf {
        self.host.data.join(LIKED_CACHE_FILE)
    }

    fn load_liked_disk_cache(&self) -> Option<Vec<Track>> {
        let raw = std::fs::read(self.liked_cache_path()).ok()?;
        let mut dec = GzDecoder::new(&raw[..]);
        let mut json_bytes = Vec::new();
        dec.read_to_end(&mut json_bytes).ok()?;
        let tracks: Vec<Track> = serde_json::from_slice(&json_bytes).ok()?;
        (!tracks.is_empty()).then_some(tracks)
    }

    fn save_liked_disk_cache(&self, tracks: &[Track]) {
        if tracks.is_empty() {
            return;
        }
        let Ok(json_bytes) = serde_json::to_vec(tracks) else {
            return;
        };
        let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
        if enc.write_all(&json_bytes).is_err() {
            return;
        }
        let Ok(compressed) = enc.finish() else {
            return;
        };
        let path = self.liked_cache_path();
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let tmp = self.host.data.join(format!("{LIKED_CACHE_FILE}.tmp"));
        if std::fs::write(&tmp, compressed).is_ok() {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
            }
            let _ = std::fs::rename(&tmp, &path);
        }
    }

    fn remove_liked_disk_cache(&self) {
        let _ = std::fs::remove_file(self.liked_cache_path());
        let _ = std::fs::remove_file(self.host.data.join(format!("{LIKED_CACHE_FILE}.tmp")));
    }

    async fn save_liked_disk_cache_if_gen(&self, my_gen: u64, tracks: &[Track]) {
        let _guard = self.save_lock.lock().await;
        if self.library_cache.lock().await.liked_gen != my_gen {
            return;
        }
        self.save_liked_disk_cache(tracks);
    }

    async fn clear_liked_cache_and_disk(&self) {
        let _guard = self.save_lock.lock().await;
        self.library_cache.lock().await.clear();
        self.remove_liked_disk_cache();
        self.liked_notify.notify_waiters();
        self.playlist_notify.notify_waiters();
    }

    fn append_to_followed_queue(&self, follow_gen: Option<u64>, new_tracks: &[Track]) {
        let Some(play_gen) = follow_gen else {
            return;
        };
        if new_tracks.is_empty() {
            return;
        }
        let mut st = self.state.lock().unwrap();
        if st.generation != play_gen || !st.playlist {
            return;
        }
        let mut existing: HashSet<String> = st.queue.iter().map(|t| t.id.clone()).collect();
        if !st.track.id.is_empty() {
            existing.insert(st.track.id.clone());
        }
        for t in &st.played {
            existing.insert(t.id.clone());
        }
        const MAX_QUEUE: usize = 100;
        let mut added = 0usize;
        for t in new_tracks {
            if st.queue.len() >= MAX_QUEUE {
                break;
            }
            if existing.insert(t.id.clone()) {
                st.queue.push_back(t.clone());
                added += 1;
            }
        }
        if added > 0 {
            self.wake.notify_one();
        }
    }

    async fn fetch_browse_page_with_retry(
        &self,
        playlist_id: &str,
        token: Option<&str>,
        headers: &HeaderMap,
        seen: &mut HashSet<String>,
    ) -> Result<remote::PlaylistPage, String> {
        const BACKOFF_MS: [u64; 2] = [1000, 2500];
        let mut last_err = String::new();
        for attempt in 0..=BACKOFF_MS.len() {
            if self.closed.load(Ordering::Relaxed) {
                return Err("Плагин остановлен".into());
            }
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(BACKOFF_MS[attempt - 1])).await;
                if self.closed.load(Ordering::Relaxed) {
                    return Err("Плагин остановлен".into());
                }
            }
            match tokio::time::timeout(
                PAGE_FETCH_TIMEOUT,
                self.remote
                    .browse_playlist_page(playlist_id, token, headers, seen),
            )
            .await
            {
                Ok(Ok(page)) => return Ok(page),
                Ok(Err(err)) => {
                    if err.contains("войти заново") {
                        return Err(err);
                    }
                    last_err = err;
                }
                Err(_) => {
                    last_err = "таймаут страницы".into();
                }
            }
        }
        Err(last_err)
    }

    fn spawn_liked_continuation(
        self: &Arc<Self>,
        headers: HeaderMap,
        my_gen: u64,
        first_next: String,
        mut seen: HashSet<String>,
    ) {
        let me = Arc::clone(self);
        tokio::spawn(async move {
            let mut token = first_next;
            let mut visited = HashSet::new();
            visited.insert(token.clone());
            let mut pages = 1usize;
            while pages < MAX_CONTINUATION_PAGES && !me.closed.load(Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_millis(250)).await;
                {
                    let cache = me.library_cache.lock().await;
                    if cache.liked_gen != my_gen {
                        return;
                    }
                }
                let page = match me
                    .fetch_browse_page_with_retry("LM", Some(&token), &headers, &mut seen)
                    .await
                {
                    Ok(p) => p,
                    Err(err) => {
                        let (total, snapshot) = {
                            let mut cache = me.library_cache.lock().await;
                            if cache.liked_gen != my_gen {
                                me.liked_notify.notify_waiters();
                                return;
                            }
                            cache.liked_sync = SyncState::Idle;
                            let snapshot = cache.liked.as_ref().map(|(_, v)| v.clone());
                            (snapshot.as_ref().map_or(0, Vec::len), snapshot)
                        };
                        me.liked_notify.notify_waiters();
                        if let Some(ref v) = snapshot {
                            me.save_liked_disk_cache_if_gen(my_gen, v).await;
                        }
                        log::warn!(
                            "YouTube: догрузка лайков остановилась на стр. {} ({err}), сохранено {total} треков",
                            pages + 1
                        );
                        return;
                    }
                };
                pages += 1;
                let (follow_gen, snapshot_to_save, total_now) = {
                    let mut cache = me.library_cache.lock().await;
                    if cache.liked_gen != my_gen {
                        me.liked_notify.notify_waiters();
                        return;
                    }
                    let follow = cache.liked_follow_gen;
                    if !page.tracks.is_empty() {
                        if let Some((at, list)) = cache.liked.as_mut() {
                            list.extend(page.tracks.iter().cloned());
                            *at = Instant::now();
                        } else {
                            cache.liked = Some((Instant::now(), page.tracks.clone()));
                        }
                    }
                    let total = cache.liked.as_ref().map_or(0, |(_, v)| v.len());
                    let snap = if pages.is_multiple_of(5) || page.next.is_none() {
                        cache.liked.as_ref().map(|(_, v)| v.clone())
                    } else {
                        None
                    };
                    if page.next.is_none() {
                        cache.liked_sync = SyncState::Idle;
                    }
                    (follow, snap, total)
                };
                me.liked_notify.notify_waiters();
                if !page.tracks.is_empty() {
                    {
                        let mut st = me.state.lock().unwrap();
                        for t in &page.tracks {
                            st.liked_ids.insert(t.id.clone());
                        }
                        st.liked_loaded = true;
                        me.wake.notify_one();
                    }
                    me.append_to_followed_queue(follow_gen, &page.tracks);
                }
                if let Some(ref snap) = snapshot_to_save {
                    me.save_liked_disk_cache_if_gen(my_gen, snap).await;
                }
                let Some(next) = page.next else {
                    log::info!("YouTube: загружены все лайки ({total_now} треков, {pages} стр.)");
                    return;
                };
                if !visited.insert(next.clone()) {
                    let mut cache = me.library_cache.lock().await;
                    if cache.liked_gen == my_gen {
                        cache.liked_sync = SyncState::Idle;
                        if let Some((_, v)) = cache.liked.as_ref() {
                            let snap = v.clone();
                            drop(cache);
                            me.liked_notify.notify_waiters();
                            me.save_liked_disk_cache_if_gen(my_gen, &snap).await;
                        } else {
                            drop(cache);
                            me.liked_notify.notify_waiters();
                        }
                    }
                    log::warn!("YouTube: повтор страницы лайков на стр. {pages}, сохранено {total_now} треков");
                    return;
                }
                token = next;
            }
            let mut cache = me.library_cache.lock().await;
            if cache.liked_gen == my_gen {
                cache.liked_sync = SyncState::Idle;
                if let Some((_, v)) = cache.liked.as_ref() {
                    let snap = v.clone();
                    drop(cache);
                    me.liked_notify.notify_waiters();
                    me.save_liked_disk_cache_if_gen(my_gen, &snap).await;
                } else {
                    drop(cache);
                    me.liked_notify.notify_waiters();
                }
            } else {
                drop(cache);
                me.liked_notify.notify_waiters();
            }
        });
    }

    fn spawn_liked_full_refresh(self: &Arc<Self>, headers: HeaderMap, my_gen: u64) {
        let me = Arc::clone(self);
        tokio::spawn(async move {
            let mut seen = HashSet::new();
            let mut all = Vec::new();
            let mut visited = HashSet::new();
            let mut token: Option<String> = None;
            let mut pages = 0usize;
            while pages < MAX_CONTINUATION_PAGES && !me.closed.load(Ordering::Relaxed) {
                if pages > 0 {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
                {
                    let cache = me.library_cache.lock().await;
                    if cache.liked_gen != my_gen {
                        return;
                    }
                }
                let page = match me
                    .fetch_browse_page_with_retry("LM", token.as_deref(), &headers, &mut seen)
                    .await
                {
                    Ok(p) => p,
                    Err(err) => {
                        log::warn!("YouTube: фоновое обновление лайков прервалось на стр. {} ({err})", pages + 1);
                        break;
                    }
                };
                pages += 1;
                all.extend(page.tracks);
                let Some(next) = page.next else {
                    break;
                };
                if !visited.insert(next.clone()) {
                    break;
                }
                token = Some(next);
            }
            let follow_gen = {
                let mut cache = me.library_cache.lock().await;
                if cache.liked_gen != my_gen {
                    me.liked_notify.notify_waiters();
                    return;
                }
                cache.liked_sync = SyncState::Idle;
                if !all.is_empty() {
                    cache.liked = Some((Instant::now(), all.clone()));
                }
                cache.liked_follow_gen
            };
            me.liked_notify.notify_waiters();
            if !all.is_empty() {
                {
                    let mut st = me.state.lock().unwrap();
                    st.liked_ids = all.iter().map(|t| t.id.clone()).collect();
                    st.liked_loaded = true;
                    me.wake.notify_one();
                }
                me.append_to_followed_queue(follow_gen, &all);
                me.save_liked_disk_cache_if_gen(my_gen, &all).await;
                log::info!("YouTube: кэш лайков обновлён в фоне ({} треков, {pages} стр.)", all.len());
            }
        });
    }

    async fn wait_liked_for_page(
        &self,
        offset: usize,
        limit: usize,
        max_wait: Duration,
    ) -> (Vec<Track>, SyncState) {
        let deadline = tokio::time::Instant::now() + max_wait;
        let target = if offset == 0 {
            limit.clamp(1, 50)
        } else {
            offset.saturating_add(1)
        };
        loop {
            let notified = self.liked_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let cache = self.library_cache.lock().await;
                let tracks = cache
                    .liked
                    .as_ref()
                    .map(|(_, v)| v.clone())
                    .unwrap_or_default();
                if cache.liked_sync != SyncState::Growing || tracks.len() >= target {
                    return (tracks, cache.liked_sync);
                }
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                let cache = self.library_cache.lock().await;
                let tracks = cache
                    .liked
                    .as_ref()
                    .map(|(_, v)| v.clone())
                    .unwrap_or_default();
                return (tracks, cache.liked_sync);
            }
        }
    }

    async fn ensure_liked_tracks(
        self: &Arc<Self>,
        headers: HeaderMap,
        refresh: bool,
    ) -> Result<(Vec<Track>, SyncState), String> {
        if !refresh {
            let cache = self.library_cache.lock().await;
            if let Some((at, v)) = cache.liked.as_ref()
                && (at.elapsed() < LIBRARY_CACHE_TTL || cache.liked_sync != SyncState::Idle)
            {
                return Ok((v.clone(), cache.liked_sync));
            }
        }

        let _init = self.liked_init_lock.lock().await;

        let existing_for_refresh: Option<Vec<Track>> = {
            let mut cache = self.library_cache.lock().await;
            if !refresh {
                if let Some((at, v)) = cache.liked.as_ref() {
                    if at.elapsed() < LIBRARY_CACHE_TTL || cache.liked_sync != SyncState::Idle {
                        return Ok((v.clone(), cache.liked_sync));
                    }
                    let v = v.clone();
                    cache.liked_gen = cache.liked_gen.wrapping_add(1);
                    cache.liked_sync = SyncState::Refreshing;
                    cache.liked = Some((Instant::now(), v.clone()));
                    let my_gen = cache.liked_gen;
                    drop(cache);
                    self.spawn_liked_full_refresh(headers, my_gen);
                    return Ok((v, SyncState::Refreshing));
                }
                drop(cache);
                if let Some(disk_tracks) = self.load_liked_disk_cache() {
                    let my_gen = {
                        let mut cache = self.library_cache.lock().await;
                        cache.liked_gen = cache.liked_gen.wrapping_add(1);
                        cache.liked_sync = SyncState::Refreshing;
                        cache.liked = Some((Instant::now(), disk_tracks.clone()));
                        cache.liked_gen
                    };
                    {
                        let mut st = self.state.lock().unwrap();
                        st.liked_ids = disk_tracks.iter().map(|t| t.id.clone()).collect();
                        st.liked_loaded = true;
                        self.wake.notify_one();
                    }
                    self.spawn_liked_full_refresh(headers, my_gen);
                    return Ok((disk_tracks, SyncState::Refreshing));
                }
                None
            } else {
                if cache.liked_sync != SyncState::Idle
                    && let Some((_, v)) = cache.liked.as_ref()
                {
                    return Ok((v.clone(), cache.liked_sync));
                }
                let mem = cache.liked.as_ref().map(|(_, v)| v.clone());
                drop(cache);
                mem.or_else(|| self.load_liked_disk_cache())
            }
        };

        if let Some(existing) = existing_for_refresh
            && !existing.is_empty()
        {
            let mut seen = HashSet::new();
            let page1 = match tokio::time::timeout(
                PAGE_FETCH_TIMEOUT,
                self.remote.browse_playlist_page("LM", None, &headers, &mut seen),
            )
            .await
            {
                Ok(Ok(p)) => p,
                Ok(Err(e)) => return Err(e),
                Err(_) => return Err("YouTube не успел обновить первую страницу лайков".into()),
            };
            let has_more = page1.next.is_some();
            let merged = if has_more {
                merge_tracks_front(page1.tracks, &existing)
            } else {
                page1.tracks
            };
            let (sync_state, my_gen) = {
                let mut cache = self.library_cache.lock().await;
                cache.liked_gen = cache.liked_gen.wrapping_add(1);
                let sync = if has_more {
                    SyncState::Refreshing
                } else {
                    SyncState::Idle
                };
                cache.liked_sync = sync;
                cache.liked = Some((Instant::now(), merged.clone()));
                (sync, cache.liked_gen)
            };
            {
                let mut st = self.state.lock().unwrap();
                st.liked_ids = merged.iter().map(|t| t.id.clone()).collect();
                st.liked_loaded = true;
                self.wake.notify_one();
            }
            if has_more {
                self.spawn_liked_full_refresh(headers, my_gen);
            } else {
                self.save_liked_disk_cache_if_gen(my_gen, &merged).await;
            }
            self.liked_notify.notify_waiters();
            return Ok((merged, sync_state));
        }

        let my_gen = {
            let mut cache = self.library_cache.lock().await;
            cache.liked_gen = cache.liked_gen.wrapping_add(1);
            cache.liked_sync = SyncState::Growing;
            cache.liked_follow_gen = None;
            cache.liked_gen
        };

        let mut seen = HashSet::new();
        let page1 = match tokio::time::timeout(
            PAGE_FETCH_TIMEOUT,
            self.remote.browse_playlist_page("LM", None, &headers, &mut seen),
        )
        .await
        {
            Ok(Ok(p)) => p,
            Ok(Err(e)) => {
                let mut cache = self.library_cache.lock().await;
                if cache.liked_gen == my_gen {
                    cache.liked_sync = SyncState::Idle;
                }
                drop(cache);
                self.liked_notify.notify_waiters();
                return Err(e);
            }
            Err(_) => {
                let mut cache = self.library_cache.lock().await;
                if cache.liked_gen == my_gen {
                    cache.liked_sync = SyncState::Idle;
                }
                drop(cache);
                self.liked_notify.notify_waiters();
                return Err("YouTube не успел загрузить первую страницу лайков".into());
            }
        };

        let tracks = page1.tracks;
        let sync_state = if page1.next.is_some() {
            SyncState::Growing
        } else {
            SyncState::Idle
        };
        let is_current = {
            let mut cache = self.library_cache.lock().await;
            if cache.liked_gen == my_gen {
                cache.liked = Some((Instant::now(), tracks.clone()));
                cache.liked_sync = sync_state;
                true
            } else {
                false
            }
        };
        if is_current {
            {
                let mut st = self.state.lock().unwrap();
                st.liked_ids = tracks.iter().map(|t| t.id.clone()).collect();
                st.liked_loaded = true;
                self.wake.notify_one();
            }
            self.save_liked_disk_cache_if_gen(my_gen, &tracks).await;
            if let Some(next_token) = page1.next {
                log::info!(
                    "YouTube: открыта 1-я страница лайков ({} треков), догружаю остальные в фоне",
                    tracks.len()
                );
                self.spawn_liked_continuation(headers, my_gen, next_token, seen);
            }
        }
        self.liked_notify.notify_waiters();
        Ok((tracks, sync_state))
    }

    async fn load_library(
        self: &Arc<Self>,
        refresh: bool,
        offset: usize,
        limit: usize,
    ) -> Result<Value, String> {
        let headers = self.auth_headers().await?;
        if headers.is_empty() {
            return Ok(json!({"signed_in": false, "liked": [], "playlists": []}));
        }
        let cached_playlists = if refresh {
            None
        } else {
            let cache = self.library_cache.lock().await;
            cache
                .playlists
                .as_ref()
                .filter(|(at, _)| at.elapsed() < LIBRARY_CACHE_TTL)
                .map(|(_, v)| v.clone())
        };

        let liked_fut = self.ensure_liked_tracks(headers.clone(), refresh);
        let playlists_fut = async {
            match cached_playlists {
                Some(v) => Ok(v),
                None => self.remote.playlists(headers.clone()).await,
            }
        };
        let (liked_res, playlists_res) = tokio::join!(liked_fut, playlists_fut);

        if let Err(ref e) = liked_res
            && e.contains("войти заново")
        {
            return Err(e.clone());
        }
        if let Err(ref e) = playlists_res
            && e.contains("войти заново")
        {
            return Err(e.clone());
        }

        let mut error = String::new();
        let (mut liked, mut liked_sync) = match liked_res {
            Ok((v, sync)) => (v, sync),
            Err(e) => {
                error = e;
                (Vec::new(), SyncState::Idle)
            }
        };
        let playlists = match playlists_res {
            Ok(v) => {
                let mut cache = self.library_cache.lock().await;
                cache.playlists = Some((Instant::now(), v.clone()));
                v
            }
            Err(e) => {
                if error.is_empty() {
                    error = e;
                }
                Vec::new()
            }
        };
        if !error.is_empty() && liked.is_empty() && playlists.is_empty() {
            return Err(error);
        }
        if liked_sync == SyncState::Growing {
            if offset == 0 && liked.len() < limit.clamp(1, 50) {
                (liked, liked_sync) = self
                    .wait_liked_for_page(0, limit, Duration::from_secs(3))
                    .await;
            } else if offset > 0 && offset >= liked.len() {
                (liked, liked_sync) = self
                    .wait_liked_for_page(offset, limit, Duration::from_secs(15))
                    .await;
            }
        }
        let liked_loading = liked_sync != SyncState::Idle;
        let liked_total = reported_total(liked.len(), liked_sync);
        let liked = liked.into_iter().skip(offset).take(limit.max(1)).collect::<Vec<_>>();
        let mut out = json!({
            "signed_in": true,
            "liked": liked,
            "liked_total": liked_total,
            "liked_loading": liked_loading,
            "playlists": playlists
        });
        if !error.is_empty() {
            out["error"] = error.into();
        }
        Ok(out)
    }

    fn spawn_playlist_continuation(
        self: &Arc<Self>,
        id: String,
        headers: HeaderMap,
        my_gen: u64,
        first_next: String,
        mut seen: HashSet<String>,
    ) {
        let me = Arc::clone(self);
        tokio::spawn(async move {
            let mut token = first_next;
            let mut visited = HashSet::new();
            visited.insert(token.clone());
            let mut pages = 1usize;
            while pages < MAX_CONTINUATION_PAGES && !me.closed.load(Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_millis(250)).await;
                {
                    let cache = me.library_cache.lock().await;
                    if cache.playlist_gen.get(&id).copied() != Some(my_gen) {
                        me.playlist_notify.notify_waiters();
                        return;
                    }
                }
                let page = match me
                    .fetch_browse_page_with_retry(&id, Some(&token), &headers, &mut seen)
                    .await
                {
                    Ok(p) => p,
                    Err(err) => {
                        log::warn!("YouTube: догрузка плейлиста {id} остановилась на стр. {} ({err})", pages + 1);
                        break;
                    }
                };
                pages += 1;
                {
                    let mut cache = me.library_cache.lock().await;
                    if cache.playlist_gen.get(&id).copied() != Some(my_gen) {
                        me.playlist_notify.notify_waiters();
                        return;
                    }
                    if !page.tracks.is_empty()
                        && let Some((at, list)) = cache.items.get_mut(&id)
                    {
                        list.extend(page.tracks);
                        *at = Instant::now();
                    }
                    if page.next.is_none() {
                        cache.playlist_sync.remove(&id);
                    }
                }
                me.playlist_notify.notify_waiters();
                let Some(next) = page.next else {
                    return;
                };
                if !visited.insert(next.clone()) {
                    break;
                }
                token = next;
            }
            let mut cache = me.library_cache.lock().await;
            if cache.playlist_gen.get(&id).copied() == Some(my_gen) {
                cache.playlist_sync.remove(&id);
            }
            drop(cache);
            me.playlist_notify.notify_waiters();
        });
    }

    async fn wait_playlist_for_page(
        &self,
        id: &str,
        offset: usize,
        limit: usize,
        max_wait: Duration,
    ) -> (Vec<Track>, SyncState) {
        let deadline = tokio::time::Instant::now() + max_wait;
        let target = if offset == 0 {
            limit.clamp(1, 50)
        } else {
            offset.saturating_add(1)
        };
        loop {
            let notified = self.playlist_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let cache = self.library_cache.lock().await;
                let sync = cache.playlist_sync.get(id).copied().unwrap_or(SyncState::Idle);
                let tracks = cache
                    .items
                    .get(id)
                    .map(|(_, v)| v.clone())
                    .unwrap_or_default();
                if sync != SyncState::Growing || tracks.len() >= target {
                    return (tracks, sync);
                }
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                let cache = self.library_cache.lock().await;
                let sync = cache.playlist_sync.get(id).copied().unwrap_or(SyncState::Idle);
                let tracks = cache
                    .items
                    .get(id)
                    .map(|(_, v)| v.clone())
                    .unwrap_or_default();
                return (tracks, sync);
            }
        }
    }

    async fn load_playlist_items(
        self: &Arc<Self>,
        id: &str,
        refresh: bool,
    ) -> Result<(Vec<Track>, SyncState), String> {
        let id = normalize_playlist_id(id)
            .ok_or("Неверный ID плейлиста YouTube")?;
        if !refresh {
            let cache = self.library_cache.lock().await;
            let sync = cache.playlist_sync.get(&id).copied().unwrap_or(SyncState::Idle);
            if let Some((at, tracks)) = cache.items.get(&id)
                && (at.elapsed() < LIBRARY_CACHE_TTL || sync != SyncState::Idle)
            {
                return Ok((tracks.clone(), sync));
            }
        }
        let _init = self.playlist_init_lock.lock().await;
        {
            let cache = self.library_cache.lock().await;
            let sync = cache.playlist_sync.get(&id).copied().unwrap_or(SyncState::Idle);
            if let Some((at, tracks)) = cache.items.get(&id) {
                if !refresh && (at.elapsed() < LIBRARY_CACHE_TTL || sync != SyncState::Idle) {
                    return Ok((tracks.clone(), sync));
                }
                if refresh && sync == SyncState::Growing {
                    return Ok((tracks.clone(), sync));
                }
            }
        }
        let headers = self.auth_headers().await.unwrap_or_default();
        let my_gen = {
            let mut cache = self.library_cache.lock().await;
            let next_gen = cache.playlist_gen.get(&id).copied().unwrap_or(0).wrapping_add(1);
            cache.playlist_gen.insert(id.clone(), next_gen);
            cache.playlist_sync.insert(id.clone(), SyncState::Growing);
            next_gen
        };
        let mut seen = HashSet::new();
        let page1 = match tokio::time::timeout(
            PAGE_FETCH_TIMEOUT,
            self.remote.playlist_first_page(&id, &headers, &mut seen),
        )
        .await
        {
            Ok(Ok(p)) => p,
            Ok(Err(e)) => {
                let mut cache = self.library_cache.lock().await;
                if cache.playlist_gen.get(&id).copied() == Some(my_gen) {
                    cache.playlist_sync.remove(&id);
                }
                drop(cache);
                self.playlist_notify.notify_waiters();
                return Err(e);
            }
            Err(_) => {
                let mut cache = self.library_cache.lock().await;
                if cache.playlist_gen.get(&id).copied() == Some(my_gen) {
                    cache.playlist_sync.remove(&id);
                }
                drop(cache);
                self.playlist_notify.notify_waiters();
                return Err("YouTube не успел загрузить первую страницу плейлиста".into());
            }
        };
        let tracks = page1.tracks;
        let sync = if page1.next.is_some() {
            SyncState::Growing
        } else {
            SyncState::Idle
        };
        {
            let mut cache = self.library_cache.lock().await;
            if cache.items.len() >= 24 && !cache.items.contains_key(&id) {
                cache.items.clear();
            }
            cache.items.insert(id.clone(), (Instant::now(), tracks.clone()));
            if sync == SyncState::Idle && cache.playlist_gen.get(&id).copied() == Some(my_gen) {
                cache.playlist_sync.remove(&id);
            }
        }
        if let Some(next_token) = page1.next {
            self.spawn_playlist_continuation(id, headers, my_gen, next_token, seen);
        }
        self.playlist_notify.notify_waiters();
        Ok((tracks, sync))
    }

    /// Ядро до 0.11.3 не листает списки и `limit` не передаёт: ему отдаём сразу всё, как раньше.
    fn page_limit(args: &Value) -> usize {
        args["limit"].as_u64().map_or(1000, |n| n as usize)
    }

    fn page_tracks(tracks: Vec<Track>, offset: usize, limit: usize) -> Vec<Track> {
        tracks.into_iter().skip(offset).take(limit.max(1)).collect()
    }

    async fn play_liked_op(self: &Arc<Self>, args: &Value) -> Result<Value, String> {
        let lock = self.request.lock().await;
        let headers = self.auth_headers().await?;
        if headers.is_empty() {
            return Err("Чтобы слушать лайки, войдите в аккаунт YouTube в настройках.".into());
        }
        let (tracks, _) = self.ensure_liked_tracks(headers, false).await?;
        if tracks.is_empty() {
            return Err("В аккаунте YouTube пока нет понравившихся видео".into());
        }
        let index = args["index"].as_u64().unwrap_or(0) as usize;
        let shuffle = args["shuffle"] == true;
        let queue = args["queue"] == true;
        let (started, count) = self.play_track_list(lock, tracks, index, shuffle, queue, None).await?;
        if !queue {
            let play_gen = self.state.lock().unwrap().generation;
            self.library_cache.lock().await.liked_follow_gen = Some(play_gen);
        }
        Ok(json!({"track": started, "count": count}))
    }

    async fn play_supermix_op(self: &Arc<Self>, args: &Value) -> Result<Value, String> {
        let lock = self.request.lock().await;
        let queue = args["queue"] == true;
        let music_headers = self.account.music_cookie_headers();
        if !music_headers.is_empty() {
            if let Ok(tracks) = self.remote.supermix(music_headers).await
                && !tracks.is_empty()
            {
                let (started, count) = self
                    .play_track_list(lock, tracks, 0, false, queue, None)
                    .await?;
                return Ok(json!({"track": started, "count": count, "playlist": "Супермикс"}));
            }
        }
        let headers = self.auth_headers().await.unwrap_or_default();
        if !headers.is_empty() {
            if let Ok((liked, _)) = self.ensure_liked_tracks(headers, false).await
                && !liked.is_empty()
            {
                let idx = (jarvis_home_common::now().unsigned_abs() as usize) % liked.len();
                let seed = liked[idx].id.clone();
                let mut mixed = self
                    .remote
                    .mix(&seed, self.account.web_headers())
                    .await
                    .unwrap_or_default();
                let mut seen: HashSet<String> = mixed.iter().map(|t| t.id.clone()).collect();
                for t in liked {
                    if seen.insert(t.id.clone()) {
                        mixed.push(t);
                    }
                    if mixed.len() >= 50 {
                        break;
                    }
                }
                if !mixed.is_empty() {
                    let (started, count) = self
                        .play_track_list(lock, mixed, 0, true, queue, None)
                        .await?;
                    return Ok(json!({"track": started, "count": count, "playlist": "Моя волна"}));
                }
            }
        }
        Err("Чтобы включить «Мою волну» или «Супермикс», войдите в аккаунт YouTube или назовите трек или жанр.".into())
    }

    async fn play_playlist_op(self: &Arc<Self>, args: &Value) -> Result<Value, String> {
        let lock = self.request.lock().await;
        let raw_id = text(&args["id"]).trim().to_string();
        let raw_query = text(&args["query"]).trim().to_string();
        let index = args["index"].as_u64().unwrap_or(0) as usize;
        let shuffle = args["shuffle"] == true;
        let queue = args["queue"] == true;

        let id = normalize_playlist_id(&raw_id)
            .or_else(|| normalize_playlist_id(&raw_query))
            .unwrap_or_default();

        if !id.is_empty() {
            let (tracks, _) = self.load_playlist_items(&id, false).await?;
            if tracks.is_empty() {
                return Err("Плейлист пуст или недоступен".into());
            }
            let title = {
                let cache = self.library_cache.lock().await;
                cache
                    .playlists
                    .as_ref()
                    .and_then(|(_, pls)| pls.iter().find(|p| p.id == id))
                    .map(|p| p.title.clone())
                    .unwrap_or_default()
            };
            let (started, count) = self
                .play_track_list(lock, tracks, index, shuffle, queue, None)
                .await?;
            return Ok(json!({"track": started, "count": count, "playlist": title}));
        }

        if raw_query.is_empty() {
            return Err("Укажите название плейлиста".into());
        }
        if is_supermix_query(&raw_query) {
            drop(lock);
            return self.play_supermix_op(args).await;
        }

        let headers = self.auth_headers().await.unwrap_or_default();
        if !headers.is_empty() {
            let saved = {
                let cache = self.library_cache.lock().await;
                cache
                    .playlists
                    .as_ref()
                    .filter(|(at, _)| at.elapsed() < LIBRARY_CACHE_TTL)
                    .map(|(_, v)| v.clone())
            };
            let saved = match saved {
                Some(v) => v,
                None => match self.remote.playlists(headers.clone()).await {
                    Ok(v) => {
                        self.library_cache.lock().await.playlists =
                            Some((Instant::now(), v.clone()));
                        v
                    }
                    Err(_) => Vec::new(),
                },
            };
            if let Some(matched) = match_saved_playlist(&saved, &raw_query).cloned() {
                if let Ok((tracks, _)) = self.load_playlist_items(&matched.id, false).await
                    && !tracks.is_empty()
                {
                    let (started, count) = self
                        .play_track_list(lock, tracks, index, shuffle, queue, None)
                        .await?;
                    return Ok(json!({
                        "track": started,
                        "count": count,
                        "playlist": matched.title
                    }));
                }
            }
        }

        let mut combined = Vec::new();
        if let Ok(ytm) = self.remote.search_music_playlists(&raw_query, HeaderMap::new()).await {
            combined.extend(ytm);
        }
        if let Ok(web) = self.remote.search_playlists(&raw_query, HeaderMap::new()).await {
            combined.extend(web);
        }
        let ranked = remote::rank_playlists(&raw_query, combined);
        for pl in ranked.into_iter().take(4) {
            if let Ok((tracks, _)) = self.load_playlist_items(&pl.id, false).await
                && !tracks.is_empty()
            {
                let (started, count) = self
                    .play_track_list(lock, tracks, index, shuffle, queue, None)
                    .await?;
                return Ok(json!({
                    "track": started,
                    "count": count,
                    "playlist": pl.title
                }));
            }
        }

        let tracks = self.search(&format!("{raw_query} плейлист"), false).await?;
        if tracks.is_empty() {
            return Err("Плейлист не найден на YouTube".into());
        }
        let (started, count) = self
            .play_track_list(lock, tracks, index, shuffle, queue, None)
            .await?;
        Ok(json!({"track": started, "count": count, "playlist": ""}))
    }

    async fn play_track_list(
        self: &Arc<Self>,
        lock: tokio::sync::MutexGuard<'_, ()>,
        mut tracks: Vec<Track>,
        start_index: usize,
        shuffle: bool,
        enqueue_only: bool,
        shorts: Option<ShortsSearch>,
    ) -> Result<(Track, usize), String> {
        if tracks.is_empty() {
            return Err("В списке нет доступных треков".into());
        }
        let mut played = VecDeque::new();
        let mut original_order = Vec::new();
        if shuffle {
            original_order.extend(tracks.iter().map(|track| track.id.clone()));
            shuffle_tracks(&mut tracks);
        } else if start_index > 0 {
            if start_index >= tracks.len() {
                return Err("Трек не найден в списке".into());
            }
            played.extend(tracks.drain(..start_index));
        }
        tracks.truncate(100);
        if enqueue_only {
            let first = tracks[0].clone();
            let mut state = self.state.lock().unwrap();
            let avail = 100usize.saturating_sub(state.queue.len());
            if avail == 0 {
                return Err("Очередь заполнена".into());
            }
            let added = tracks.len().min(avail);
            for t in tracks.into_iter().take(added) {
                state.queue.push_back(t);
            }
            return Ok((first, added));
        }
        let total = tracks.len();
        if shuffle {
            let mut selected: Vec<_> = tracks.iter().map(|track| &track.id).collect();
            original_order.retain(|id| {
                let Some(i) = selected.iter().position(|other| *other == id) else { return false };
                selected.swap_remove(i);
                true
            });
        }
        let first = tracks.remove(0);
        self.state.lock().unwrap().remember_previous();
        let (_, generation) = self.halt(false).await;
        {
            let mut state = self.state.lock().unwrap();
            if state.generation == generation {
                state.personal = false;
                state.related.clear();
                state.playlist = true;
                state.shorts = shorts;
                state.played = played;
                state.queue = tracks.into();
                state.original_order = original_order;
            }
        }
        let finished = self.launch(generation, vec![first], 0.0, None, false, false, false);
        drop(lock);
        let started = finished.await.map_err(|_| "Воспроизведение отменено")??;
        Ok((started, total))
    }

    async fn ensure_liked_loaded(self: &Arc<Self>) {
        if self.state.lock().unwrap().liked_loaded {
            return;
        }
        let Ok(headers) = self.auth_headers().await else {
            return;
        };
        if headers.is_empty() {
            return;
        }
        let _ = self.ensure_liked_tracks(headers, false).await;
    }

    fn resolve_rating_target(&self, args: &Value) -> Result<(String, bool, bool), String> {
        let raw_id = text(&args["id"]).trim().to_string();
        if !raw_id.is_empty() {
            let id = video_id(&raw_id)
                .or_else(|| valid_id(&raw_id).then_some(raw_id))
                .ok_or("Неверный ID видео YouTube")?;
            let st = self.state.lock().unwrap();
            let is_current = st.phase != Phase::Idle && st.track.id == id;
            Ok((id, st.playing(), is_current))
        } else {
            let st = self.state.lock().unwrap();
            if st.phase != Phase::Idle && valid_id(&st.track.id) {
                Ok((st.track.id.clone(), st.playing(), true))
            } else {
                Err("Сейчас ничего не играет".into())
            }
        }
    }

    async fn like_op(self: &Arc<Self>, args: &Value) -> Result<Value, String> {
        let (id, _, _) = self.resolve_rating_target(args)?;
        let headers = self.auth_headers().await?;
        if headers.is_empty() {
            return Err("Войдите в аккаунт YouTube в настройках".into());
        }
        if args["liked"].as_bool().is_none() && !self.state.lock().unwrap().liked_loaded {
            self.ensure_liked_loaded().await;
        }
        let liked = args["liked"].as_bool().unwrap_or_else(|| {
            !self.state.lock().unwrap().liked_ids.contains(&id)
        });
        self.remote.set_like(&id, liked, headers).await?;

        let mut track = Track {
            id: id.clone(),
            title: text(&args["title"]).trim().to_string(),
            author: text(&args["author"]).trim().to_string(),
        };
        if track.title == track.id {
            track.title.clear();
        }
        if (needs_title(&track) || track.author.is_empty())
            && let Some(known) = self.lookup_known_track(&id).await
        {
            if needs_title(&track) && !needs_title(&known) {
                track.title = known.title;
            }
            if track.author.is_empty() && !known.author.is_empty() {
                track.author = known.author;
            }
        }
        if (needs_title(&track) || track.author.is_empty())
            && let Ok(meta) = self.remote.oembed(&id).await
        {
            if needs_title(&track) && !needs_title(&meta) {
                track.title = meta.title;
            }
            if track.author.is_empty() && !meta.author.is_empty() {
                track.author = meta.author;
            }
        }
        if track.title.is_empty() {
            track.title = id.clone();
        }

        {
            let mut st = self.state.lock().unwrap();
            if liked {
                st.liked_ids.insert(id.clone());
            } else {
                st.liked_ids.remove(&id);
            }
            st.liked_loaded = true;
            self.wake.notify_one();
        }
        {
            let mut cache = self.library_cache.lock().await;
            if liked {
                if let Some((at, list)) = cache.liked.as_mut() {
                    list.retain(|t| t.id != id);
                    list.insert(0, track.clone());
                    *at = Instant::now();
                }
            } else if let Some((at, list)) = cache.liked.as_mut() {
                list.retain(|t| t.id != id);
                *at = Instant::now();
            }
            if let Some((_, list)) = cache.liked.as_ref() {
                let my_gen = cache.liked_gen;
                let snap = list.clone();
                drop(cache);
                self.save_liked_disk_cache_if_gen(my_gen, &snap).await;
            }
        }
        Ok(json!({"id": id, "liked": liked, "track": track}))
    }

    async fn dislike_op(self: &Arc<Self>, args: &Value) -> Result<Value, String> {
        let (id, was_playing, is_current) = self.resolve_rating_target(args)?;
        let headers = self.auth_headers().await?;
        if headers.is_empty() {
            return Err("Войдите в аккаунт YouTube в настройках".into());
        }
        self.remote.set_rating(&id, "dislike", headers).await?;
        {
            let mut st = self.state.lock().unwrap();
            st.liked_ids.remove(&id);
            self.wake.notify_one();
        }
        {
            let mut cache = self.library_cache.lock().await;
            if let Some((at, list)) = cache.liked.as_mut() {
                list.retain(|t| t.id != id);
                *at = Instant::now();
                let snap = list.clone();
                let my_gen = cache.liked_gen;
                drop(cache);
                self.save_liked_disk_cache_if_gen(my_gen, &snap).await;
            }
        }
        if is_current && was_playing {
            let _ = self.launch_query("next", &Value::Null).await;
        }
        Ok(json!({"id": id, "disliked": true}))
    }

    async fn suggest_op(&self, args: &Value) -> Result<Value, String> {
        let query = text(&args["query"]).trim().to_string();
        if query.is_empty() {
            return Ok(json!({"query": "", "suggestions": []}));
        }
        if query.chars().count() > 512 {
            return Err("Слишком длинный запрос".into());
        }
        let suggestions = self.remote.suggest(&query).await?;
        Ok(json!({"query": query, "suggestions": suggestions}))
    }

    async fn search_op(&self, args: &Value) -> Result<Value, String> {
        let query = text(&args["query"]).trim().to_string();
        let continuation = text(&args["continuation"]).trim().to_string();
        if query.is_empty() && continuation.is_empty() {
            return Err("Введите запрос для поиска".into());
        }
        if query.len() > 2048 || continuation.len() > 8192 {
            return Err("Слишком длинный запрос".into());
        }
        if args["type"] == "music" || args["sort"] == "music" {
            if continuation.is_empty() && (video_id(&query).is_some() || playlist_id_from_url(&query).is_some()) {
                return Err("Для поиска музыки введите название трека или исполнителя.".into());
            }
            let page = self.remote.search_songs(&query, &continuation).await?;
            return Ok(json!({
                "query": query, "music_only": true, "items": page.items,
                "continuation": page.continuation, "chips": [], "correction": page.correction
            }));
        }
        let kind = match text(&args["type"]).trim() {
            "playlist" => "playlist",
            "shorts" => "shorts",
            "all" => "all",
            _ => "video",
        };
        if continuation.is_empty()
            && let Some(id) = video_id(&query).or_else(|| valid_id(&query).then(|| query.clone()))
        {
            let mut track = self
                .lookup_known_track(&id)
                .await
                .unwrap_or_else(|| Track::from_id(id.clone()));
            if (needs_title(&track) || track.author.is_empty())
                && let Ok(meta) = self.remote.oembed(&id).await
            {
                if needs_title(&track) && !needs_title(&meta) {
                    track.title = meta.title;
                }
                if track.author.is_empty() && !meta.author.is_empty() {
                    track.author = meta.author;
                }
            }
            if track.title.is_empty() {
                track.title = id.clone();
            }
            return Ok(json!({
                "query": query,
                "items": [SearchItem {
                    kind: "video".into(),
                    id: id.clone(),
                    title: track.title,
                    author: track.author,
                    thumb: format!("https://i.ytimg.com/vi/{id}/mqdefault.jpg"),
                    ..Default::default()
                }],
                "continuation": "",
                "chips": [],
                "correction": Value::Null,
                "blurred": false
            }));
        }
        if continuation.is_empty()
            && let Some(pid) = playlist_id_from_url(&query)
        {
            let title = self
                .library_cache
                .lock()
                .await
                .playlists
                .as_ref()
                .and_then(|(_, list)| list.iter().find(|p| p.id == pid).map(|p| p.title.clone()))
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "Плейлист YouTube".into());
            return Ok(json!({
                "query": query,
                "items": [SearchItem {
                    kind: "playlist".into(),
                    id: pid,
                    title,
                    ..Default::default()
                }],
                "continuation": "",
                "chips": [],
                "correction": Value::Null,
                "blurred": false
            }));
        }
        let filter = SearchFilter {
            kind: kind.to_string(),
            sort: text(&args["sort"]).trim().to_string(),
            date: text(&args["date"]).trim().to_string(),
            duration: text(&args["duration"]).trim().to_string(),
            live: args["live"] == true,
            hd: args["hd"] == true,
            subtitles: args["subtitles"] == true,
            raw_params: text(&args["params"]).trim().to_string(),
            continuation,
        };
        let has_matching = |page: &SearchPage| {
            if filter.kind == "playlist" {
                !page.items.is_empty()
            } else {
                page.items.iter().any(|i| i.kind == "video")
            }
        };
        let personal = self.account.web_headers();
        let page = if !personal.is_empty() {
            match self.remote.search_filtered(&query, &filter, personal).await {
                Ok(found) if has_matching(&found) => found,
                first => {
                    let auth = self.auth_headers().await.unwrap_or_default();
                    if !auth.is_empty() {
                        match self.remote.search_filtered(&query, &filter, auth).await {
                            Ok(found) if !found.items.is_empty() => found,
                            _ => first?,
                        }
                    } else {
                        first?
                    }
                }
            }
        } else {
            let auth = self.auth_headers().await.unwrap_or_default();
            self.remote
                .search_filtered(&query, &filter, auth)
                .await?
        };
        Ok(json!({
            "query": query,
            "items": page.items,
            "continuation": page.continuation,
            "chips": page.chips,
            "correction": page.correction,
            "blurred": page.blurred
        }))
    }
}

fn needs_title(track: &Track) -> bool {
    let t = track.title.trim();
    t.is_empty() || t == track.id
}

/// Заполняет только пустые/placeholder-поля трека (title пустой или равен id, author пуст)
/// и ограничивает длину title/author для кэша и `music.state`.
pub(crate) fn apply_meta(track: &mut Track, title: &str, author: &str) {
    let title: String = title.trim().chars().take(CAST_TITLE_MAX).collect();
    if needs_title(track) && !title.is_empty() && title != track.id {
        track.title = title;
    }
    let author: String = author.trim().chars().take(CAST_AUTHOR_MAX).collect();
    if track.author.trim().is_empty() && !author.is_empty() {
        track.author = author;
    }
}

fn shuffle_tracks(tracks: &mut [Track]) {
    if tracks.len() < 2 {
        return;
    }
    for i in (1..tracks.len()).rev() {
        let j = match random::<8>() {
            Ok(bytes) => (u64::from_le_bytes(bytes) as usize) % (i + 1),
            Err(_) => break,
        };
        tracks.swap(i, j);
    }
}

pub(crate) fn match_saved_playlist<'a>(
    playlists: &'a [Playlist],
    query: &str,
) -> Option<&'a Playlist> {
    let q = normal(query);
    if q.is_empty() {
        return None;
    }
    if let Some(exact) = playlists.iter().find(|p| normal(&p.title) == q) {
        return Some(exact);
    }
    let q_words: Vec<&str> = q.split_whitespace().collect();
    let mut best: Option<(usize, &Playlist)> = None;
    for p in playlists {
        let title = normal(&p.title);
        if title.is_empty() {
            continue;
        }
        let matched = title.contains(&q)
            || (!q_words.is_empty()
                && q_words.iter().all(|w| {
                    title
                        .split_whitespace()
                        .any(|tw| tw == *w || (w.chars().count() >= 3 && tw.starts_with(w)))
                }));
        if matched {
            let diff = title.len().abs_diff(q.len());
            if best.is_none_or(|(best_diff, _)| diff < best_diff) {
                best = Some((diff, p));
            }
        }
    }
    best.map(|(_, p)| p)
}

fn genre_terms(query: &str) -> Option<&'static [&'static str]> {
    let query = query.to_lowercase();
    for (want, terms) in [
        (
            &["стендап", "standup"][..],
            &["стендап", "standup", "stand up"][..],
        ),
        (&["апвоут", "upvote"][..], &["апвоут", "upvote"][..]),
        (
            &["музык", "песн", "трек", "рок"][..],
            &[
                "музык",
                "music",
                "альбом",
                "playlist",
                "концерт",
                "official audio",
            ][..],
        ),
    ] {
        if want.iter().any(|word| query.contains(word)) {
            return Some(terms);
        }
    }
    None
}

fn interesting(query: &str, track: &Track) -> bool {
    let title = format!("{} {}", track.title, track.author).to_lowercase();
    if let Some(terms) = genre_terms(query) {
        return terms.iter().any(|term| title.contains(term));
    }
    [
        "подкаст",
        "podcast",
        "интервью",
        "лекция",
        "история",
        "аудиокниг",
        "стендап",
        "разбор",
        "апвоут",
    ]
    .iter()
    .any(|word| title.contains(word))
}

fn describe(track: &Track) -> String {
    format!("Нашёл на YouTube «{}». Послушаем?", track.title)
}

#[cfg(test)]
mod tests {
    #[test]
    fn shuffle_restores_duplicate_ids_and_keeps_new_items_at_the_end() {
        let track = |id: &str| Track { id: id.into(), ..Default::default() };
        let mut state = State {
            phase: Phase::Paused,
            queue: [track("a"), track("b"), track("a"), track("c")].into(),
            ..Default::default()
        };
        state.set_shuffle(true, false).unwrap();
        state.set_shuffle(true, false).unwrap();
        state.queue.retain(|t| t.id != "c");
        state.queue.push_back(track("new"));
        state.set_shuffle(false, false).unwrap();
        assert_eq!(state.queue.iter().map(|t| t.id.as_str()).collect::<Vec<_>>(),
            ["a", "b", "a", "new"]);
    }

    #[test]
    fn shuffle_updates_upcoming_tracks_without_resuming_or_replacing_the_current_track() {
        for phase in [Phase::Playing, Phase::Paused] {
            let track = |id: &str| Track { id: id.into(), ..Default::default() };
            let mut state = State {
                phase,
                generation: 7,
                track: track("current"),
                pos: 12.5,
                queue: [track("queued")].into(),
                related: [track("related")].into(),
                forward: vec![track("forward")],
                ..Default::default()
            };
            state.set_shuffle(true, true).unwrap();
            assert!(state.phase == phase);
            assert_eq!((state.track.id.as_str(), state.pos, state.generation), ("current", 12.5, 7));
            assert!(state.forward.is_empty() && state.related.is_empty());
            state.queue.make_contiguous().sort_by(|a, b| b.id.cmp(&a.id));
            state.set_shuffle(false, true).unwrap();
            assert!(state.phase == phase);
            assert_eq!((state.track.id.as_str(), state.pos, state.generation), ("current", 12.5, 7));
            assert_eq!(state.queue.iter().map(|track| track.id.as_str()).collect::<Vec<_>>(),
                ["forward", "queued", "related"]);
        }
    }

    use super::*;

    #[test]
    fn shorts_continuation_deduplicates_results_and_stops_on_a_cursor_cycle() {
        let mut search = ShortsSearch {
            query: "Иван Золо".into(),
            cursor: "page-2".into(),
            seen_tracks: HashSet::from(["first_short".into()]),
            seen_cursors: HashSet::new(),
        };
        let mut queue = VecDeque::new();
        search.add_page(&json!({"continuation": "page-3", "items": [
            {"ID": "first_short", "is_short": true},
            {"ID": "other_short", "is_short": true},
            {"ID": "valid_video"}
        ]}), &mut queue);
        assert_eq!(search.cursor, "page-3");
        assert_eq!(queue.pop_front().unwrap().id, "other_short");
        assert!(queue.is_empty());
        search.add_page(&json!({"continuation": "page-2", "items": [
            {"ID": "other_short", "is_short": true}
        ]}), &mut queue);
        assert!(search.cursor.is_empty());
        assert!(queue.is_empty());
    }

    #[tokio::test]
    async fn shorts_selection_has_a_finite_queue_even_with_radio_enabled() {
        let resolving = Arc::new(Notify::new());
        let host = Host::new(
            Arc::new({
                let resolving = resolving.clone();
                move |method, _| {
                    let resolving = resolving.clone();
                    Box::pin(async move {
                        if method == "network" {
                            resolving.notify_one();
                            std::future::pending::<()>().await;
                        }
                        Ok(json!({}))
                    })
                }
            }),
            std::env::temp_dir().join("jarvis-yt-shorts-queue-test"),
        );
        let yt = Arc::new(Youtube::new(host));
        let playback = tokio::spawn({
            let yt = yt.clone();
            async move {
                yt.command("play_id", &json!({"shorts": [
                    {"ID": "first_short"},
                    {"ID": "other_short"},
                    {"ID": "other_short"},
                    {"ID": "invalid"},
                ]})).await
            }
        });
        tokio::time::timeout(Duration::from_secs(2), resolving.notified()).await.unwrap();
        {
            let mut state = yt.state.lock().unwrap();
            assert!(state.playlist);
            assert_eq!(state.track.id, "first_short");
            assert_eq!(state.advance_queue().unwrap().id, "other_short");
            assert!(state.advance_queue().is_none());
        }
        assert_eq!(yt.command("next", &Value::Null).await.unwrap_err(), "В очереди ничего нет");
        yt.stop().await;
        assert!(playback.await.unwrap().is_err());
    }

    #[test]
    fn a_core_without_paging_gets_the_whole_list() {
        assert_eq!(Youtube::page_limit(&json!({"id": "PL1"})), 1000);
        assert_eq!(Youtube::page_limit(&json!({"limit": 50})), 50);
    }

    #[test]
    fn mix_topup_preserves_manual_edits_excludes_duplicates_and_caps_the_queue() {
        let t = |i: usize| Track { id: i.to_string(), ..Default::default() };
        let mut s = State { track: t(0), ..State::default() };
        s.queue.push_back(t(1));
        let mut seen = HashSet::new();
        assert_eq!(s.append_related((0..20).map(t).collect(), &mut seen), 18);
        s.related.pop_front();
        s.related.swap(0, 1);
        assert_eq!(s.append_related((0..75).map(t).collect(), &mut seen), 32);
        assert_eq!(s.related.len() + s.queue.len(), 50);
        assert_eq!(s.related[0].id, "4");
        assert!(!s.related.iter().any(|t| t.id == "2"));
    }

    #[test]
    fn cycling_repeat_keeps_radio_and_plays_the_displayed_order() {
        let t = |id: &str| Track { id: id.into(), ..Default::default() };
        let mut s = State { track: t("a"), ..State::default() };
        s.related.extend([t("b"), t("c")]);
        s.set_repeat(&json!({"mode":"all"}));
        s.set_repeat(&json!({"mode":"one"}));
        assert_eq!(s.repeat_mode(), "one");
        s.set_repeat(&json!({"mode":"off"}));
        assert!(!s.playlist && !s.repeat_all && !s.repeat);
        assert!(s.queue.is_empty());
        assert_eq!(s.snapshot(true)["next"][0]["ID"], "b");
        s.set_repeat(&json!({"mode":"all"}));
        for id in ["b", "c", "a", "b"] {
            s.track = s.advance_queue().unwrap();
            assert_eq!(s.track.id, id);
        }
        s.set_repeat(&json!({"mode":"off"}));
        assert_eq!(s.advance_queue().unwrap().id, "c");
        assert!(s.advance_queue().is_none());
        assert!(!s.playlist);
    }

    #[test]
    fn previous_and_next_walk_played_history_and_legacy_panel_back() {
        let t = |id: &str| Track { id: id.into(), ..Default::default() };
        let mut s = State { track: t("a"), ..State::default() };
        s.queue.extend([t("b"), t("c")]);
        s.track = s.advance_queue().unwrap();
        assert_eq!(s.track.id, "b");
        s.track = s.advance_queue().unwrap();
        assert_eq!(s.track.id, "c");
        assert_eq!(s.snapshot(false)["can_prev"], true);
        let prev = s.step_back().unwrap();
        assert_eq!(prev.id, "b");
        s.track = prev;
        let prev = s.step_back().unwrap();
        assert_eq!(prev.id, "a");
        s.track = prev;
        assert!(s.step_back().is_none());
        assert_eq!(s.snapshot(false)["can_prev"], false);
        let next = s.advance_queue().unwrap();
        assert_eq!(next.id, "b");
        s.track = next;
        let next = s.advance_queue().unwrap();
        assert_eq!(next.id, "c");
        s.track = next;
        // Старая панель шлёт «назад» как play_id предыдущего трека: это шаг по истории,
        // а следующий «вперёд» возвращает трек, с которого перелистнули.
        let legacy = s.step_back_to("b").unwrap();
        assert_eq!(legacy.id, "b");
        s.track = legacy;
        assert_eq!(s.snapshot(false)["next"][0]["ID"], "c");
        let forward = s.advance_queue().unwrap();
        assert_eq!(forward.id, "c");
    }

    #[tokio::test]
    async fn prev_is_dispatched_to_the_player_command() {
        let host = Host::new(
            Arc::new(|_, _| Box::pin(async { Ok(json!({})) })),
            std::env::temp_dir().join(format!("jarvis-yt-prev-{}", std::process::id())),
        );
        let yt = Arc::new(Youtube::new(host));
        assert_eq!(
            yt.command("prev", &Value::Null).await.unwrap_err(),
            "Предыдущего трека нет",
            "команда prev должна доходить до плеера, а не падать как неизвестная"
        );
    }

    #[test]
    fn playlist_wraps_only_in_repeat_all_and_returns_fifty_rows() {
        let mut s = State { playlist: true, ..State::default() };
        let track = |id: usize| Track { id: id.to_string(), ..Default::default() };
        s.track = track(0);
        s.queue.extend((1..=53).map(track));
        assert_eq!(s.snapshot(true)["next"].as_array().unwrap().len(), 50);
        for id in 1..=53 {
            s.track = s.advance_queue().unwrap();
            assert_eq!(s.track.id, id.to_string());
        }
        assert!(s.advance_queue().is_none());
        s.repeat_all = true;
        assert_eq!(s.advance_queue().unwrap().id, "0");
        assert_eq!(s.queue.len(), 53);
        assert!(s.played.is_empty());
    }

    #[test]
    fn queue_edits_validate_both_ids_and_preserve_order() {
        let mut s = State::default();
        let track = |id: &str| Track { id: id.into(), ..Default::default() };
        s.queue.extend([track("a"), track("b")]);
        s.related.extend([track("c"), track("d")]);
        let args = json!({"index":3,"expected":"d","to":2,"target":"c"});
        assert!(s.edit_queue("queue_move", &args, false).is_err());
        s.edit_queue("queue_move", &args, true).unwrap();
        assert!(s.edit_queue("queue_move", &args, true).is_err());
        assert_eq!(s.related[0].id, "d");
        s.edit_queue("queue_move", &json!({"index":0,"expected":"a","to":3,"target":"c"}), true).unwrap();
        assert_eq!(s.queue.iter().map(|t| t.id.as_str()).collect::<Vec<_>>(), ["b","d","c","a"]);
        assert!(s.edit_queue("unqueue", &json!({"index":0,"expected":"a"}), true).is_err());
        assert_eq!(s.edit_queue("queue_play", &json!({"index":1,"expected":"d"}), true).unwrap().id, "d");
        assert_eq!(s.queue.len(), 3);
    }

    #[tokio::test]
    #[ignore = "live YouTube music recommendations"]
    async fn public_music_queue() {
        let id = std::env::var("YOUTUBE_TEST_TRACK").unwrap_or_else(|_| "dQw4w9WgXcQ".into());
        assert!(valid_id(&id));
        let host = Host::new(
            Arc::new(|_, _| Box::pin(async { Ok(json!({})) })),
            std::env::temp_dir().join(format!("jarvis-yt-mix-{}", std::process::id())),
        );
        let yt = Youtube::new(host);
        {
            let mut s = yt.state.lock().unwrap();
            s.phase = Phase::Playing;
            s.track = Track::from_id(id.clone());
        }
        yt.fill_related(0, id.clone()).await;
        let s = yt.state.lock().unwrap();
        let unique: HashSet<_> = s.related.iter().map(|t| t.id.as_str()).collect();
        eprintln!("Mix returned {} unique tracks", unique.len());
        assert!((1..=50).contains(&unique.len()));
        assert_eq!(unique.len(), s.related.len());
        assert!(!unique.contains(id.as_str()));
        assert!(s.related.iter().all(|t| !t.title.to_lowercase().contains("#shorts")));
    }

    #[tokio::test]
    #[ignore = "live YouTube probe"]
    async fn public_audio() {
        check_public_audio(true).await;
    }

    #[tokio::test]
    #[ignore = "live YouTube playback from an empty player"]
    async fn public_audio_default_route() {
        check_public_audio(false).await;
    }

    async fn check_public_audio(prewarm: bool) {
        let data = std::env::temp_dir().join(format!(
            "jarvis-yt-probe-{}-{prewarm}-{}", std::process::id(), jarvis_home_common::now()
        ));
        std::fs::create_dir(&data).unwrap();
        let host = Arc::new(Host::new(
            Arc::new(|_, _| Box::pin(async { Ok(json!({})) })),
            data.clone(),
        ));
        let remote = Remote::new(host.clone());
        if prewarm {
            remote.warm().await.unwrap();
        }
        let (_, source) = remote
            .resolve("jNQXAC9IVRw", HeaderMap::new(), false)
            .await
            .unwrap();
        let mut bytes = 0;
        if prewarm {
            assert_eq!(source.client, "TVHTML5");
        }
        eprintln!("Source {} itag {}", source.client, source.itag);
        let mut audio = media::Audio::open(host.client().await.unwrap(), source, 0.0, 1.0)
            .await
            .unwrap();
        while bytes < 96000 {
            let Some((_, pcm)) = audio.next(1.0).await.unwrap() else {
                break;
            };
            bytes += pcm.len();
        }
        assert!(bytes >= 96000);
        drop(remote);
        drop(host);
        let _ = std::fs::remove_file(data.join("player-cache.json.gz"));
        let _ = std::fs::remove_dir(data);
    }

    #[tokio::test]
    async fn isolated_player_extracts_signature_and_rate_functions() {
        let fixture = r#"(function(){
            function makeUrl(url, key, sig) {
                let params = new Map([[key, sig]]);
                params.set("alr", "yes");
                return new Wrapped(params);
            }
            function Wrapped(params) { this.params = params; }
            Wrapped.prototype.set = function(k,v) { this.params.set(k,v); };
            Wrapped.prototype.get = function(k) { return this.params.get(k); };
            Wrapped.prototype.transform = function() {
                for (const k of ["s","n"]) {
                    const v=this.get(k);
                    if (v) this.set(k,v.split("").reverse().join(""));
                }
            };
            var config={signatureTimestamp:12345};
        }).call(this);"#;
        let prepared = Arc::new(player_script::Prepared::new(fixture.to_owned()).unwrap());
        assert_eq!(prepared.timestamp, 12345);
        assert_eq!(
            prepared.decode("abc".into(), "xyz".into()).await.unwrap(),
            ("cba".into(), "zyx".into())
        );
    }

    #[tokio::test]
    async fn repeat_command_toggles_and_persists_in_state() {
        let host = Host::new(
            Arc::new(|_, _| Box::pin(async { Ok(json!({})) })),
            std::env::temp_dir().join("jarvis-yt-repeat-test"),
        );
        let yt = Arc::new(Youtube::new(host));
        assert_eq!(yt.state.lock().unwrap().current()["repeat"], false);
        assert_eq!(yt.state.lock().unwrap().snapshot(true)["repeat"], false);

        assert_eq!(yt.command("repeat", &json!({"on": true})).await.unwrap(), json!(true));
        assert_eq!(yt.state.lock().unwrap().current()["repeat"], true);
        assert_eq!(yt.state.lock().unwrap().snapshot(false)["repeat"], true);

        // Pausing / halting playback must preserve repeat setting.
        let _ = yt.halt(false).await;
        assert_eq!(yt.state.lock().unwrap().current()["repeat"], true);

        // Omitting `on` toggles repeat off.
        assert_eq!(yt.command("repeat", &json!({})).await.unwrap(), json!(false));
        assert_eq!(yt.state.lock().unwrap().current()["repeat"], false);
    }

    #[tokio::test]
    async fn buffering_transition_keeps_playing_track_and_related() {
        let host = Host::new(
            Arc::new(|_, _| Box::pin(async { Ok(json!({})) })),
            std::env::temp_dir().join("jarvis-yt-buffering-test"),
        );
        let yt = Arc::new(Youtube::new(host));
        {
            let mut st = yt.state.lock().unwrap();
            st.phase = Phase::Playing;
            st.track = Track {
                id: "dQw4w9WgXcQ".into(),
                title: "Test Track".into(),
                author: "Tester".into(),
            };
            st.stream = Some(Stream {
                url: reqwest::Url::parse("https://rr1---sn-test.googlevideo.com/videoplayback")
                    .unwrap(),
                agent: "test",
                client: "TVHTML5",
                length: 1000,
                duration: 120.0,
                ready: Instant::now(),
                itag: 251,
                bitrate: 160_000,
                loudness_db: None,
                available_summary: String::new(),
            });
            st.related.push_back(Track {
                id: "jNQXAC9IVRw".into(),
                title: "Next Related".into(),
                author: "Someone".into(),
            });
        }

        let gen_after = yt.halt_transition(42.0).await;
        assert_eq!(gen_after, 1);

        let cur = yt.state.lock().unwrap().current();
        assert_eq!(cur["playing"], true);
        assert_eq!(cur["active"], true);
        assert_eq!(cur["paused"], false);

        let snap = yt.state.lock().unwrap().snapshot(true);
        assert_eq!(snap["playing"], true);
        assert_eq!(snap["paused"], false);
        assert_eq!(snap["loading"], true);
        assert_eq!(snap["pos"], 42.0);
        assert_eq!(snap["track"]["ID"], "dQw4w9WgXcQ");
        assert_eq!(snap["next"][0]["ID"], "jNQXAC9IVRw");
    }

    #[tokio::test]
    async fn applying_a_replacement_keeps_queue_position_and_pause() {
        let dir = std::env::temp_dir().join(format!(
            "jarvis-yt-switch-test-{}",
            hex::encode(random::<8>().unwrap())
        ));
        let yt = Arc::new(Youtube::new(Host::new(
            Arc::new(|_, _| Box::pin(async { Err("Сеть отключена в тесте".into()) })),
            dir.clone(),
        )));
        yt.uncensored_enabled.store(true, Ordering::Release);
        let source = Stream {
            url: "http://127.0.0.1:9".parse().unwrap(),
            agent: "", client: "", length: 0, duration: 164.0, ready: Instant::now(),
            itag: 0, bitrate: 0, loudness_db: None, available_summary: String::new(),
        };

        for (original, replacement, paused) in [
            ("WOBqcF6PW_8", "apWlgn-nrEE", false),
            ("y6lDQfLIioU", "Vzy7u7I6Z0U", true),
        ] {
            let generation = {
                let mut state = yt.state.lock().unwrap();
                state.track = Track::from_id(original.into());
                state.stream = Some(source.clone());
                state.phase = if paused { Phase::Paused } else { Phase::Playing };
                state.pos = 32.0;
                state.queue = VecDeque::from([Track::from_id("queued12345".into())]);
                state.generation
            };
            yt.uncensored.set_mark(original, true, replacement).unwrap();
            let track = Track::from_id(replacement.into());
            yt.switch_replacement(generation.wrapping_add(1), original, Some(replacement.into()),
                track.clone(), source.clone()).await;
            assert_eq!(yt.state.lock().unwrap().track.id, original);

            yt.switch_replacement(generation, original, Some(replacement.into()), track, source.clone()).await;
            {
                let state = yt.state.lock().unwrap();
                assert_eq!(state.track.id, replacement);
                assert_eq!(state.censor_target(), original);
                assert_eq!(state.pos, 32.0);
                assert_eq!(state.queue[0].id, "queued12345");
                assert!(state.phase == if paused { Phase::Paused } else { Phase::Buffering });
                assert_eq!(state.task.is_some(), !paused);
            }
            yt.halt(false).await;
        }
        let _saved = yt.save_lock.lock().await;
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn pause_during_buffering_without_stream_stays_paused() {
        let host = Host::new(
            Arc::new(|_, _| Box::pin(async { Ok(json!({})) })),
            std::env::temp_dir().join("jarvis-yt-pause-buffer-test"),
        );
        let yt = Arc::new(Youtube::new(host));
        {
            let mut st = yt.state.lock().unwrap();
            st.phase = Phase::Buffering;
            st.track = Track {
                id: "dQw4w9WgXcQ".into(),
                title: "Test Track".into(),
                author: "Tester".into(),
            };
            st.pos = 15.0;
            st.stream = None;
        }

        let (was_active, _) = yt.halt(true).await;
        assert!(was_active);
        let cur = yt.state.lock().unwrap().current();
        assert_eq!(cur["paused"], true);
        assert_eq!(cur["active"], true);
        assert_eq!(cur["cur"]["ID"], "dQw4w9WgXcQ");
    }

    #[tokio::test]
    async fn saved_playlist_matching_shuffle_and_signed_out_guards() {
        let pls = vec![
            Playlist {
                id: "PL1".into(),
                title: "Lo-Fi Beats".into(),
                ..Default::default()
            },
            Playlist {
                id: "PL2".into(),
                title: "Музыка в машину".into(),
                ..Default::default()
            },
            Playlist {
                id: "PL3".into(),
                title: "Synthwave 2026".into(),
                ..Default::default()
            },
            Playlist {
                id: "PL4".into(),
                title: "Музыка".into(),
                ..Default::default()
            },
        ];
        assert_eq!(
            match_saved_playlist(&pls, "lo-fi beats").map(|p| p.id.as_str()),
            Some("PL1")
        );
        assert_eq!(
            match_saved_playlist(&pls, "lo fi").map(|p| p.id.as_str()),
            Some("PL1")
        );
        assert_eq!(
            match_saved_playlist(&pls, "в машину").map(|p| p.id.as_str()),
            Some("PL2")
        );
        assert_eq!(
            match_saved_playlist(&pls, "synth").map(|p| p.id.as_str()),
            Some("PL3")
        );
        assert_eq!(
            match_saved_playlist(&pls, "музыка").map(|p| p.id.as_str()),
            Some("PL4")
        );
        assert!(match_saved_playlist(&pls, "макробер музыка").is_none());
        assert!(match_saved_playlist(&pls, "джаз").is_none());

        let mut tracks: Vec<Track> = (0..10)
            .map(|i| Track {
                id: format!("id_{i}"),
                title: format!("Title {i}"),
                author: String::new(),
            })
            .collect();
        shuffle_tracks(&mut tracks);
        let mut ids: Vec<String> = tracks.iter().map(|t| t.id.clone()).collect();
        ids.sort();
        assert_eq!(
            ids,
            (0..10).map(|i| format!("id_{i}")).collect::<Vec<_>>()
        );

        let dir = std::env::temp_dir().join("jarvis-yt-lib-guard-test");
        let _ = std::fs::remove_dir_all(&dir);
        let host = Host::new(
            Arc::new(|method, _| {
                Box::pin(async move {
                    if method == "config.get" {
                        Ok(json!({"auth": {"refresh": "", "name": ""}}))
                    } else {
                        Ok(json!({}))
                    }
                })
            }),
            dir,
        );
        let yt = Arc::new(Youtube::new(host));
        let lib = yt.command("library", &json!({})).await.unwrap();
        assert_eq!(lib["signed_in"], false);

        let err = yt.command("play_liked", &json!({})).await.unwrap_err();
        assert!(err.contains("войдите"), "{err}");

        let bad_pl = yt
            .command("playlist_items", &json!({"id": "bad/id"}))
            .await
            .unwrap_err();
        assert!(bad_pl.contains("Неверный ID"), "{bad_pl}");
    }

    #[tokio::test]
    async fn manages_censored_tracks_without_playback_or_enabled_substitution() {
        let dir = std::env::temp_dir().join(format!(
            "jarvis-censored-list-test-{}",
            hex::encode(random::<8>().unwrap())
        ));
        let host = Host::new(
            Arc::new(|_, _| Box::pin(async { panic!("unexpected host call") })),
            dir.clone(),
        );
        let yt = Arc::new(Youtube::new(host));
        let original = "https://music.youtube.com/watch?v=original123";
        let invalid = json!({"id":"https://example.com/watch?v=original123","marked":true});
        assert!(yt.command("save_censored", &invalid).await.is_err());
        let list = yt
            .command("save_censored", &json!({"id":original,"marked":true}))
            .await
            .unwrap();
        assert_eq!(list["enabled"], false);
        assert_eq!(list["items"][0]["id"], "original123");
        assert!(list["items"][0]["replacement"].is_null());
        let edit = json!({"id":"original123","marked":true,"replacement":"explicit123"});
        yt.command("save_censored", &edit).await.unwrap();
        let list = yt.command("censored_list", &Value::Null).await.unwrap();
        assert_eq!(list["items"][0]["replacement"], "explicit123");
        let list = yt
            .command("save_censored", &json!({"id":"original123","marked":false}))
            .await
            .unwrap();
        assert_eq!(list["items"], json!([]));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn preserves_known_titles_in_play_id_and_tracks_liked_ids_in_snapshot() {
        let dir = std::env::temp_dir().join("jarvis-yt-like-meta-test");
        let _ = std::fs::remove_dir_all(&dir);
        let host = Host::new(
            Arc::new(|method, _| {
                Box::pin(async move {
                    if method == "config.get" {
                        Ok(json!({"auth": {"refresh": "", "name": ""}}))
                    } else {
                        Ok(json!({}))
                    }
                })
            }),
            dir,
        );
        let yt = Arc::new(Youtube::new(host));
        {
            let mut cache = yt.library_cache.lock().await;
            cache.liked = Some((
                Instant::now(),
                vec![Track {
                    id: "s0lMgCAmlgY".into(),
                    title: "ЗОМБИ".into(),
                    author: "Джарахов".into(),
                }],
            ));
            let mut st = yt.state.lock().unwrap();
            st.liked_ids.insert("s0lMgCAmlgY".into());
            st.liked_loaded = true;
            st.phase = Phase::Playing;
            st.track = Track {
                id: "s0lMgCAmlgY".into(),
                title: "ЗОМБИ".into(),
                author: "Джарахов".into(),
            };
        }
        let known = yt.lookup_known_track("s0lMgCAmlgY").await.unwrap();
        assert_eq!(known.title, "ЗОМБИ");
        assert_eq!(known.author, "Джарахов");

        let snap = yt.state.lock().unwrap().snapshot(true);
        assert_eq!(snap["liked"], true);
        assert_eq!(snap["liked_ids"], json!(["s0lMgCAmlgY"]));

        // When recording progress with missing title while history has real title, real title survives.
        {
            let mut st = yt.state.lock().unwrap();
            st.pos = 12.0;
            yt.record_progress(&mut st, false);
            st.track = Track {
                id: "s0lMgCAmlgY".into(),
                title: "s0lMgCAmlgY".into(),
                author: String::new(),
            };
            st.pos = 25.0;
            yt.record_progress(&mut st, false);
            let saved = &st.history["s0lMgCAmlgY"];
            assert_eq!(saved.track.title, "ЗОМБИ");
            assert_eq!(saved.track.author, "Джарахов");
        }
    }

    #[tokio::test]
    async fn switching_tracks_clears_stale_related_while_transition_preserves_it() {
        let dir = std::env::temp_dir().join("jarvis-yt-related-clear-test");
        let _ = std::fs::remove_dir_all(&dir);
        let host = Host::new(Arc::new(|_, _| Box::pin(async { Ok(json!({})) })), dir);
        let yt = Arc::new(Youtube::new(host));
        {
            let mut st = yt.state.lock().unwrap();
            st.phase = Phase::Playing;
            st.track = Track {
                id: "music000001".into(),
                title: "Music".into(),
                author: "Artist".into(),
            };
            st.related.push_back(Track {
                id: "music000002".into(),
                title: "Next Music".into(),
                author: "Artist".into(),
            });
        }
        // Seek/resume transition keeps existing related recommendations intact.
        let _ = yt.halt_transition(10.0).await;
        assert_eq!(yt.state.lock().unwrap().related.len(), 1);

        // Switching to a new track via play_id/play/resume resets related before launching.
        let (_, generation) = yt.halt(false).await;
        {
            let mut st = yt.state.lock().unwrap();
            if st.generation == generation {
                st.related.clear();
            }
        }
        assert!(yt.state.lock().unwrap().related.is_empty());
    }

    #[test]
    fn retries_stalled_output_once_without_changing_client() {
        assert_eq!(
            should_retry_playback(false, false, false, 0, "ANDROID_VR", media::OUTPUT_TIMEOUT),
            (true, false)
        );
        assert_eq!(
            should_retry_playback(true, true, true, 1, "TVHTML5", media::OUTPUT_TIMEOUT),
            (false, true)
        );
    }

    #[test]
    fn retries_403_via_tvhtml5_without_infinite_loop() {
        // Byte-0 403 on ANDROID_VR must switch to TVHTML5 immediately.
        assert_eq!(
            should_retry_playback(false, false, false, 0, "ANDROID_VR", "YouTube не отдал звук (403 Forbidden)"),
            (true, true)
        );
        // Byte-0 403 on TVHTML5 retries at most once (invalidating player cache), then stops.
        assert_eq!(
            should_retry_playback(false, false, true, 0, "TVHTML5", "YouTube не отдал звук (403 Forbidden)"),
            (true, true)
        );
        assert_eq!(
            should_retry_playback(false, false, true, 1, "TVHTML5", "YouTube не отдал звук (403 Forbidden)"),
            (false, false)
        );
        // Mid-stream 403 resumes up to retries < 3 and switches ANDROID_VR -> TVHTML5.
        assert_eq!(
            should_retry_playback(true, false, false, 0, "ANDROID_VR", "403 Forbidden"),
            (true, true)
        );
        assert_eq!(
            should_retry_playback(true, false, true, 3, "TVHTML5", "403 Forbidden"),
            (false, false)
        );
    }

    #[test]
    fn liked_disk_cache_round_trip() {
        let dir = std::env::temp_dir().join(format!(
            "yt-liked-cache-test-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let yt = Youtube::new(Host::new(
            Arc::new(|_, _| Box::pin(async { Ok(Value::Null) })),
            dir.clone(),
        ));
        assert!(yt.load_liked_disk_cache().is_none());
        let sample = vec![
            Track { id: "dQw4w9WgXcQ".into(), title: "Track 1".into(), author: "Artist 1".into() },
            Track { id: "9bZkp7q19f0".into(), title: "Track 2".into(), author: "Artist 2".into() },
        ];
        yt.save_liked_disk_cache(&sample);
        let loaded = yt.load_liked_disk_cache().expect("cached liked tracks");
        assert_eq!(loaded.len(), 2);
        assert_eq!(loaded[0].id, "dQw4w9WgXcQ");
        assert_eq!(loaded[1].title, "Track 2");
        yt.remove_liked_disk_cache();
        assert!(yt.load_liked_disk_cache().is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn stale_liked_fetch_does_not_write_disk_cache_after_clear() {
        let dir = std::env::temp_dir().join(format!("yt_liked_race_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let host = Host::new(
            Arc::new(|_, _| Box::pin(async { Ok(Value::Null) })),
            dir.clone(),
        );
        let yt = Arc::new(Youtube::new(host));
        let old_gen = yt.library_cache.lock().await.liked_gen;
        yt.clear_liked_cache_and_disk().await;
        let sample = vec![Track {
            id: "dQw4w9WgXcQ".into(),
            title: "Old account track".into(),
            author: "Artist".into(),
        }];
        yt.save_liked_disk_cache_if_gen(old_gen, &sample).await;
        assert!(yt.load_liked_disk_cache().is_none());
        let current_gen = yt.library_cache.lock().await.liked_gen;
        yt.save_liked_disk_cache_if_gen(current_gen, &sample).await;
        assert_eq!(yt.load_liked_disk_cache().map(|v| v.len()), Some(1));
        yt.clear_liked_cache_and_disk().await;
        assert!(yt.load_liked_disk_cache().is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn merge_tracks_front_preserves_tail_and_deduplicates() {
        let t = |id: &str| Track { id: id.into(), title: id.into(), author: String::new() };
        let merged = merge_tracks_front(vec![t("new1"), t("a"), t("b")], &[t("a"), t("c"), t("d")]);
        let ids: Vec<&str> = merged.iter().map(|x| x.id.as_str()).collect();
        assert_eq!(ids, vec!["new1", "a", "b", "c", "d"]);
    }

    #[test]
    fn reported_total_signals_more_only_while_growing() {
        assert_eq!(reported_total(15, SyncState::Growing), 16);
        assert_eq!(reported_total(1810, SyncState::Refreshing), 1810);
        assert_eq!(reported_total(1810, SyncState::Idle), 1810);
    }

    #[test]
    fn append_to_followed_queue_caps_at_100() {
        let dir = std::env::temp_dir().join(format!(
            "yt-queue-cap-test-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let yt = Youtube::new(Host::new(
            Arc::new(|_, _| Box::pin(async { Ok(Value::Null) })),
            dir,
        ));
        {
            let mut st = yt.state.lock().unwrap();
            st.generation = 7;
            st.playlist = true;
            st.track = Track { id: "t0".into(), ..Default::default() };
        }
        let batch: Vec<Track> = (1..=150)
            .map(|i| Track { id: format!("t{i}"), ..Default::default() })
            .collect();
        yt.append_to_followed_queue(Some(7), &batch);
        assert_eq!(yt.state.lock().unwrap().queue.len(), 100);
    }

    #[tokio::test]
    async fn process_runtime_without_legacy_and_config_keeps_music_anonymous_paths() {
        let data = std::env::temp_dir().join(format!(
            "jarvis-yt-process-runtime-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&data);
        std::fs::create_dir_all(&data).unwrap();
        let host = Host::new(
            Arc::new(|method, _| {
                Box::pin(async move {
                    match method.as_str() {
                        "legacy" => Err("Метод «legacy» недоступен плагину".into()),
                        "config.get" => Err("Метод «config.get» недоступен плагину".into()),
                        "config.set" => Err("Метод «config.set» недоступен плагину".into()),
                        "network" => Err("Нет сети".into()),
                        "music.state" | "music.play" => Ok(Value::Null),
                        _ => Err(format!("Метод «{method}» недоступен плагину")),
                    }
                })
            }),
            data.clone(),
        );
        let yt = Arc::new(Youtube::new(host));
        yt.init().await.unwrap();
        assert!(data.join(".migrated").is_file());
        assert_eq!(yt.command("state", &Value::Null).await.unwrap(), Value::Null);
        let snapshot = yt.music(json!({"op": "snapshot"})).await.unwrap();
        assert_eq!(snapshot["value"]["source"], "youtube");
        assert_eq!(snapshot["state"]["playing"], false);
        let account = yt.music(json!({"op": "account"})).await.unwrap();
        assert_eq!(account["value"]["set"], false);
        assert_eq!(account["value"]["account"]["signed_in"], false);
        assert!(yt.account.headers(false).await.unwrap().is_empty());
        assert!(!yt.account.is_signed_in().await);
        let search = yt
            .music(json!({"op": "search", "args": {"query": "dQw4w9WgXcQ"}}))
            .await
            .unwrap();
        assert_eq!(search["value"]["items"][0]["ID"], "dQw4w9WgXcQ");
        yt.stop().await;
        let _ = std::fs::remove_dir_all(&data);
    }

    #[test]
    fn supermix_and_similar_query_matching_avoids_song_titles() {
        assert!(is_supermix_query("супермикс"));
        assert!(is_supermix_query("Мой супермикс!"));
        assert!(is_supermix_query("моя волна"));
        assert!(is_supermix_query("Supermix"));
        assert!(!is_supermix_query("волна dj smash"));
        assert!(!is_supermix_query("макс корж"));

        assert!(is_similar_query("похожее"));
        assert!(is_similar_query("Включи похожую музыку"));
        assert!(is_similar_query("радио по этому треку"));
        assert!(is_similar_query("track radio"));
        assert!(!is_similar_query("похожие сны группа"));
    }

    #[test]
    fn filter_seed_tracks_excludes_current_track_and_deduplicates() {
        let t = |id: &str| Track { id: id.into(), title: id.into(), author: String::new() };
        let out = filter_seed_tracks(vec![t("seed1"), t("a"), t("b"), t("a"), t("seed1")], "seed1");
        let ids: Vec<&str> = out.iter().map(|x| x.id.as_str()).collect();
        assert_eq!(ids, vec!["a", "b"]);
    }
}

fn normalize_voice_phrase(q: &str) -> String {
    q.to_lowercase()
        .replace('ё', "е")
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

fn is_supermix_query(q: &str) -> bool {
    matches!(
        normalize_voice_phrase(q).as_str(),
        "супермикс"
            | "мой супермикс"
            | "включи супермикс"
            | "включи мой супермикс"
            | "моя волна"
            | "включи мою волну"
            | "волна"
            | "мои рекомендации"
            | "рекомендации для меня"
            | "персональный микс"
            | "supermix"
            | "my supermix"
    )
}

fn is_similar_query(q: &str) -> bool {
    matches!(
        normalize_voice_phrase(q).as_str(),
        "похожее"
            | "похожие"
            | "включи похожее"
            | "похожую музыку"
            | "включи похожую музыку"
            | "радио по этому треку"
            | "радио по треку"
            | "включи радио по этому треку"
            | "similar"
            | "track radio"
    )
}

fn filter_seed_tracks(tracks: Vec<Track>, seed: &str) -> Vec<Track> {
    let mut seen = HashSet::new();
    seen.insert(seed.to_string());
    tracks
        .into_iter()
        .filter(|t| !t.id.is_empty() && seen.insert(t.id.clone()))
        .collect()
}

fn should_retry_playback(
    sent: bool,
    reused_stream: bool,
    force_tv: bool,
    retries: u8,
    client: &str,
    err: &str,
) -> (bool, bool) {
    if err == media::OUTPUT_TIMEOUT {
        return (retries == 0, force_tv);
    }
    let is_403 = err.contains("(403") || err.contains("403 Forbidden");
    let transient = is_403 || err.contains("оборвалось");
    if retries >= 3 || !transient {
        return (false, false);
    }
    if sent || reused_stream {
        return (true, force_tv || client == "ANDROID_VR");
    }
    if is_403 {
        if client == "ANDROID_VR" && !force_tv {
            return (true, true);
        }
        if client == "TVHTML5" && retries == 0 {
            return (true, true);
        }
    }
    (false, false)
}
