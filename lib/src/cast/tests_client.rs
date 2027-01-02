use super::client::{
    CAST_SOURCE_CAPABILITIES, CAST_SOURCE_ID, CAST_SOURCE_KIND, CAST_VOLUME_ORIGIN, SystemClient,
    permission_denied,
};
use super::config::{CastConfig, CastState};
use super::lounge::{CastMessage, CastOut};
use super::session::{CastPhase, CastPlayer, CastPlayerState, CastSession, PlayerFuture};
use super::{CastManager, temp_dir};
use crate::Youtube;
use crate::remote::Track;
use jarvis_home_common::{Callback, Host};
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::TcpStream;

type Calls = Arc<Mutex<Vec<(String, Value)>>>;

struct LoungeEnvGuard {
    _lock: super::test_env::Lock,
    previous: Option<String>,
}

impl LoungeEnvGuard {
    fn dead() -> Self {
        let lock = super::test_env::lock();
        let key = "JARVIS_YOUTUBE_CAST_LOUNGE_BASE";
        let previous = std::env::var(key).ok();
        unsafe {
            std::env::set_var(key, "http://127.0.0.1:1");
        }
        Self {
            _lock: lock,
            previous,
        }
    }
}

impl Drop for LoungeEnvGuard {
    fn drop(&mut self) {
        let key = "JARVIS_YOUTUBE_CAST_LOUNGE_BASE";
        match &self.previous {
            Some(value) => unsafe {
                std::env::set_var(key, value);
            },
            None => unsafe {
                std::env::remove_var(key);
            },
        }
    }
}

fn recording_host<F>(handler: F) -> (Callback, Calls)
where
    F: Fn(&str, &Value) -> Result<Value, String> + Send + Sync + 'static,
{
    let calls: Calls = Arc::new(Mutex::new(Vec::new()));
    let calls_ref = calls.clone();
    let handler = Arc::new(handler);
    let callback: Callback = Arc::new(move |method, params| {
        calls_ref.lock().unwrap().push((method.clone(), params.clone()));
        let reply = handler(&method, &params);
        Box::pin(async move { reply })
    });
    (callback, calls)
}

fn calls_named(calls: &Calls, name: &str) -> Vec<Value> {
    calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(method, _)| method == name)
        .map(|(_, params)| params.clone())
        .collect()
}

fn calls_count(calls: &Calls, name: &str) -> usize {
    calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(method, _)| method == name)
        .count()
}

fn is_c0_call(method: &str) -> bool {
    method.starts_with("system.") || method == "net.status"
}

fn youtube_with<F>(handler: F) -> (Arc<Youtube>, PathBuf, Calls)
where
    F: Fn(&str, &Value) -> Result<Value, String> + Send + Sync + 'static,
{
    let dir = temp_dir("client-yt");
    std::fs::create_dir_all(&dir).unwrap();
    let (host, calls) = recording_host(handler);
    let yt = Arc::new(Youtube::new(Host::new(host, dir.clone())));
    (yt, dir, calls)
}

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

async fn wait_for<F: Fn() -> bool>(check: F) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    loop {
        if check() {
            return;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("условие не выполнилось за 4 с");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[derive(Clone, Debug, PartialEq)]
enum PlayerCall {
    Play,
    Pause,
    Resume,
    Stop,
}

struct TestPlayer {
    state: Mutex<CastPlayerState>,
    calls: Arc<Mutex<Vec<PlayerCall>>>,
}

impl TestPlayer {
    fn new(state: CastPlayerState) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(state),
            calls: Arc::new(Mutex::new(Vec::new())),
        })
    }

    fn set_state(&self, state: CastPlayerState) {
        *self.state.lock().unwrap() = state;
    }

    fn current(&self) -> CastPlayerState {
        self.state.lock().unwrap().clone()
    }

    fn calls(&self) -> Vec<PlayerCall> {
        self.calls.lock().unwrap().clone()
    }

    fn clear_calls(&self) {
        self.calls.lock().unwrap().clear();
    }
}

impl CastPlayer for TestPlayer {
    fn state(&self) -> CastPlayerState {
        self.state.lock().unwrap().clone()
    }

    fn play(&self, _tracks: Vec<Track>, _index: usize, _offset_secs: f64) -> PlayerFuture {
        self.state.lock().unwrap().phase = CastPhase::Playing;
        self.calls.lock().unwrap().push(PlayerCall::Play);
        Box::pin(async { Ok(()) })
    }

    fn update_queue(&self, _tracks: Vec<Track>) -> PlayerFuture {
        Box::pin(async { Ok(()) })
    }

    fn pause(&self) -> PlayerFuture {
        {
            let mut state = self.state.lock().unwrap();
            if state.phase != CastPhase::Idle {
                state.phase = CastPhase::Paused;
            }
        }
        self.calls.lock().unwrap().push(PlayerCall::Pause);
        Box::pin(async { Ok(()) })
    }

    fn resume(&self) -> PlayerFuture {
        {
            let mut state = self.state.lock().unwrap();
            if state.phase == CastPhase::Paused {
                state.phase = CastPhase::Playing;
            }
        }
        self.calls.lock().unwrap().push(PlayerCall::Resume);
        Box::pin(async { Ok(()) })
    }

    fn stop(&self) -> PlayerFuture {
        self.state.lock().unwrap().phase = CastPhase::Idle;
        self.calls.lock().unwrap().push(PlayerCall::Stop);
        Box::pin(async { Ok(()) })
    }

    fn next(&self) -> PlayerFuture {
        Box::pin(async { Ok(()) })
    }

    fn prev(&self) -> PlayerFuture {
        Box::pin(async { Ok(()) })
    }

    fn seek(&self, _secs: f64) -> PlayerFuture {
        Box::pin(async { Ok(()) })
    }
}

fn playing_state(track_id: &str) -> CastPlayerState {
    CastPlayerState {
        phase: CastPhase::Playing,
        track_id: track_id.to_string(),
        title: "Song".into(),
        author: "Artist".into(),
        pos: 12.5,
        dur: 180.0,
        queue_len: 1,
        played_len: 0,
        index: Some(0),
    }
}

fn session_with(player: Arc<TestPlayer>) -> (Arc<CastSession>, Arc<CastState>) {
    let config = CastConfig {
        enabled: true,
        name: "Test Cast".into(),
        port: 0,
        grace_sec: 20,
    };
    let state = Arc::new(CastState::new(&config));
    let session = CastSession::new(player, state.clone(), config.grace_sec);
    (session, state)
}

async fn mark_cast_driven(session: &CastSession) {
    session
        .handle(CastMessage {
            aid: 0,
            name: "play".into(),
            payload: None,
        })
        .await;
}

#[tokio::test]
async fn source_sync_registers_claims_updates_and_releases() {
    let (host, calls) = recording_host(|method, _params| match method {
        "system.source.register" => Ok(json!({"ok": true, "id": CAST_SOURCE_ID})),
        "system.source.update" => Ok(json!({"ok": true, "id": CAST_SOURCE_ID})),
        "system.source.claim" => Ok(json!({"granted": true, "id": CAST_SOURCE_ID})),
        "system.source.release" => Ok(json!({"released": true, "id": CAST_SOURCE_ID})),
        _ => Ok(json!({})),
    });
    let client = SystemClient::new(Some(host));
    let player = TestPlayer::new(playing_state("dQw4w9WgXcQ"));
    let (session, _state) = session_with(player.clone());
    mark_cast_driven(&session).await;

    client.sync_source(&session, "YaJarvis YouTube").await;
    let registers = calls_named(&calls, "system.source.register");
    assert_eq!(registers.len(), 1);
    let register = &registers[0];
    assert_eq!(register["id"], CAST_SOURCE_ID);
    assert_eq!(register["kind"], CAST_SOURCE_KIND);
    assert_eq!(register["name"], "YaJarvis YouTube");
    assert_eq!(register["title"], "Song");
    assert_eq!(register["artist"], "Artist");
    assert_eq!(register["album"], "");
    assert_eq!(register["state"], "playing");
    assert_eq!(register["playing"], true);
    assert_eq!(register["paused"], false);
    assert_eq!(register["position"], 13.0);
    assert_eq!(register["duration"], 180.0);
    assert_eq!(register["capabilities"], json!(CAST_SOURCE_CAPABILITIES));
    let claims = calls_named(&calls, "system.source.claim");
    assert_eq!(claims.len(), 1);
    assert_eq!(claims[0]["id"], CAST_SOURCE_ID);

    // Identical state (including rounded position) does not spam updates/claims.
    client.sync_source(&session, "YaJarvis YouTube").await;
    assert_eq!(calls_count(&calls, "system.source.update"), 0);
    assert_eq!(calls_count(&calls, "system.source.claim"), 1);

    // Pause → single update with paused state.
    let mut paused = playing_state("dQw4w9WgXcQ");
    paused.phase = CastPhase::Paused;
    player.set_state(paused);
    client.sync_source(&session, "YaJarvis YouTube").await;
    let updates = calls_named(&calls, "system.source.update");
    assert_eq!(updates.len(), 1);
    assert_eq!(updates[0]["state"], "paused");
    assert_eq!(updates[0]["paused"], true);
    assert_eq!(updates[0]["playing"], false);
    client.sync_source(&session, "YaJarvis YouTube").await;
    assert_eq!(calls_count(&calls, "system.source.update"), 1);
    assert_eq!(calls_count(&calls, "system.source.claim"), 1);

    // Idle → release and no further updates.
    player.set_state(CastPlayerState::default());
    client.sync_source(&session, "YaJarvis YouTube").await;
    let releases = calls_named(&calls, "system.source.release");
    assert_eq!(releases.len(), 1);
    assert_eq!(releases[0]["id"], CAST_SOURCE_ID);
    let total = calls.lock().unwrap().len();
    client.sync_source(&session, "YaJarvis YouTube").await;
    assert_eq!(calls.lock().unwrap().len(), total);
}

#[tokio::test]
async fn stale_source_release_does_not_unregister_new_epoch() {
    let (host, calls) = recording_host(|method, _params| match method {
        "system.source.register" => Ok(json!({"ok": true, "id": CAST_SOURCE_ID})),
        "system.source.update" => Ok(json!({"ok": true, "id": CAST_SOURCE_ID})),
        "system.source.claim" => Ok(json!({"granted": true, "id": CAST_SOURCE_ID})),
        "system.source.release" => Ok(json!({"released": true, "id": CAST_SOURCE_ID})),
        _ => Ok(json!({})),
    });
    let client = SystemClient::new(Some(host));
    let player = TestPlayer::new(playing_state("dQw4w9WgXcQ"));
    let (session, _state) = session_with(player);
    mark_cast_driven(&session).await;
    let old_epoch = client.source_epoch();
    client.sync_source(&session, "Cast").await;
    assert_eq!(calls_count(&calls, "system.source.register"), 1);

    // Новый старт инвалидирует отложенный release старого поколения.
    let new_epoch = client.begin_source_epoch();
    assert_ne!(new_epoch, old_epoch);
    client.release_source_for_epoch(old_epoch).await;
    assert_eq!(calls_count(&calls, "system.source.release"), 0);
    assert!(client.source_registered());

    // Release в актуальном поколении снимает источник.
    client.release_source_for_epoch(new_epoch).await;
    assert_eq!(calls_count(&calls, "system.source.release"), 1);
    assert!(!client.source_registered());
}

#[tokio::test]
async fn source_sync_ignores_idle_and_non_cast_playback() {
    let (host, calls) = recording_host(|_, _| Ok(json!({})));
    let client = SystemClient::new(Some(host));
    let player = TestPlayer::new(playing_state("dQw4w9WgXcQ"));
    let (session, _state) = session_with(player.clone());
    // Playing a track without cast_driven/senders/list is not a cast source.
    client.sync_source(&session, "Cast").await;
    player.set_state(CastPlayerState::default());
    mark_cast_driven(&session).await;
    client.sync_source(&session, "Cast").await;
    assert!(calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn permission_denied_disables_source_api_without_breaking_cast() {
    let (host, calls) = recording_host(|method, _params| match method {
        "system.source.register" => {
            Err("Метод «system.source.register» недоступен плагину".into())
        }
        _ => Ok(json!({})),
    });
    let client = SystemClient::new(Some(host));
    let player = TestPlayer::new(playing_state("dQw4w9WgXcQ"));
    let (session, _state) = session_with(player.clone());
    mark_cast_driven(&session).await;
    client.sync_source(&session, "Cast").await;
    assert!(!client.source_api_available());
    assert!(permission_denied(
        "Метод «system.source.register» недоступен плагину"
    ));
    assert!(!permission_denied(
        "источник «youtube-cast» не зарегистрирован"
    ));
    let count = calls.lock().unwrap().len();
    for _ in 0..5 {
        client.sync_source(&session, "Cast").await;
    }
    assert_eq!(calls.lock().unwrap().len(), count, "backoff must not hammer host");
    client.expire_source_retry();
    client.sync_source(&session, "Cast").await;
    assert_eq!(calls.lock().unwrap().len(), count + 1);

    // Cast still processes player commands while system.* source API is unavailable.
    session
        .handle(CastMessage {
            aid: 0,
            name: "pause".into(),
            payload: None,
        })
        .await;
    wait_for(|| player.calls().contains(&PlayerCall::Pause)).await;
    assert_eq!(player.current().phase, CastPhase::Paused);
}

#[tokio::test]
async fn source_update_not_registered_re_registers_next_sync() {
    let fail_update = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let fail_handler = fail_update.clone();
    let (host, calls) = recording_host(move |method, _params| match method {
        "system.source.register" => Ok(json!({"ok": true})),
        "system.source.update" => {
            if fail_handler.swap(false, Ordering::SeqCst) {
                Err(format!("источник «{CAST_SOURCE_ID}» не зарегистрирован"))
            } else {
                Ok(json!({"ok": true}))
            }
        }
        "system.source.claim" => Ok(json!({"granted": true})),
        _ => Ok(json!({})),
    });
    let client = SystemClient::new(Some(host));
    let player = TestPlayer::new(playing_state("dQw4w9WgXcQ"));
    let (session, _state) = session_with(player.clone());
    mark_cast_driven(&session).await;
    client.sync_source(&session, "Cast").await;
    assert_eq!(calls_count(&calls, "system.source.register"), 1);
    assert_eq!(calls_count(&calls, "system.source.claim"), 1);

    player.set_state(playing_state("bbbbbbbbbbb"));
    client.sync_source(&session, "Cast").await;
    assert_eq!(calls_count(&calls, "system.source.update"), 1);
    assert_eq!(calls_count(&calls, "system.source.register"), 2);
    assert_eq!(calls_count(&calls, "system.source.claim"), 2);

    client.sync_source(&session, "Cast").await;
    assert_eq!(calls_count(&calls, "system.source.update"), 1);
}

#[derive(Clone, Copy, Debug)]
enum ClaimReply {
    Error,
    Denied,
    Granted,
}

#[tokio::test]
async fn claim_failure_backs_off_and_retries_without_crash() {
    let replies = Arc::new(Mutex::new(VecDeque::from([
        ClaimReply::Error,
        ClaimReply::Denied,
        ClaimReply::Granted,
    ])));
    let replies_handler = replies.clone();
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_handler = attempts.clone();
    let (host, calls) = recording_host(move |method, _params| match method {
        "system.source.register" => Ok(json!({"ok": true})),
        "system.source.claim" => {
            attempts_handler.fetch_add(1, Ordering::SeqCst);
            match replies_handler.lock().unwrap().pop_front().unwrap() {
                ClaimReply::Error => Err("temporary claim failure".into()),
                ClaimReply::Denied => Ok(json!({"granted": false})),
                ClaimReply::Granted => Ok(json!({"granted": true})),
            }
        }
        _ => Ok(json!({})),
    });
    let client = SystemClient::new(Some(host));
    let player = TestPlayer::new(playing_state("dQw4w9WgXcQ"));
    let (session, _state) = session_with(player);
    mark_cast_driven(&session).await;

    client.sync_source(&session, "Cast").await;
    assert_eq!(calls_count(&calls, "system.source.claim"), 1);
    assert!(!client.source_claimed());
    // Immediate retry is suppressed by backoff.
    client.sync_source(&session, "Cast").await;
    assert_eq!(calls_count(&calls, "system.source.claim"), 1);

    // Denied grant (granted=false) also backs off and retries later.
    client.clear_claim_retry();
    client.sync_source(&session, "Cast").await;
    assert_eq!(calls_count(&calls, "system.source.claim"), 2);
    assert!(!client.source_claimed());
    client.sync_source(&session, "Cast").await;
    assert_eq!(calls_count(&calls, "system.source.claim"), 2);

    // Eventually granted once.
    client.clear_claim_retry();
    client.sync_source(&session, "Cast").await;
    assert_eq!(calls_count(&calls, "system.source.claim"), 3);
    assert!(client.source_claimed());
    client.sync_source(&session, "Cast").await;
    assert_eq!(calls_count(&calls, "system.source.claim"), 3);
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn source_preempt_pause_and_stop_only_our_source() {
    let (yt, dir, _calls) = youtube_with(|_, _| Ok(json!({})));
    let player = TestPlayer::new(playing_state("dQw4w9WgXcQ"));
    yt.cast().set_player(player.clone());
    mark_cast_driven(&yt.cast().session()).await;
    wait_for(|| player.calls().contains(&PlayerCall::Resume)).await;
    player.clear_calls();

    let started = Instant::now();
    let result = yt
        .handle_event(
            "source.preempt",
            &json!({"id": CAST_SOURCE_ID, "by": "voice", "reason": "voice", "action": "pause"}),
        )
        .await;
    let elapsed = started.elapsed();
    assert_eq!(result, Value::Null);
    assert!(
        elapsed < Duration::from_millis(1400),
        "preempt pause took {elapsed:?}"
    );
    assert_eq!(player.calls(), vec![PlayerCall::Pause]);
    assert!(
        yt.cast().session().cast_driven(),
        "preempt pause must not reset cast_driven"
    );
    assert!(yt.cast().session().preempted());

    // Foreign source id is ignored.
    player.clear_calls();
    player.set_state(playing_state("dQw4w9WgXcQ"));
    yt.handle_event(
        "source.preempt",
        &json!({"id": "other-source", "action": "pause"}),
    )
    .await;
    assert!(player.calls().is_empty());

    // Unknown action is ignored.
    yt.handle_event(
        "source.preempt",
        &json!({"id": CAST_SOURCE_ID, "action": "dance"}),
    )
    .await;
    assert!(player.calls().is_empty());

    // Stop preempt stops the player.
    yt.handle_event(
        "source.preempt",
        &json!({"id": CAST_SOURCE_ID, "by": "voice", "reason": "voice", "action": "stop"}),
    )
    .await;
    assert!(player.calls().contains(&PlayerCall::Stop));
    assert_eq!(player.current().phase, CastPhase::Idle);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn volume_get_set_validates_clamps_and_tracks_ducking() {
    let state = Arc::new(Mutex::new(json!({
        "percent": 42, "muted": false, "ducked": false
    })));
    let reply_override = Arc::new(Mutex::new(None::<i64>));
    let set_calls: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let state_handler = state.clone();
    let override_handler = reply_override.clone();
    let set_handler = set_calls.clone();
    let (host, _calls) = recording_host(move |method, params| match method {
        "system.volume.get" => Ok(state_handler.lock().unwrap().clone()),
        "system.volume.set" => {
            set_handler.lock().unwrap().push(params.clone());
            let requested = params["percent"].as_i64().unwrap_or(0);
            if let Some(override_percent) = *override_handler.lock().unwrap() {
                return Ok(json!({"percent": override_percent}));
            }
            *state_handler.lock().unwrap() = json!({
                "percent": requested, "muted": false, "ducked": false
            });
            Ok(json!({"percent": requested}))
        }
        _ => Ok(json!({})),
    });
    let client = SystemClient::new(Some(host));

    assert_eq!(client.volume_get().await.unwrap(), (42, false));
    // Ducked state must not leak the ducked percentage.
    *state.lock().unwrap() = json!({"percent": 12, "muted": true, "ducked": true});
    assert_eq!(client.volume_get().await.unwrap(), (42, true));
    assert_eq!(client.volume_effective(), (42, true));
    *state.lock().unwrap() = json!({"percent": 42, "muted": false, "ducked": false});
    assert_eq!(client.volume_get().await.unwrap(), (42, false));

    // Clamp >100 and pass origin "youtube".
    assert_eq!(client.volume_set(150).await.unwrap(), (100, false));
    {
        let sets = set_calls.lock().unwrap();
        let last = sets.last().unwrap();
        assert_eq!(last["percent"], 100);
        assert_eq!(last["origin"], CAST_VOLUME_ORIGIN);
    }
    assert_eq!(client.volume_effective(), (100, false));

    // Reply percent is honoured (e.g. kernel/rounding clamps differently).
    *reply_override.lock().unwrap() = Some(77);
    assert_eq!(client.volume_set(55).await.unwrap(), (77, false));
    assert_eq!(client.volume_effective(), (77, false));

    // Invalid get reply and set error return Err.
    let (bad_host, _) = recording_host(|method, _params| match method {
        "system.volume.get" => Ok(json!({"percent": 150, "muted": false, "ducked": false})),
        "system.volume.set" => Err("speakervol failed".into()),
        _ => Ok(json!({})),
    });
    let bad_client = SystemClient::new(Some(bad_host));
    assert!(bad_client.volume_get().await.is_err());
    assert!(bad_client.volume_set(30).await.is_err());
}

#[tokio::test]
async fn volume_set_before_first_snapshot_echoes_known_muted_state() {
    let (host, calls) = recording_host(|method, _params| match method {
        "system.volume.get" => Ok(json!({"percent": 30, "muted": true, "ducked": false})),
        "system.volume.set" => Ok(json!({"percent": 30})),
        _ => Ok(json!({})),
    });
    let client = SystemClient::new(Some(host));
    // setVolume до getVolume/volume.changed: muted берётся из снимка, а не из пустого кэша.
    assert_eq!(client.volume_set(30).await.unwrap(), (30, true));
    assert_eq!(calls_count(&calls, "system.volume.get"), 1);
    assert_eq!(client.volume_status(), Some((30, true)));

    // Если снимок недоступен, не выдумываем muted=false и не отмечаем состояние известным.
    let (bad_host, _bad_calls) = recording_host(|method, _params| match method {
        "system.volume.set" => Ok(json!({"percent": 30})),
        "system.volume.get" => Err("volume get failed".into()),
        _ => Ok(json!({})),
    });
    let bad_client = SystemClient::new(Some(bad_host));
    assert!(bad_client.volume_set(30).await.is_err());
    assert_eq!(bad_client.volume_status(), None);
}

#[tokio::test]
async fn volume_changed_notifies_external_and_suppresses_echo_and_ducking() {
    let state = Arc::new(Mutex::new(json!({
        "percent": 40, "muted": false, "ducked": false
    })));
    let state_handler = state.clone();
    let (host, _calls) = recording_host(move |method, params| match method {
        "system.volume.get" => Ok(state_handler.lock().unwrap().clone()),
        "system.volume.set" => {
            let percent = params["percent"].as_i64().unwrap_or(0);
            *state_handler.lock().unwrap() = json!({
                "percent": percent, "muted": false, "ducked": false
            });
            Ok(json!({"percent": percent}))
        }
        _ => Ok(json!({})),
    });
    let client = SystemClient::new(Some(host));
    assert_eq!(client.volume_get().await.unwrap(), (40, false));

    let player = TestPlayer::new(playing_state("dQw4w9WgXcQ"));
    let (session, _state) = session_with(player);
    let sent: Arc<Mutex<Vec<CastOut>>> = Arc::new(Mutex::new(Vec::new()));
    let sent_sink = sent.clone();
    session.set_outbox(Arc::new(move |msgs| {
        sent_sink.lock().unwrap().extend(msgs);
    }));
    session.set_ready(true);
    session
        .handle(CastMessage {
            aid: 0,
            name: "loungeStatus".into(),
            payload: Some(json!({"devices": r#"[{"type":"REMOTE_CONTROL"}]"#})),
        })
        .await;
    sent.lock().unwrap().clear();

    // Foreign change notifies senders with effective percent/muted.
    client.handle_volume_changed(
        &json!({"percent": 55, "muted": false, "origin": "system", "seq": 2}),
        &session,
    );
    {
        let msgs = sent.lock().unwrap();
        let volume = msgs
            .iter()
            .find(|message| message.name == "onVolumeChanged")
            .expect("onVolumeChanged для внешнего изменения");
        assert_eq!(volume.get("volume"), Some("55"));
        assert_eq!(volume.get("muted"), Some("false"));
    }
    assert_eq!(client.volume_effective(), (55, false));

    // Ducked event keeps last non-ducked percentage.
    tokio::time::sleep(Duration::from_millis(330)).await;
    sent.lock().unwrap().clear();
    client.handle_volume_changed(
        &json!({"percent": 8, "muted": true, "origin": "system", "seq": 3, "ducked": true}),
        &session,
    );
    {
        let msgs = sent.lock().unwrap();
        let volume = msgs
            .iter()
            .find(|message| message.name == "onVolumeChanged")
            .expect("onVolumeChanged для ducked-события");
        assert_eq!(volume.get("volume"), Some("55"));
        assert_eq!(volume.get("muted"), Some("true"));
    }
    assert_eq!(client.volume_effective(), (55, true));

    // Own-origin echo updates cache but is not sent back to the sender.
    sent.lock().unwrap().clear();
    client.handle_volume_changed(
        &json!({"percent": 60, "muted": false, "origin": CAST_VOLUME_ORIGIN, "seq": 4}),
        &session,
    );
    assert!(sent.lock().unwrap().is_empty());
    assert_eq!(client.volume_effective(), (60, false));

    // Foreign event within the own-set window is treated as echo too.
    assert_eq!(client.volume_set(70).await.unwrap(), (70, false));
    sent.lock().unwrap().clear();
    client.handle_volume_changed(
        &json!({"percent": 71, "muted": false, "origin": "system", "seq": 5}),
        &session,
    );
    assert!(sent.lock().unwrap().is_empty());

    // After the window expires external changes are forwarded again.
    tokio::time::sleep(Duration::from_millis(330)).await;
    client.clear_own_set();
    client.handle_volume_changed(
        &json!({"percent": 72, "muted": false, "origin": "system", "seq": 6}),
        &session,
    );
    let msgs = sent.lock().unwrap();
    assert!(
        msgs.iter()
            .any(|message| message.name == "onVolumeChanged"
                && message.get("volume") == Some("72"))
    );
}

#[tokio::test]
async fn manager_wires_volume_port_to_system_volume() {
    let _lounge = LoungeEnvGuard::dead();
    let state = Arc::new(Mutex::new(json!({
        "percent": 33, "muted": false, "ducked": false
    })));
    let state_handler = state.clone();
    let (host, calls) = recording_host(move |method, params| match method {
        "net.status" => Ok(json!({"iface":"wlan0","ipv4":"192.0.2.10","subnet":"192.0.2.0/24"})),
        "system.volume.get" => Ok(state_handler.lock().unwrap().clone()),
        "system.volume.set" => {
            let percent = params["percent"].as_i64().unwrap_or(0);
            *state_handler.lock().unwrap() = json!({
                "percent": percent, "muted": false, "ducked": false
            });
            Ok(json!({"percent": percent}))
        }
        _ => Ok(json!({})),
    });
    let dir = temp_dir("vol-wire");
    let manager = CastManager::new_with_services(dir.clone(), host);
    manager.configure(CastConfig {
        enabled: true,
        name: "Vol".into(),
        port: 0,
        grace_sec: 20,
    });
    wait_for(|| manager.status()["dial"] == true).await;
    let session = manager.session();
    session.set_ready(true);
    session
        .handle(CastMessage {
            aid: 0,
            name: "loungeStatus".into(),
            payload: Some(json!({"devices": r#"[{"type":"REMOTE_CONTROL"}]"#})),
        })
        .await;
    wait_for(|| {
        calls
            .lock()
            .unwrap()
            .iter()
            .any(|(method, _)| method == "system.volume.get")
    })
    .await;
    session
        .handle(CastMessage {
            aid: 0,
            name: "setVolume".into(),
            payload: Some(json!({"volume": 150})),
        })
        .await;
    wait_for(|| {
        calls
            .lock()
            .unwrap()
            .iter()
            .any(|(method, params)| {
                method == "system.volume.set"
                    && params["percent"] == 100
                    && params["origin"] == CAST_VOLUME_ORIGIN
            })
    })
    .await;
    manager.stop_and_wait().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn network_gate_waits_for_ipv4_then_starts_and_rebinds_on_net_changed() {
    let _lounge = LoungeEnvGuard::dead();
    let net = Arc::new(Mutex::new(
        json!({"iface":"wlan0","ipv4":null,"subnet":null}),
    ));
    let net_handler = net.clone();
    let (host, calls) = recording_host(move |method, _params| match method {
        "net.status" => Ok(net_handler.lock().unwrap().clone()),
        _ => Ok(json!({})),
    });
    let dir = temp_dir("net-gate");
    let port = free_port();
    let manager = CastManager::new_with_services(dir.clone(), host);
    manager.configure(CastConfig {
        enabled: true,
        name: "NetGate".into(),
        port,
        grace_sec: 20,
    });
    wait_for(|| {
        calls
            .lock()
            .unwrap()
            .iter()
            .any(|(method, _)| method == "net.status")
    })
    .await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    let status = manager.status();
    assert_eq!(status["enabled"], true);
    assert_eq!(status["dial"], false);
    assert_eq!(status["ssdp"], false);
    assert_eq!(status["session"], "waiting for network");

    // net.changed with ipv4 starts the servers.
    *net.lock().unwrap() = json!({"iface":"wlan0","ipv4":"192.0.2.10","subnet":"192.0.2.0/24"});
    manager.handle_net_changed(
        &json!({"iface":"wlan0","ipv4":"192.0.2.10","subnet":"192.0.2.0/24"}),
    );
    wait_for(|| manager.status()["dial"] == true).await;
    assert!(TcpStream::connect(("127.0.0.1", port)).await.is_ok());

    // net.changed while running rebinds; the DIAL port keeps responding.
    manager.handle_net_changed(
        &json!({"iface":"wlan0","ipv4":"192.0.2.11","subnet":"192.0.2.0/24"}),
    );
    wait_for(|| manager.status()["dial"] == true).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if TcpStream::connect(("127.0.0.1", port)).await.is_ok() {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("DIAL не отвечает после rebind");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    manager.stop_and_wait().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn network_gate_degrades_when_net_status_fails_or_lacks_ipv4() {
    let _lounge = LoungeEnvGuard::dead();
    for mode in ["error", "empty"] {
        let (host, _calls) = recording_host(move |method, _params| match method {
            "net.status" => {
                if mode == "error" {
                    Err("Метод «net.status» недоступен плагину".into())
                } else {
                    Ok(json!({}))
                }
            }
            _ => Ok(json!({})),
        });
        let dir = temp_dir(&format!("net-degrade-{mode}"));
        let port = free_port();
        let manager = CastManager::new_with_services(dir.clone(), host);
        manager.configure(CastConfig {
            enabled: true,
            name: "Degrade".into(),
            port,
            grace_sec: 20,
        });
        wait_for(|| manager.status()["dial"] == true).await;
        assert_eq!(manager.status()["enabled"], true, "{mode}");
        manager.stop_and_wait().await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[tokio::test]
async fn disabled_cast_makes_zero_c0_calls_and_events_return_null() {
    let (yt, dir, calls) = youtube_with(|_, _| Ok(json!({})));
    yt.configure(&serde_json::Map::new());
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !calls.lock().unwrap().iter().any(|(method, _)| is_c0_call(method)),
        "disabled cast must not call system.* host methods"
    );
    assert_eq!(
        yt.handle_event(
            "volume.changed",
            &json!({"percent": 40, "muted": false, "origin": "system", "seq": 1})
        )
        .await,
        Value::Null
    );
    assert_eq!(
        yt.handle_event(
            "source.changed",
            &json!({"reason": "registered", "source": {"id": CAST_SOURCE_ID}})
        )
        .await,
        Value::Null
    );
    assert_eq!(
        yt.handle_event(
            "source.changed",
            &json!({"reason": "registered", "source": {"id": "other"}})
        )
        .await,
        Value::Null
    );
    assert_eq!(
        yt.handle_event(
            "net.changed",
            &json!({"iface": "wlan0", "ipv4": "192.0.2.10"})
        )
        .await,
        Value::Null
    );
    assert_eq!(
        yt.handle_event(
            "source.preempt",
            &json!({"id": "other", "action": "pause"})
        )
        .await,
        Value::Null
    );
    assert_eq!(yt.handle_event("unknown.event", &json!({})).await, Value::Null);
    assert!(
        !calls.lock().unwrap().iter().any(|(method, _)| is_c0_call(method)),
        "events must not call system.* host methods when cast is disabled"
    );
    yt.stop().await;
    assert!(
        !calls.lock().unwrap().iter().any(|(method, _)| is_c0_call(method)),
        "stop of disabled cast must not call system.* host methods"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn cast_stop_and_stop_release_registered_source() {
    let _lounge = LoungeEnvGuard::dead();
    let (host, calls) = recording_host(|method, _params| match method {
        "net.status" => {
            Ok(json!({"iface":"wlan0","ipv4":"192.0.2.10","subnet":"192.0.2.0/24"}))
        }
        "system.source.register" => Ok(json!({"ok": true, "id": CAST_SOURCE_ID})),
        "system.source.claim" => Ok(json!({"granted": true, "id": CAST_SOURCE_ID})),
        "system.source.update" => Ok(json!({"ok": true, "id": CAST_SOURCE_ID})),
        "system.source.release" => Ok(json!({"released": true, "id": CAST_SOURCE_ID})),
        _ => Ok(json!({})),
    });
    let dir = temp_dir("source-release");
    std::fs::create_dir_all(&dir).unwrap();
    let yt = Arc::new(Youtube::new(Host::new(host, dir.clone())));
    let player = TestPlayer::new(playing_state("dQw4w9WgXcQ"));
    yt.cast().set_player(player.clone());
    let port = free_port();
    let mut settings = serde_json::Map::new();
    settings.insert("cast_enabled".into(), json!(true));
    settings.insert("cast_name".into(), json!("Release Test"));
    settings.insert("cast_port".into(), json!(port));
    settings.insert("cast_grace_sec".into(), json!(0));
    yt.configure(&settings);
    wait_for(|| yt.cast_status()["dial"] == true).await;
    mark_cast_driven(&yt.cast().session()).await;
    wait_for(|| calls_count(&calls, "system.source.register") >= 1).await;
    wait_for(|| calls_count(&calls, "system.source.claim") >= 1).await;
    yt.cast_stop().await;
    assert!(
        calls
            .lock()
            .unwrap()
            .iter()
            .any(|(method, params)| method == "system.source.release"
                && params["id"] == CAST_SOURCE_ID),
        "cast_stop must release the source"
    );
    assert_eq!(yt.cast_status()["dial"], false);

    // Restart and verify stop() releases too.
    yt.configure(&settings);
    wait_for(|| yt.cast_status()["dial"] == true).await;
    mark_cast_driven(&yt.cast().session()).await;
    wait_for(|| calls_count(&calls, "system.source.register") >= 2).await;
    yt.stop().await;
    let releases = calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(method, params)| {
            method == "system.source.release" && params["id"] == CAST_SOURCE_ID
        })
        .count();
    assert!(releases >= 2, "stop must release the source (releases={releases})");
    let _ = std::fs::remove_dir_all(&dir);
}
