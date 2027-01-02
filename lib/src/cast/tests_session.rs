use super::config::{CastConfig, CastState};
use super::lounge::{CastMessage, CastOut};
use super::session::{
    CastPhase, CastPlayer, CastPlayerState, CastSession, GetVolumeFn, PlayerFuture, SetVolumeFn,
    TracksFuture, cast_status_code,
};
use crate::remote::Track;
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::watch;

#[derive(Clone, Debug, PartialEq)]
enum PlayerCall {
    Play {
        tracks: Vec<Track>,
        index: usize,
        offset: f64,
    },
    UpdateQueue(Vec<Track>),
    Pause,
    Resume,
    Stop,
    Next,
    Prev,
    Seek(f64),
}

type EnrichFn = Arc<dyn Fn(Vec<Track>) -> Vec<Track> + Send + Sync>;

struct FakePlayer {
    state: Mutex<CastPlayerState>,
    calls: Arc<Mutex<Vec<PlayerCall>>>,
    enrich: Option<EnrichFn>,
}

impl FakePlayer {
    fn new(state: CastPlayerState) -> Arc<Self> {
        Self::with_enrich(state, None)
    }

    fn with_enrich(state: CastPlayerState, enrich: Option<EnrichFn>) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(state),
            calls: Arc::new(Mutex::new(Vec::new())),
            enrich,
        })
    }

    fn set_state(&self, state: CastPlayerState) {
        *self.state.lock().unwrap() = state;
    }

    fn calls(&self) -> Vec<PlayerCall> {
        self.calls.lock().unwrap().clone()
    }

    fn push(&self, call: PlayerCall) {
        self.calls.lock().unwrap().push(call);
    }
}

impl CastPlayer for FakePlayer {
    fn state(&self) -> CastPlayerState {
        self.state.lock().unwrap().clone()
    }

    fn play(&self, tracks: Vec<Track>, index: usize, offset_secs: f64) -> PlayerFuture {
        if let Some(track) = tracks.get(index) {
            let mut state = self.state.lock().unwrap();
            state.phase = CastPhase::Playing;
            state.track_id = track.id.clone();
            state.title = track.title.clone();
            state.author = track.author.clone();
            state.pos = offset_secs;
            state.played_len = index;
            state.index = Some(index);
        }
        self.push(PlayerCall::Play {
            tracks,
            index,
            offset: offset_secs,
        });
        Box::pin(async { Ok(()) })
    }

    fn update_queue(&self, tracks: Vec<Track>) -> PlayerFuture {
        self.push(PlayerCall::UpdateQueue(tracks));
        Box::pin(async { Ok(()) })
    }

    fn pause(&self) -> PlayerFuture {
        let mut state = self.state.lock().unwrap();
        if state.phase != CastPhase::Idle {
            state.phase = CastPhase::Paused;
        }
        drop(state);
        self.push(PlayerCall::Pause);
        Box::pin(async { Ok(()) })
    }

    fn resume(&self) -> PlayerFuture {
        let mut state = self.state.lock().unwrap();
        if state.phase == CastPhase::Paused {
            state.phase = CastPhase::Playing;
        }
        drop(state);
        self.push(PlayerCall::Resume);
        Box::pin(async { Ok(()) })
    }

    fn stop(&self) -> PlayerFuture {
        self.state.lock().unwrap().phase = CastPhase::Idle;
        self.push(PlayerCall::Stop);
        Box::pin(async { Ok(()) })
    }

    fn next(&self) -> PlayerFuture {
        self.push(PlayerCall::Next);
        Box::pin(async { Ok(()) })
    }

    fn prev(&self) -> PlayerFuture {
        self.push(PlayerCall::Prev);
        Box::pin(async { Ok(()) })
    }

    fn seek(&self, secs: f64) -> PlayerFuture {
        self.state.lock().unwrap().pos = secs;
        self.push(PlayerCall::Seek(secs));
        Box::pin(async { Ok(()) })
    }

    fn enrich_tracks(&self, tracks: Vec<Track>) -> TracksFuture {
        let tracks = match &self.enrich {
            Some(enrich) => enrich(tracks),
            None => tracks,
        };
        Box::pin(async move { tracks })
    }
}

struct DelayedPlayer {
    calls: Arc<Mutex<Vec<&'static str>>>,
}

impl DelayedPlayer {
    fn delayed(calls: Arc<Mutex<Vec<&'static str>>>, name: &'static str, ms: u64) -> PlayerFuture {
        Box::pin(async move {
            tokio::time::sleep(Duration::from_millis(ms)).await;
            calls.lock().unwrap().push(name);
            Ok(())
        })
    }
}

impl CastPlayer for DelayedPlayer {
    fn state(&self) -> CastPlayerState {
        CastPlayerState::default()
    }

    fn play(&self, _tracks: Vec<Track>, _index: usize, _offset_secs: f64) -> PlayerFuture {
        DelayedPlayer::delayed(self.calls.clone(), "play", 0)
    }

    fn update_queue(&self, _tracks: Vec<Track>) -> PlayerFuture {
        Box::pin(async { Ok(()) })
    }

    fn pause(&self) -> PlayerFuture {
        DelayedPlayer::delayed(self.calls.clone(), "pause", 10)
    }

    fn resume(&self) -> PlayerFuture {
        DelayedPlayer::delayed(self.calls.clone(), "resume", 120)
    }

    fn stop(&self) -> PlayerFuture {
        DelayedPlayer::delayed(self.calls.clone(), "stop", 0)
    }

    fn next(&self) -> PlayerFuture {
        DelayedPlayer::delayed(self.calls.clone(), "next", 0)
    }

    fn prev(&self) -> PlayerFuture {
        DelayedPlayer::delayed(self.calls.clone(), "prev", 0)
    }

    fn seek(&self, _secs: f64) -> PlayerFuture {
        DelayedPlayer::delayed(self.calls.clone(), "seek", 0)
    }
}

struct Harness {
    session: Arc<CastSession>,
    player: Arc<FakePlayer>,
    sent: Arc<Mutex<Vec<CastOut>>>,
    state: Arc<CastState>,
}

impl Harness {
    fn new(player_state: CastPlayerState, grace: u64) -> Self {
        Self::with_enrich(player_state, grace, None)
    }

    fn with_enrich(player_state: CastPlayerState, grace: u64, enrich: Option<EnrichFn>) -> Self {
        let player = FakePlayer::with_enrich(player_state, enrich);
        let config = CastConfig {
            enabled: true,
            name: "Test".into(),
            port: 0,
            grace_sec: grace,
        };
        let state = Arc::new(CastState::new(&config));
        let session = CastSession::new(player.clone(), state.clone(), grace);
        let sent = Arc::new(Mutex::new(Vec::new()));
        let sink = sent.clone();
        session.set_outbox(Arc::new(move |msgs| {
            sink.lock().unwrap().extend(msgs);
        }));
        Self {
            session,
            player,
            sent,
            state,
        }
    }

    fn sent(&self) -> Vec<CastOut> {
        self.sent.lock().unwrap().clone()
    }

    fn clear_sent(&self) {
        self.sent.lock().unwrap().clear();
    }
}

fn playing_state(track_id: &str) -> CastPlayerState {
    CastPlayerState {
        phase: CastPhase::Playing,
        track_id: track_id.to_string(),
        title: "Title".into(),
        author: "Author".into(),
        pos: 12.5,
        dur: 180.0,
        queue_len: 2,
        played_len: 1,
        index: Some(1),
    }
}

fn message(name: &str, payload: Option<Value>) -> CastMessage {
    CastMessage {
        aid: 0,
        name: name.to_string(),
        payload,
    }
}

async fn wait_for<F: Fn() -> bool>(check: F) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if check() {
            return;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("условие не выполнилось за 3 с");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn find<'a>(msgs: &'a [CastOut], name: &str) -> &'a CastOut {
    msgs.iter()
        .find(|message| message.name == name)
        .unwrap_or_else(|| panic!("нет сообщения {name}"))
}

#[test]
fn cast_status_mapping_matches_go() {
    let state = |phase, queue_len, played_len, index| CastPlayerState {
        phase,
        queue_len,
        played_len,
        index,
        ..Default::default()
    };
    assert_eq!(cast_status_code(&state(CastPhase::Playing, 1, 0, None)), 1);
    assert_eq!(cast_status_code(&state(CastPhase::Paused, 1, 0, None)), 2);
    assert_eq!(cast_status_code(&state(CastPhase::Loading, 1, 0, None)), 3);
    assert_eq!(cast_status_code(&state(CastPhase::Buffering, 1, 0, None)), 3);
    assert_eq!(cast_status_code(&state(CastPhase::Idle, 1, 0, None)), 4);
    assert_eq!(cast_status_code(&state(CastPhase::Idle, 0, 1, None)), 4);
    assert_eq!(cast_status_code(&state(CastPhase::Idle, 0, 0, Some(0))), 4);
    assert_eq!(cast_status_code(&state(CastPhase::Idle, 0, 0, None)), -1);
}

#[tokio::test]
async fn lounge_status_counts_devices_and_reports_state() {
    let harness = Harness::new(playing_state("dQw4w9WgXcQ"), 0);
    let devices = r#"[{"type":"REMOTE_CONTROL","id":"a"},{"type":"LOUNGE_SCREEN","id":"b"}]"#;
    harness
        .session
        .handle(message(
            "loungeStatus",
            Some(json!({"devices": devices})),
        ))
        .await;
    assert_eq!(harness.session.senders(), 1);
    assert_eq!(harness.state.senders(), 1);
    let sent = harness.sent();
    let names: Vec<&str> = sent.iter().map(|message| message.name.as_str()).collect();
    assert_eq!(
        names,
        vec![
            "onHasPreviousNextChanged",
            "nowPlaying",
            "onStateChange",
            "onAutoplayModeChanged",
            "onVolumeChanged"
        ]
    );
    let nav = find(&sent, "onHasPreviousNextChanged");
    assert_eq!(nav.get("hasPrevious"), Some("true"));
    assert_eq!(nav.get("hasNext"), Some("true"));
    let now = find(&sent, "nowPlaying");
    assert_eq!(now.get("videoId"), Some("dQw4w9WgXcQ"));
    assert_eq!(now.get("currentTime"), Some("12.500"));
    assert_eq!(now.get("duration"), Some("180"));
    assert_eq!(now.get("state"), Some("1"));
    assert_eq!(now.get("cpn"), Some("jarcast"));
    assert_eq!(now.get("loadedTime"), Some("180"));
    assert_eq!(now.get("seekableStartTime"), Some("0"));
    assert_eq!(now.get("seekableEndTime"), Some("180"));
    let state_change = find(&sent, "onStateChange");
    assert_eq!(state_change.get("state"), Some("1"));
    assert_eq!(state_change.get("currentTime"), Some("12.500"));
    let autoplay = find(&sent, "onAutoplayModeChanged");
    assert_eq!(autoplay.get("autoplayMode"), Some("UNSUPPORTED"));
    let volume = find(&sent, "onVolumeChanged");
    assert_eq!(volume.get("volume"), Some("0"));
    assert_eq!(volume.get("muted"), Some("false"));

    harness
        .session
        .handle(message("loungeStatus", Some(json!({"devices": "[]"}))))
        .await;
    assert_eq!(harness.session.senders(), 0);
    assert_eq!(harness.state.senders(), 0);

    harness
        .session
        .handle(message("remoteConnected", None))
        .await;
    assert_eq!(harness.session.senders(), 1);
    assert_eq!(harness.state.senders(), 1);
    harness
        .session
        .handle(message("remoteDisconnected", None))
        .await;
    assert_eq!(harness.session.senders(), 0);
    assert_eq!(harness.state.senders(), 0);
}

#[tokio::test]
async fn set_playlist_plays_target_and_repeated_only_updates_queue() {
    let harness = Harness::new(CastPlayerState::default(), 0);
    let payload = json!({
        "listId": "RDAMVM1",
        "videoIds": "dQw4w9WgXcQ,kJQP7kiw5Fk,invalid",
        "currentIndex": "1",
        "videoId": "kJQP7kiw5Fk",
        "currentTime": "12.5"
    });
    harness
        .session
        .handle(message("setPlaylist", Some(payload.clone())))
        .await;
    wait_for(|| {
        harness
            .player
            .calls()
            .iter()
            .any(|call| matches!(call, PlayerCall::Play { .. }))
    })
    .await;
    let calls = harness.player.calls();
    let Some(PlayerCall::Play {
        tracks,
        index,
        offset,
    }) = calls
        .iter()
        .find(|call| matches!(call, PlayerCall::Play { .. }))
    else {
        panic!("нет Play");
    };
    assert_eq!(
        tracks.iter().map(|track| track.id.as_str()).collect::<Vec<_>>(),
        vec!["dQw4w9WgXcQ", "kJQP7kiw5Fk"]
    );
    assert_eq!(*index, 1);
    assert_eq!(*offset, 12.5);
    assert_eq!(harness.session.list_id(), "RDAMVM1");
    assert!(harness.session.cast_driven());
    assert_eq!(harness.session.tracks().len(), 2);

    // Повторный setPlaylist того же трека пока он играет → только update_queue.
    harness
        .session
        .handle(message("setPlaylist", Some(payload.clone())))
        .await;
    wait_for(|| {
        harness
            .player
            .calls()
            .iter()
            .any(|call| matches!(call, PlayerCall::UpdateQueue(_)))
    })
    .await;
    let calls = harness.player.calls();
    assert_eq!(
        calls
            .iter()
            .filter(|call| matches!(call, PlayerCall::Play { .. }))
            .count(),
        1
    );
    assert_eq!(
        calls
            .iter()
            .filter(|call| matches!(call, PlayerCall::UpdateQueue(_)))
            .count(),
        1
    );

    harness
        .session
        .handle(message("updatePlaylist", Some(payload)))
        .await;
    wait_for(|| {
        harness
            .player
            .calls()
            .iter()
            .filter(|call| matches!(call, PlayerCall::UpdateQueue(_)))
            .count()
            == 2
    })
    .await;
}

#[tokio::test]
async fn set_playlist_uses_video_id_and_skips_small_offset() {
    let harness = Harness::new(CastPlayerState::default(), 0);
    let video_ids = ["dQw4w9WgXcQ", "kJQP7kiw5Fk"].join(",");
    let payload = json!({
        "listId": "L1",
        "videoIds": video_ids,
        "currentIndex": "0",
        "videoId": "kJQP7kiw5Fk",
        "currentTime": "0.5"
    });
    harness
        .session
        .handle(message("setPlaylist", Some(payload)))
        .await;
    wait_for(|| {
        harness
            .player
            .calls()
            .iter()
            .any(|call| matches!(call, PlayerCall::Play { .. }))
    })
    .await;
    let calls = harness.player.calls();
    let Some(PlayerCall::Play { index, offset, .. }) = calls
        .iter()
        .find(|call| matches!(call, PlayerCall::Play { .. }))
    else {
        panic!("нет Play");
    };
    assert_eq!(*index, 1);
    assert_eq!(*offset, 0.0);
}

#[tokio::test]
async fn set_playlist_clamps_nonfinite_or_huge_current_time() {
    for bad in ["inf", "-inf", "NaN", "7201", "999999"] {
        let harness = Harness::new(CastPlayerState::default(), 0);
        let payload = json!({
            "listId": "L1",
            "videoIds": "dQw4w9WgXcQ",
            "currentIndex": "0",
            "videoId": "dQw4w9WgXcQ",
            "currentTime": bad
        });
        harness
            .session
            .handle(message("setPlaylist", Some(payload)))
            .await;
        wait_for(|| {
            harness
                .player
                .calls()
                .iter()
                .any(|call| matches!(call, PlayerCall::Play { .. }))
        })
        .await;
        let calls = harness.player.calls();
        let Some(PlayerCall::Play { offset, .. }) = calls
            .iter()
            .find(|call| matches!(call, PlayerCall::Play { .. }))
        else {
            panic!("нет Play");
        };
        assert_eq!(*offset, 0.0, "currentTime {bad} должен дать offset 0");
    }
    let harness = Harness::new(CastPlayerState::default(), 0);
    let payload = json!({
        "listId": "L1",
        "videoIds": "dQw4w9WgXcQ",
        "currentIndex": "0",
        "videoId": "dQw4w9WgXcQ",
        "currentTime": "90"
    });
    harness
        .session
        .handle(message("setPlaylist", Some(payload)))
        .await;
    wait_for(|| {
        harness
            .player
            .calls()
            .iter()
            .any(|call| matches!(call, PlayerCall::Play { .. }))
    })
    .await;
    let calls = harness.player.calls();
    let Some(PlayerCall::Play { offset, .. }) = calls
        .iter()
        .find(|call| matches!(call, PlayerCall::Play { .. }))
    else {
        panic!("нет Play");
    };
    assert_eq!(*offset, 90.0);
}

#[tokio::test]
async fn player_commands_execute_in_message_order() {
    let calls: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let player: Arc<dyn CastPlayer> = Arc::new(DelayedPlayer {
        calls: calls.clone(),
    });
    let config = CastConfig {
        enabled: true,
        name: "Order".into(),
        port: 0,
        grace_sec: 0,
    };
    let state = Arc::new(CastState::new(&config));
    let session = CastSession::new(player, state, 0);
    session.handle(message("play", None)).await;
    session.handle(message("pause", None)).await;
    wait_for(|| calls.lock().unwrap().len() == 2).await;
    assert_eq!(
        *calls.lock().unwrap(),
        vec!["resume", "pause"],
        "команды плеера должны исполняться последовательно в порядке сообщений"
    );
}

#[tokio::test]
async fn transport_messages_call_player() {
    let harness = Harness::new(playing_state("dQw4w9WgXcQ"), 0);
    for (name, expected) in [
        ("play", "resume"),
        ("pause", "pause"),
        ("next", "next"),
        ("previous", "prev"),
    ] {
        harness.session.handle(message(name, None)).await;
        wait_for(|| {
            harness.player.calls().iter().any(|call| match (call, expected) {
                (PlayerCall::Resume, "resume") => true,
                (PlayerCall::Pause, "pause") => true,
                (PlayerCall::Next, "next") => true,
                (PlayerCall::Prev, "prev") => true,
                _ => false,
            })
        })
        .await;
    }
    let list = json!({
        "listId": "L1",
        "videoIds": "dQw4w9WgXcQ",
        "currentIndex": "0",
        "videoId": "dQw4w9WgXcQ",
        "currentTime": "0"
    });
    harness
        .session
        .handle(message("updatePlaylist", Some(list)))
        .await;
    assert_eq!(harness.session.list_id(), "L1");
    assert!(harness.session.cast_driven());
    harness.session.handle(message("stopVideo", None)).await;
    wait_for(|| {
        harness
            .player
            .calls()
            .iter()
            .any(|call| matches!(call, PlayerCall::Stop))
    })
    .await;
    assert_eq!(harness.session.list_id(), "");
    assert!(!harness.session.cast_driven());
}

#[tokio::test]
async fn seek_to_sends_immediate_ack_and_seeks_player() {
    let harness = Harness::new(playing_state("dQw4w9WgXcQ"), 0);
    harness
        .session
        .handle(message("seekTo", Some(json!({"newTime": "42.5"}))))
        .await;
    let sent = harness.sent();
    let ack = find(&sent, "onStateChange");
    assert_eq!(ack.get("state"), Some("3"));
    assert_eq!(ack.get("currentTime"), Some("42.500"));
    assert_eq!(ack.get("duration"), Some("180"));
    wait_for(|| {
        harness
            .player
            .calls()
            .iter()
            .any(|call| matches!(call, PlayerCall::Seek(_)))
    })
    .await;
    let calls = harness.player.calls();
    assert!(calls.iter().any(|call| matches!(call, PlayerCall::Seek(value) if (*value - 42.5).abs() < 0.001)));

    harness
        .session
        .handle(message("seekTo", Some(json!({"newTime": "99999"}))))
        .await;
    harness
        .session
        .handle(message("seekTo", Some(json!({"newTime": "-1"}))))
        .await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        harness
            .player
            .calls()
            .iter()
            .filter(|call| matches!(call, PlayerCall::Seek(_)))
            .count(),
        1
    );
}

#[tokio::test]
async fn volume_get_set_and_fallback() {
    let harness = Harness::new(CastPlayerState::default(), 0);
    let set_values = Arc::new(Mutex::new(Vec::new()));
    let set_sink = set_values.clone();
    let get: GetVolumeFn = Arc::new(|| Box::pin(async { Ok((37, true)) }));
    let set: SetVolumeFn = Arc::new(move |percent| {
        let sink = set_sink.clone();
        Box::pin(async move {
            sink.lock().unwrap().push(percent);
            Ok((percent, false))
        })
    });
    harness.session.set_volume_port(get, set);
    harness
        .session
        .handle(message("getVolume", None))
        .await;
    let sent = harness.sent();
    let volume = find(&sent, "onVolumeChanged");
    assert_eq!(volume.get("volume"), Some("37"));
    assert_eq!(volume.get("muted"), Some("true"));
    for (input, expected) in [("150", 100u8), ("-5", 0), ("50", 50)] {
        harness
            .session
            .handle(message("setVolume", Some(json!({"volume": input}))))
            .await;
        wait_for(|| set_values.lock().unwrap().last() == Some(&expected)).await;
    }
    assert_eq!(*set_values.lock().unwrap(), vec![100, 0, 50]);
    harness
        .session
        .handle(message("setVolume", Some(json!({"volume": "bad"}))))
        .await;

    let fallback = Harness::new(CastPlayerState::default(), 0);
    fallback
        .session
        .handle(message("getVolume", None))
        .await;
    let sent = fallback.sent();
    let volume = find(&sent, "onVolumeChanged");
    assert_eq!(volume.get("volume"), Some("0"));
    assert_eq!(volume.get("muted"), Some("false"));
}

async fn attach_sender(harness: &Harness) {
    harness.session.set_ready(true);
    let devices = r#"[{"type":"REMOTE_CONTROL"}]"#;
    harness
        .session
        .handle(message("loungeStatus", Some(json!({"devices": devices}))))
        .await;
    harness.clear_sent();
}

#[tokio::test]
async fn set_volume_echoes_applied_percent_to_sender() {
    let harness = Harness::new(playing_state("dQw4w9WgXcQ"), 0);
    attach_sender(&harness).await;
    let set_values = Arc::new(Mutex::new(Vec::new()));
    let set_sink = set_values.clone();
    let get: GetVolumeFn = Arc::new(|| Box::pin(async { Ok((50, false)) }));
    let set: SetVolumeFn = Arc::new(move |percent| {
        let sink = set_sink.clone();
        Box::pin(async move {
            sink.lock().unwrap().push(percent);
            Ok((55, false))
        })
    });
    harness.session.set_volume_port(get, set);
    harness
        .session
        .handle(message("setVolume", Some(json!({"volume": 55}))))
        .await;
    wait_for(|| {
        harness
            .sent()
            .iter()
            .any(|out| out.name == "onVolumeChanged" && out.get("volume") == Some("55"))
    })
    .await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(*set_values.lock().unwrap(), vec![55]);
    let sent = harness.sent();
    let acks: Vec<_> = sent
        .iter()
        .filter(|out| out.name == "onVolumeChanged")
        .collect();
    assert_eq!(acks.len(), 1, "ожидалось ровно одно эхо: {acks:?}");
    assert_eq!(acks[0].get("volume"), Some("55"));
    assert_eq!(acks[0].get("muted"), Some("false"));
}

#[tokio::test]
async fn set_volume_echoes_core_rounded_applied_value() {
    let harness = Harness::new(playing_state("dQw4w9WgXcQ"), 0);
    attach_sender(&harness).await;
    let set_values = Arc::new(Mutex::new(Vec::new()));
    let set_sink = set_values.clone();
    let get: GetVolumeFn = Arc::new(|| Box::pin(async { Ok((50, false)) }));
    let set: SetVolumeFn = Arc::new(move |percent| {
        let sink = set_sink.clone();
        Box::pin(async move {
            sink.lock().unwrap().push(percent);
            Ok((55, false))
        })
    });
    harness.session.set_volume_port(get, set);
    harness
        .session
        .handle(message("setVolume", Some(json!({"volume": 53}))))
        .await;
    wait_for(|| {
        harness
            .sent()
            .iter()
            .any(|out| out.name == "onVolumeChanged" && out.get("volume") == Some("55"))
    })
    .await;
    assert_eq!(*set_values.lock().unwrap(), vec![53]);
    let sent = harness.sent();
    let acks: Vec<_> = sent
        .iter()
        .filter(|out| out.name == "onVolumeChanged")
        .collect();
    assert_eq!(acks.len(), 1);
    assert_eq!(acks[0].get("volume"), Some("55"));
    assert_eq!(acks[0].get("muted"), Some("false"));
}

#[tokio::test]
async fn set_volume_does_not_echo_without_senders() {
    let harness = Harness::new(playing_state("dQw4w9WgXcQ"), 0);
    let set_values = Arc::new(Mutex::new(Vec::new()));
    let set_sink = set_values.clone();
    let get: GetVolumeFn = Arc::new(|| Box::pin(async { Ok((50, false)) }));
    let set: SetVolumeFn = Arc::new(move |percent| {
        let sink = set_sink.clone();
        Box::pin(async move {
            sink.lock().unwrap().push(percent);
            Ok((percent, false))
        })
    });
    harness.session.set_volume_port(get, set);
    harness
        .session
        .handle(message("setVolume", Some(json!({"volume": 55}))))
        .await;
    wait_for(|| set_values.lock().unwrap().last() == Some(&55)).await;
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert!(harness.sent().is_empty());
}

#[tokio::test]
async fn rapid_set_volume_coalesces_to_latest_and_echoes_applied() {
    let harness = Harness::new(CastPlayerState::default(), 0);
    attach_sender(&harness).await;
    let set_values = Arc::new(Mutex::new(Vec::new()));
    let set_sink = set_values.clone();
    let set: SetVolumeFn = Arc::new(move |percent| {
        let sink = set_sink.clone();
        Box::pin(async move {
            sink.lock().unwrap().push(percent);
            Ok((percent, false))
        })
    });
    let get: GetVolumeFn = Arc::new(|| Box::pin(async { Ok((0, false)) }));
    harness.session.set_volume_port(get, set);
    harness
        .session
        .handle(message("setVolume", Some(json!({"volume": 60}))))
        .await;
    harness
        .session
        .handle(message("setVolume", Some(json!({"volume": 80}))))
        .await;
    wait_for(|| {
        set_values.lock().unwrap().last() == Some(&80)
            && harness
                .sent()
                .iter()
                .any(|out| out.name == "onVolumeChanged" && out.get("volume") == Some("80"))
    })
    .await;
    tokio::time::sleep(Duration::from_millis(40)).await;
    let calls = set_values.lock().unwrap().clone();
    assert!(
        (1..=2).contains(&calls.len()),
        "ожидалось ≤2 вызова: {calls:?}"
    );
    assert_eq!(calls.last(), Some(&80));
    assert!(calls.iter().all(|percent| *percent == 60 || *percent == 80));
    let sent = harness.sent();
    let ack_values: Vec<_> = sent
        .iter()
        .filter(|out| out.name == "onVolumeChanged")
        .filter_map(|out| out.get("volume"))
        .collect();
    assert!(!ack_values.is_empty());
    assert!(ack_values.contains(&"80"), "эхо: {ack_values:?}");
    assert!(
        ack_values
            .iter()
            .all(|value| *value == "60" || *value == "80"),
        "эхо: {ack_values:?}"
    );
}

#[tokio::test]
async fn nav_info_and_autoplay_mode() {
    let mut state = playing_state("dQw4w9WgXcQ");
    state.played_len = 0;
    state.queue_len = 0;
    state.index = Some(0);
    let harness = Harness::new(state, 0);
    harness
        .session
        .handle(message("remoteConnected", None))
        .await;
    let sent = harness.sent();
    let nav = find(&sent, "onHasPreviousNextChanged");
    assert_eq!(nav.get("hasPrevious"), Some("false"));
    assert_eq!(nav.get("hasNext"), Some("false"));
    let now = find(&sent, "nowPlaying");
    assert_eq!(now.get("videoId"), Some("dQw4w9WgXcQ"));

    harness.clear_sent();
    harness.player.set_state(playing_state("kJQP7kiw5Fk"));
    harness
        .session
        .handle(message("remoteConnected", None))
        .await;
    let sent = harness.sent();
    let nav = find(&sent, "onHasPreviousNextChanged");
    assert_eq!(nav.get("hasPrevious"), Some("true"));
    assert_eq!(nav.get("hasNext"), Some("true"));

    harness.clear_sent();
    harness
        .session
        .handle(message("setAutoplayMode", Some(json!({"mode": "1"}))))
        .await;
    let sent = harness.sent();
    let autoplay = find(&sent, "onAutoplayModeChanged");
    assert_eq!(autoplay.get("autoplayMode"), Some("UNSUPPORTED"));
}

#[tokio::test]
async fn get_now_playing_skips_idle_state() {
    let harness = Harness::new(CastPlayerState::default(), 0);
    harness
        .session
        .handle(message("getNowPlaying", None))
        .await;
    assert!(harness.sent().is_empty());
    harness.player.set_state(playing_state("dQw4w9WgXcQ"));
    harness
        .session
        .handle(message("getNowPlaying", None))
        .await;
    let sent = harness.sent();
    let now = find(&sent, "nowPlaying");
    assert_eq!(now.get("videoId"), Some("dQw4w9WgXcQ"));
    assert_eq!(sent.len(), 1);
}

#[tokio::test]
async fn grace_pause_fires_cancels_and_honours_zero() {
    // Fire.
    let harness = Harness::new(playing_state("dQw4w9WgXcQ"), 1);
    let devices = r#"[{"type":"REMOTE_CONTROL"}]"#;
    harness
        .session
        .handle(message("loungeStatus", Some(json!({"devices": devices}))))
        .await;
    harness.session.handle(message("play", None)).await;
    harness
        .session
        .handle(message("remoteDisconnected", None))
        .await;
    wait_for(|| {
        harness
            .player
            .calls()
            .iter()
            .any(|call| matches!(call, PlayerCall::Pause))
    })
    .await;
    assert_eq!(harness.session.senders(), 0);

    // Cancel by message.
    let harness = Harness::new(playing_state("dQw4w9WgXcQ"), 1);
    harness
        .session
        .handle(message("loungeStatus", Some(json!({"devices": devices}))))
        .await;
    harness.session.handle(message("play", None)).await;
    harness
        .session
        .handle(message("remoteDisconnected", None))
        .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    harness.session.handle(message("play", None)).await;
    tokio::time::sleep(Duration::from_millis(1300)).await;
    assert!(!harness
        .player
        .calls()
        .iter()
        .any(|call| matches!(call, PlayerCall::Pause)));

    // Cancel by local command.
    let harness = Harness::new(playing_state("dQw4w9WgXcQ"), 1);
    harness
        .session
        .handle(message("loungeStatus", Some(json!({"devices": devices}))))
        .await;
    harness.session.handle(message("play", None)).await;
    harness
        .session
        .handle(message("remoteDisconnected", None))
        .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    harness.session.on_local_command();
    assert!(!harness.session.cast_driven());
    tokio::time::sleep(Duration::from_millis(1300)).await;
    assert!(!harness
        .player
        .calls()
        .iter()
        .any(|call| matches!(call, PlayerCall::Pause)));

    // grace_sec = 0 отключает паузу.
    let harness = Harness::new(playing_state("dQw4w9WgXcQ"), 0);
    harness
        .session
        .handle(message("loungeStatus", Some(json!({"devices": devices}))))
        .await;
    harness.session.handle(message("play", None)).await;
    harness
        .session
        .handle(message("remoteDisconnected", None))
        .await;
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(!harness
        .player
        .calls()
        .iter()
        .any(|call| matches!(call, PlayerCall::Pause)));
}

#[tokio::test]
async fn notify_volume_throttles_and_requires_active_sender() {
    let harness = Harness::new(playing_state("dQw4w9WgXcQ"), 0);
    harness.session.set_ready(true);
    let devices = r#"[{"type":"REMOTE_CONTROL"}]"#;
    harness
        .session
        .handle(message("loungeStatus", Some(json!({"devices": devices}))))
        .await;
    harness.clear_sent();
    harness.session.notify_volume(40, false);
    let sent = harness.sent();
    let volume = find(&sent, "onVolumeChanged");
    assert_eq!(volume.get("volume"), Some("40"));
    assert_eq!(volume.get("muted"), Some("false"));

    harness.clear_sent();
    harness.session.notify_volume(41, false);
    assert!(harness.sent().is_empty());

    tokio::time::sleep(Duration::from_millis(330)).await;
    harness.session.notify_volume(42, true);
    let sent = harness.sent();
    let volume = find(&sent, "onVolumeChanged");
    assert_eq!(volume.get("volume"), Some("42"));
    assert_eq!(volume.get("muted"), Some("true"));

    harness
        .session
        .handle(message("loungeStatus", Some(json!({"devices": "[]"}))))
        .await;
    harness.clear_sent();
    harness.session.notify_volume(50, false);
    assert!(harness.sent().is_empty());
}

#[tokio::test]
async fn report_loop_reports_track_changes() {
    let harness = Harness::new(playing_state("a"), 0);
    harness.session.set_ready(true);
    let devices = r#"[{"type":"REMOTE_CONTROL"}]"#;
    harness
        .session
        .handle(message("loungeStatus", Some(json!({"devices": devices}))))
        .await;
    harness.clear_sent();
    let (stop_tx, stop_rx) = watch::channel(false);
    let session = harness.session.clone();
    let task = tokio::spawn(async move {
        session.report_loop(Duration::from_millis(20), stop_rx).await;
    });
    wait_for(|| {
        harness.sent().iter().any(|message| {
            message.name == "nowPlaying" && message.get("videoId") == Some("a")
        })
    })
    .await;
    harness.clear_sent();
    let mut next_state = playing_state("b");
    next_state.title = "B".into();
    harness.player.set_state(next_state);
    wait_for(|| {
        harness.sent().iter().any(|message| {
            message.name == "nowPlaying" && message.get("videoId") == Some("b")
        })
    })
    .await;
    let _ = stop_tx.send(true);
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
}

fn sample_enrich() -> EnrichFn {
    Arc::new(|tracks| {
        tracks
            .into_iter()
            .map(|mut track| {
                match track.id.as_str() {
                    "dQw4w9WgXcQ" => {
                        track.title = "Never Gonna Give You Up".into();
                        track.author = "Rick Astley".into();
                    }
                    "kJQP7kiw5Fk" => {
                        track.title = "Despacito".into();
                        track.author = "Luis Fonsi".into();
                    }
                    _ => {}
                }
                track
            })
            .collect()
    })
}

#[tokio::test]
async fn set_playlist_enriches_track_titles_and_authors() {
    let harness = Harness::with_enrich(CastPlayerState::default(), 0, Some(sample_enrich()));
    let payload = json!({
        "listId": "RDAMVM1",
        "videoIds": "dQw4w9WgXcQ,kJQP7kiw5Fk",
        "currentIndex": "1",
        "videoId": "kJQP7kiw5Fk",
        "currentTime": "5"
    });
    harness
        .session
        .handle(message("setPlaylist", Some(payload)))
        .await;
    wait_for(|| {
        harness
            .player
            .calls()
            .iter()
            .any(|call| matches!(call, PlayerCall::Play { .. }))
    })
    .await;
    let calls = harness.player.calls();
    let Some(PlayerCall::Play {
        tracks, index, ..
    }) = calls
        .iter()
        .find(|call| matches!(call, PlayerCall::Play { .. }))
    else {
        panic!("нет Play");
    };
    assert_eq!(*index, 1);
    assert_eq!(tracks[0].id, "dQw4w9WgXcQ");
    assert_eq!(tracks[0].title, "Never Gonna Give You Up");
    assert_eq!(tracks[0].author, "Rick Astley");
    assert_eq!(tracks[1].id, "kJQP7kiw5Fk");
    assert_eq!(tracks[1].title, "Despacito");
    assert_eq!(tracks[1].author, "Luis Fonsi");
    let session_tracks = harness.session.tracks();
    assert_eq!(session_tracks.len(), 2);
    assert_eq!(session_tracks[0].title, "Never Gonna Give You Up");
    assert_eq!(session_tracks[1].author, "Luis Fonsi");
    let state = harness.player.state.lock().unwrap();
    assert_eq!(state.track_id, "kJQP7kiw5Fk");
    assert_eq!(state.title, "Despacito");
    assert_eq!(state.author, "Luis Fonsi");
}

#[tokio::test]
async fn update_playlist_uses_enriched_titles() {
    let harness = Harness::with_enrich(
        playing_state("dQw4w9WgXcQ"),
        0,
        Some(sample_enrich()),
    );
    let list = json!({
        "listId": "RDAMVM1",
        "videoIds": "dQw4w9WgXcQ,kJQP7kiw5Fk",
        "currentIndex": "0",
        "videoId": "dQw4w9WgXcQ"
    });
    harness
        .session
        .handle(message("updatePlaylist", Some(list)))
        .await;
    let calls = harness.player.calls();
    let Some(PlayerCall::UpdateQueue(tracks)) = calls.last() else {
        panic!("нет UpdateQueue: {calls:?}");
    };
    assert_eq!(tracks.len(), 2);
    assert_eq!(tracks[0].id, "dQw4w9WgXcQ");
    assert_eq!(tracks[0].title, "Never Gonna Give You Up");
    assert_eq!(tracks[0].author, "Rick Astley");
    assert_eq!(tracks[1].title, "Despacito");
    assert_eq!(tracks[1].author, "Luis Fonsi");
    let session_tracks = harness.session.tracks();
    assert_eq!(session_tracks[0].title, "Never Gonna Give You Up");
    assert_eq!(session_tracks[1].author, "Luis Fonsi");
}

#[tokio::test]
async fn set_playlist_falls_back_when_enrich_returns_unchanged() {
    let harness = Harness::new(CastPlayerState::default(), 0);
    let payload = json!({
        "listId": "RDAMVM1",
        "videoIds": "dQw4w9WgXcQ,kJQP7kiw5Fk",
        "currentIndex": "0",
        "videoId": "dQw4w9WgXcQ"
    });
    harness
        .session
        .handle(message("setPlaylist", Some(payload)))
        .await;
    wait_for(|| {
        harness
            .player
            .calls()
            .iter()
            .any(|call| matches!(call, PlayerCall::Play { .. }))
    })
    .await;
    let calls = harness.player.calls();
    let Some(PlayerCall::Play { tracks, index, .. }) = calls
        .iter()
        .find(|call| matches!(call, PlayerCall::Play { .. }))
    else {
        panic!("нет Play");
    };
    assert_eq!(*index, 0);
    assert_eq!(
        tracks.iter().map(|track| track.id.as_str()).collect::<Vec<_>>(),
        vec!["dQw4w9WgXcQ", "kJQP7kiw5Fk"]
    );
    assert!(tracks.iter().all(|track| track.title.is_empty() && track.author.is_empty()));
    let session_tracks = harness.session.tracks();
    assert_eq!(
        session_tracks.iter().map(|track| track.id.as_str()).collect::<Vec<_>>(),
        vec!["dQw4w9WgXcQ", "kJQP7kiw5Fk"]
    );
    assert!(session_tracks.iter().all(|track| track.title.is_empty()));
}
