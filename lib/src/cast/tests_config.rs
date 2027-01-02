use super::config::{
    CAST_FILE, CastConfig, CastState, CastStore, DEFAULT_GRACE_SEC, DEFAULT_NAME, DEFAULT_PORT,
    MAX_ERROR_CHARS, MAX_PANEL_CHARS, valid_uuid,
};
use super::temp_dir;
use serde_json::{Map, Value, json};
use std::path::Path;

fn settings(value: Value) -> Map<String, Value> {
    value.as_object().unwrap().clone()
}

fn uuid_variant(byte: u8) -> bool {
    matches!(byte, b'8' | b'9' | b'a' | b'b')
}

#[test]
fn cast_config_defaults_and_enabled() {
    let defaults = CastConfig::default();
    assert!(!defaults.enabled);
    assert_eq!(defaults.name, DEFAULT_NAME);
    assert_eq!(defaults.name, "YaJarvis YouTube");
    assert_eq!(defaults.port, DEFAULT_PORT);
    assert_eq!(defaults.port, 8008);
    assert_eq!(defaults.grace_sec, DEFAULT_GRACE_SEC);
    assert_eq!(defaults.grace_sec, 20);

    assert_eq!(CastConfig::from_settings(&Map::new()), defaults);
    assert_eq!(
        CastConfig::from_settings(&settings(json!({"cast_enabled": true}))),
        CastConfig {
            enabled: true,
            ..defaults.clone()
        }
    );
    assert_eq!(
        CastConfig::from_settings(&settings(json!({"cast_enabled": false}))),
        defaults
    );
    assert_eq!(
        CastConfig::from_settings(&settings(json!({"cast_enabled": "true"}))),
        defaults,
        "строка вместо bool не включает кастинг"
    );
}

#[test]
fn cast_config_name_validation() {
    let defaults = CastConfig::default();
    let name = |value: &str| {
        CastConfig::from_settings(&settings(json!({"cast_name": value}))).name
    };
    assert_eq!(name("  Колонка в гостиной  "), "Колонка в гостиной");
    assert_eq!(name("Ёлка & Co \"Test\""), "Ёлка & Co \"Test\"");
    assert_eq!(name(""), defaults.name);
    assert_eq!(name("   "), defaults.name);
    assert_eq!(name("line1\nline2"), defaults.name);
    assert_eq!(name("line1\r\nline2"), defaults.name);
    assert_eq!(name("tab\there"), defaults.name);
    assert_eq!(name("null\0byte"), defaults.name);
    assert_eq!(name("bell\u{0007}"), defaults.name);
    assert_eq!(name(&"a".repeat(63)), "a".repeat(63));
    assert_eq!(name(&"a".repeat(64)), defaults.name);
    assert_eq!(name(&"я".repeat(63)), "я".repeat(63));
    assert_eq!(name(&"я".repeat(64)), defaults.name);
    assert_eq!(
        CastConfig::from_settings(&settings(json!({"cast_name": 123}))).name,
        defaults.name
    );
}

#[test]
fn cast_config_port_and_grace_validation() {
    let defaults = CastConfig::default();
    let cfg = |value: Value| CastConfig::from_settings(&settings(value));
    assert_eq!(cfg(json!({"cast_port": 1024})).port, 1024);
    assert_eq!(cfg(json!({"cast_port": 65535})).port, 65535);
    assert_eq!(cfg(json!({"cast_port": 8008.0})).port, 8008);
    assert_eq!(cfg(json!({"cast_port": 1023})).port, defaults.port);
    assert_eq!(cfg(json!({"cast_port": 65536})).port, defaults.port);
    assert_eq!(cfg(json!({"cast_port": 0})).port, defaults.port);
    assert_eq!(cfg(json!({"cast_port": -1})).port, defaults.port);
    assert_eq!(cfg(json!({"cast_port": 8008.5})).port, defaults.port);
    assert_eq!(cfg(json!({"cast_port": "8008"})).port, defaults.port);
    assert_eq!(cfg(json!({"cast_port": null})).port, defaults.port);
    assert_eq!(cfg(json!({"cast_port": true})).port, defaults.port);

    assert_eq!(cfg(json!({"cast_grace_sec": 0})).grace_sec, 0);
    assert_eq!(cfg(json!({"cast_grace_sec": 20})).grace_sec, 20);
    assert_eq!(cfg(json!({"cast_grace_sec": 3600})).grace_sec, 3600);
    assert_eq!(cfg(json!({"cast_grace_sec": 99999})).grace_sec, 3600);
    assert_eq!(cfg(json!({"cast_grace_sec": -5})).grace_sec, 0);
    assert_eq!(cfg(json!({"cast_grace_sec": 12.9})).grace_sec, 12);
    assert_eq!(cfg(json!({"cast_grace_sec": "20"})).grace_sec, defaults.grace_sec);
    assert_eq!(cfg(json!({"cast_grace_sec": null})).grace_sec, defaults.grace_sec);
}

#[cfg(unix)]
fn mode_of(path: &Path) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(path).unwrap().permissions().mode() & 0o777
}

#[test]
fn cast_store_roundtrip_and_permissions() {
    let dir = temp_dir("store");
    let nested = dir.join("nested");
    let store = CastStore::load(&nested, "YaJarvis YouTube");
    assert!(valid_uuid(&store.dial_uuid));
    assert!(valid_uuid(&store.device_id));
    assert_ne!(store.dial_uuid, store.device_id);
    assert_eq!(store.name, "YaJarvis YouTube");
    assert_eq!(store.screen_id, None);
    assert_eq!(store.screen_id_secret, None);
    assert!(uuid_variant(store.dial_uuid.as_bytes()[19]));
    assert_eq!(store.dial_uuid.as_bytes()[14], b'4');
    assert_eq!(store.device_id.as_bytes()[14], b'4');

    store.save(&nested).unwrap();
    let path = nested.join(CAST_FILE);
    assert!(path.is_file());
    #[cfg(unix)]
    assert_eq!(mode_of(&path), 0o600);

    let reloaded = CastStore::load(&nested, "Новое имя");
    assert_eq!(reloaded.dial_uuid, store.dial_uuid);
    assert_eq!(reloaded.device_id, store.device_id);
    assert_eq!(reloaded.name, "Новое имя");

    let mut with_screen = reloaded.clone();
    with_screen.screen_id = Some("screen-id-test".into());
    with_screen.screen_id_secret = Some("secret-test-value".into());
    with_screen.save(&nested).unwrap();
    #[cfg(unix)]
    assert_eq!(mode_of(&path), 0o600);
    let roundtrip = CastStore::load(&nested, "YaJarvis YouTube");
    assert_eq!(roundtrip.screen_id.as_deref(), Some("screen-id-test"));
    assert_eq!(roundtrip.screen_id_secret.as_deref(), Some("secret-test-value"));
    assert_eq!(roundtrip.dial_uuid, store.dial_uuid);
    assert_eq!(roundtrip.name, "YaJarvis YouTube");

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn cast_store_handles_corrupt_json_and_invalid_uuids() {
    let dir = temp_dir("store-bad");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(CAST_FILE);

    std::fs::write(&path, b"{not json").unwrap();
    let corrupt = CastStore::load(&dir, "После битого файла");
    assert!(valid_uuid(&corrupt.dial_uuid));
    assert!(valid_uuid(&corrupt.device_id));
    assert_ne!(corrupt.dial_uuid, corrupt.device_id);
    assert_eq!(corrupt.name, "После битого файла");

    let valid_device = "12345678-1234-4123-8123-123456789abc";
    std::fs::write(
        &path,
        json!({
            "dial_uuid": "bad-uuid",
            "device_id": valid_device,
            "name": "Старое имя",
            "screen_id": "sid",
            "screen_id_secret": "sec"
        })
        .to_string(),
    )
    .unwrap();
    let fixed = CastStore::load(&dir, "Актуальное имя");
    assert!(valid_uuid(&fixed.dial_uuid));
    assert_ne!(fixed.dial_uuid, "bad-uuid");
    assert_eq!(fixed.device_id, valid_device);
    assert_eq!(fixed.name, "Актуальное имя");
    assert_eq!(fixed.screen_id.as_deref(), Some("sid"));
    assert_eq!(fixed.screen_id_secret.as_deref(), Some("sec"));

    std::fs::write(
        &path,
        json!({"dial_uuid": "bad", "device_id": "also-bad", "screen_id": ""}).to_string(),
    )
    .unwrap();
    let fixed_both = CastStore::load(&dir, "X");
    assert!(valid_uuid(&fixed_both.dial_uuid));
    assert!(valid_uuid(&fixed_both.device_id));
    assert_eq!(fixed_both.screen_id, None);
    assert_eq!(fixed_both.name, "X");

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn cast_state_reports_status_and_sanitized_panel_message() {
    let cfg = CastConfig::default();
    let state = CastState::new(&cfg);
    let status = state.status_json();
    assert_eq!(status["enabled"], false);
    assert_eq!(status["name"], DEFAULT_NAME);
    assert_eq!(status["port"], 8008);
    assert_eq!(status["ssdp"], false);
    assert_eq!(status["dial"], false);
    assert_eq!(status["senders"], 0);
    assert_eq!(status["session"], "");
    assert_eq!(status["error"], "");
    assert_eq!(status.as_object().unwrap().len(), 8);
    assert!(state.panel_message().contains("выключен"));

    state.set_enabled(true);
    state.set_name("Кухня");
    state.set_port(9009);
    state.set_ssdp(true);
    state.set_dial(true);
    state.set_senders(2);
    state.set_session("playing\nwith\tcontrol");
    let status = state.status_json();
    assert_eq!(status["enabled"], true);
    assert_eq!(status["name"], "Кухня");
    assert_eq!(status["port"], 9009);
    assert_eq!(status["ssdp"], true);
    assert_eq!(status["dial"], true);
    assert_eq!(status["senders"], 2);
    assert_eq!(status["session"], "playing with control");

    let long_error = "ошибка\r\n\u{0000}".to_string() + &"x".repeat(400);
    state.set_error(&long_error);
    let error = state.error();
    assert!(error.chars().count() <= MAX_ERROR_CHARS);
    assert!(!error.contains('\n'));
    assert!(!error.contains('\r'));
    assert!(!error.contains('\0'));

    let message = state.panel_message();
    assert!(message.contains("включён"));
    assert!(message.contains("Кухня"));
    assert!(message.contains("9009"));
    assert!(message.contains("DIAL: слушает"));
    assert!(message.contains("SSDP: слушает"));
    assert!(message.contains("Отправителей: 2"));
    assert!(message.contains("playing with control"));
    assert!(message.contains("Ошибка:"));
    assert!(message.chars().count() <= MAX_PANEL_CHARS);
    assert!(!message.contains('\n'));
    assert!(!message.contains('\0'));
}
