use super::config::CAST_FILE;
use super::{CastConfig, CastManager, temp_dir};
use crate::Youtube;
use jarvis_home_common::Host;
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpStream;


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

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

#[test]
fn disabled_manager_start_rebind_and_configure_do_nothing() {
    let dir = temp_dir("disabled");
    let manager = CastManager::new(dir.clone());
    manager.start();
    manager.rebind();
    manager.configure(CastConfig::default());
    manager.stop();
    let status = manager.status();
    assert_eq!(status["enabled"], false);
    assert_eq!(status["ssdp"], false);
    assert_eq!(status["dial"], false);
    assert_eq!(status["port"], 8008);
    assert_eq!(status["name"], "YaJarvis YouTube");
    assert!(!dir.join(CAST_FILE).exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn configure_without_runtime_stores_config_without_panic() {
    let dir = temp_dir("no-runtime");
    let manager = CastManager::new(dir.clone());
    manager.configure(CastConfig {
        enabled: true,
        name: "Без рантайма".into(),
        port: 0,
        grace_sec: 20,
    });
    let status = manager.status();
    assert_eq!(status["enabled"], true);
    assert_eq!(status["name"], "Без рантайма");
    assert_eq!(status["port"], 0);
    assert_eq!(status["dial"], false);
    assert_eq!(status["ssdp"], false);
    assert!(!dir.join(CAST_FILE).exists());
    manager.rebind();
    manager.stop();
    assert_eq!(manager.status()["dial"], false);
    assert_eq!(manager.status()["ssdp"], false);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn youtube_default_configure_keeps_cast_off_without_files_or_sockets() {
    let data = temp_dir("yt-default");
    std::fs::create_dir_all(&data).unwrap();
    let yt = Arc::new(Youtube::new(Host::new(
        Arc::new(|_, _| Box::pin(async { Ok(json!({})) })),
        data.clone(),
    )));
    yt.configure(&serde_json::Map::new());
    tokio::time::sleep(Duration::from_millis(60)).await;
    let status = yt.cast_status();
    assert_eq!(status["enabled"], false);
    assert_eq!(status["ssdp"], false);
    assert_eq!(status["dial"], false);
    assert_eq!(status["name"], "YaJarvis YouTube");
    assert_eq!(status["port"], 8008);
    assert!(!data.join(CAST_FILE).exists());
    let reply = yt.panel_action("status");
    assert!(reply["message"].as_str().unwrap().contains("выключен"));
    assert_eq!(
        yt.panel_action("unknown")["message"],
        "Неизвестное действие"
    );
    yt.stop().await;
    let _ = std::fs::remove_dir_all(&data);
}

#[cfg(unix)]
#[tokio::test]
async fn busy_dial_port_records_error_and_keeps_running() {
    let _lounge = LoungeEnvGuard::dead();
    let dir = temp_dir("busy");
    let blocker = std::net::TcpListener::bind("0.0.0.0:0").unwrap();
    let port = blocker.local_addr().unwrap().port();
    let manager = CastManager::new(dir.clone());
    manager.configure(CastConfig {
        enabled: true,
        name: "Busy".into(),
        port,
        grace_sec: 20,
    });
    wait_for(|| !manager.status()["error"].as_str().unwrap_or("").is_empty()).await;
    #[cfg(unix)]
    wait_for(|| manager.status()["ssdp"] == true).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let status = manager.status();
    assert_eq!(status["enabled"], true);
    assert_eq!(status["dial"], false);
    assert_eq!(status["name"], "Busy");
    let error = status["error"].as_str().unwrap().to_string();
    assert!(!error.is_empty());
    assert!(
        error.starts_with("DIAL:"),
        "ошибка должна быть про DIAL: {status}"
    );
    #[cfg(unix)]
    assert_eq!(
        status["ssdp"], true,
        "SSDP слушает, но не отвечает без DIAL (gate по dial_for): {status}"
    );
    assert!(manager.panel_message().contains("Ошибка:"));
    let started = std::time::Instant::now();
    manager.stop_and_wait().await;
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "shutdown дольше бюджета ядра: {:?}",
        started.elapsed()
    );
    let status = manager.status();
    assert_eq!(status["dial"], false);
    assert_eq!(status["ssdp"], false);
    drop(blocker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn enabled_lifecycle_start_name_change_disable_rebind_and_stop() {
    let _lounge = LoungeEnvGuard::dead();
    let dir = temp_dir("lifecycle");
    let manager = CastManager::new(dir.clone());
    let cfg = CastConfig {
        enabled: true,
        name: "YT Life".into(),
        port: 0,
        grace_sec: 20,
    };
    manager.configure(cfg.clone());
    wait_for(|| manager.status()["dial"] == true).await;
    let status = manager.status();
    assert_eq!(status["enabled"], true);
    assert_eq!(status["name"], "YT Life");
    assert_eq!(status["port"], 0);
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

    manager.configure(cfg.clone());
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(manager.status()["dial"], true);

    manager.configure(CastConfig {
        name: "Renamed".into(),
        ..cfg.clone()
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    let status = manager.status();
    assert_eq!(status["name"], "Renamed");
    assert_eq!(status["dial"], true);

    let state = manager.state();
    state.set_senders(2);
    state.set_session("playing");
    let status = manager.status();
    assert_eq!(status["senders"], 2);
    assert_eq!(status["session"], "playing");
    let message = manager.panel_message();
    assert!(message.contains("Кастинг YouTube включён"));
    assert!(message.contains("Renamed"));
    assert!(message.contains("DIAL: слушает"));
    assert!(message.contains("Отправителей: 2"));
    assert!(message.chars().count() <= 500);

    manager.configure(CastConfig {
        enabled: false,
        ..cfg.clone()
    });
    let status = manager.status();
    assert_eq!(status["enabled"], false);
    assert_eq!(status["dial"], false);
    assert_eq!(status["ssdp"], false);
    assert!(file.is_file());
    assert!(manager.panel_message().contains("выключен"));
    state.set_senders(0);
    state.set_session("");

    manager.configure(CastConfig {
        enabled: true,
        name: "Rebound".into(),
        port: 0,
        grace_sec: 20,
    });
    wait_for(|| manager.status()["dial"] == true).await;
    let before: Value = serde_json::from_str(&std::fs::read_to_string(&file).unwrap()).unwrap();
    manager.rebind();
    wait_for(|| manager.status()["dial"] == true).await;
    assert_eq!(manager.status()["name"], "Rebound");
    let after: Value = serde_json::from_str(&std::fs::read_to_string(&file).unwrap()).unwrap();
    assert_eq!(before["dial_uuid"], after["dial_uuid"]);
    assert_eq!(before["device_id"], after["device_id"]);
    assert_eq!(after["name"], "Rebound");

    manager.stop_and_wait().await;
    let status = manager.status();
    assert_eq!(status["dial"], false);
    assert_eq!(status["ssdp"], false);
    assert_eq!(status["error"], "");
    manager.stop_and_wait().await;
    assert!(file.is_file());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn port_change_restarts_dial_listener() {
    let _lounge = LoungeEnvGuard::dead();
    let dir = temp_dir("port-change");
    let p1 = free_port();
    let mut p2 = free_port();
    while p2 == p1 {
        p2 = free_port();
    }
    let manager = CastManager::new(dir.clone());
    manager.configure(CastConfig {
        enabled: true,
        name: "Ports".into(),
        port: p1,
        grace_sec: 20,
    });
    wait_for(|| manager.status()["dial"] == true).await;
    assert!(TcpStream::connect(("127.0.0.1", p1)).await.is_ok());

    manager.configure(CastConfig {
        enabled: true,
        name: "Ports".into(),
        port: p2,
        grace_sec: 20,
    });
    wait_for(|| manager.status()["dial"] == true).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if TcpStream::connect(("127.0.0.1", p2)).await.is_ok() {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("DIAL не открыл новый порт {p2}");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if TcpStream::connect(("127.0.0.1", p1)).await.is_err() {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("DIAL не закрыл старый порт {p1}");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(manager.status()["port"], p2);
    manager.stop_and_wait().await;
    assert_eq!(manager.status()["dial"], false);
    assert_eq!(manager.status()["ssdp"], false);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if TcpStream::connect(("127.0.0.1", p2)).await.is_err() {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("DIAL-порт {p2} остался открыт после stop_and_wait");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn youtube_cast_configure_panel_action_and_stop() {
    let _lounge = LoungeEnvGuard::dead();
    let data = temp_dir("yt-cast");
    std::fs::create_dir_all(&data).unwrap();
    let yt = Arc::new(Youtube::new(Host::new(
        Arc::new(|_, _| Box::pin(async { Ok(json!({})) })),
        data.clone(),
    )));
    let port = free_port();
    let mut settings = serde_json::Map::new();
    settings.insert("cast_enabled".into(), json!(true));
    settings.insert("cast_name".into(), json!("Youtube Cast Test"));
    settings.insert("cast_port".into(), json!(port));
    settings.insert("cast_grace_sec".into(), json!(0));
    yt.configure(&settings);
    wait_for(|| yt.cast_status()["dial"] == true).await;
    let status = yt.cast_status();
    assert_eq!(status["enabled"], true);
    assert_eq!(status["name"], "Youtube Cast Test");
    assert_eq!(status["port"], port);
    assert!(data.join(CAST_FILE).is_file());
    let reply = yt.panel_action("status");
    let message = reply["message"].as_str().unwrap();
    assert!(message.contains("Youtube Cast Test"));
    assert!(message.contains("DIAL: слушает"));
    assert!(message.chars().count() <= 500);
    assert_eq!(
        yt.panel_action("nope")["message"],
        "Неизвестное действие"
    );

    yt.cast_stop().await;
    assert_eq!(yt.cast_status()["dial"], false);
    assert_eq!(yt.cast_status()["ssdp"], false);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if TcpStream::connect(("127.0.0.1", port)).await.is_err() {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("DIAL-порт {port} остался открыт после cast_stop");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    yt.configure(&settings);
    wait_for(|| yt.cast_status()["dial"] == true).await;
    yt.stop().await;
    assert_eq!(yt.cast_status()["dial"], false);
    assert_eq!(yt.cast_status()["ssdp"], false);
    assert!(data.join(CAST_FILE).is_file());
    let _ = std::fs::remove_dir_all(&data);
}
