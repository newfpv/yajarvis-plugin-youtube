//! Официальный плагин YaJarvis «YouTube»: процесс, который говорит с ядром по JSON-RPC через stdio.
use jarvis_home_common::{Callback, Host};
use jarvis_plugin_sdk::process::{HostLink, Init, serve_rpc};
use jarvis_plugin_sdk::{Map, Plugin as SdkPlugin, Response, Value};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::OnceCell;

struct Shared {
    inner: Arc<jarvis_youtube::Youtube>,
    stopped: OnceCell<()>,
}

impl Shared {
    async fn stop(&self) {
        let _ = self
            .stopped
            .get_or_init(|| async { self.inner.stop().await })
            .await;
    }
}

struct Plugin {
    shared: Arc<Shared>,
}

impl SdkPlugin for Plugin {
    fn request(&self, method: &str, params: Value) -> Response<'_> {
        let shared = self.shared.clone();
        let method = method.to_owned();
        Box::pin(async move {
            let plugin = &shared.inner;
            match method.as_str() {
                "music" => plugin.music(params).await,
                "volume" => Ok(plugin.volume(&params)),
                "panel.action" => Ok(plugin.panel_action(params["action"].as_str().unwrap_or(""))),
                "volume.changed" | "source.preempt" | "source.changed" | "net.changed" => {
                    plugin.handle_event(&method, &params).await;
                    Ok(Value::Null)
                }
                "uninstall" => {
                    plugin.cast_stop().await;
                    Ok(Value::Null)
                }
                _ => Err(format!("Плагин не поддерживает метод {method}")),
            }
        })
    }

    fn configure(&self, settings: Map<String, Value>) {
        self.shared.inner.configure(&settings);
    }

    fn stop(&self) {
        let shared = self.shared.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                shared.stop().await;
            });
        }
    }
}

fn start(
    init: Init,
    link: HostLink,
    slot: Arc<OnceCell<Arc<Shared>>>,
) -> std::result::Result<Box<dyn SdkPlugin>, String> {
    let callback: Callback = Arc::new(move |method, params| {
        let link = link.clone();
        Box::pin(async move {
            let timeout = if method == "voice.brain" { 45 } else { 20 };
            link.call(&method, params, Duration::from_secs(timeout))
                .await
        })
    });
    let data = std::env::current_dir().map_err(|error| error.to_string())?;
    let entry = Arc::new(jarvis_youtube::Youtube::new(Host::new(
        callback,
        data.clone(),
    )));
    if !init.settings.is_empty() {
        entry.configure(&init.settings);
    } else if let Ok(Value::Object(map)) = jarvis_home_common::load(&data.join("sponsorblock.json"))
    {
        entry.configure(&map);
    }
    entry.watch();
    let shared = Arc::new(Shared {
        inner: entry,
        stopped: OnceCell::new(),
    });
    let _ = slot.set(shared.clone());
    Ok(Box::new(Plugin { shared }))
}

async fn run() -> std::io::Result<()> {
    let slot: Arc<OnceCell<Arc<Shared>>> = Arc::default();
    let slot_start = slot.clone();
    let result = serve_rpc(move |init, link| start(init, link, slot_start.clone())).await;
    if let Some(shared) = slot.get() {
        shared.stop().await;
    }
    result
}

fn main() {
    init_logger();
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("YouTube: runtime: {error}");
            std::process::exit(1);
        }
    };
    // `run()` awaits bounded shutdown cleanup (`shared.stop()`: cast servers,
    // source release, player halt) before returning. `process::exit` then skips
    // only the Tokio stdin blocking-reader teardown (otherwise the runtime drop
    // waits forever on the still-open stdio pipe and the core has to SIGKILL).
    match runtime.block_on(run()) {
        Ok(()) => std::process::exit(0),
        Err(error) => {
            eprintln!("YouTube: фатальная ошибка RPC: {error}");
            std::process::exit(1);
        }
    }
}

struct StderrLogger;

impl log::Log for StderrLogger {
    fn enabled(&self, metadata: &log::Metadata) -> bool {
        metadata.level() <= log::Level::Warn
            || (metadata.level() == log::Level::Info
                && metadata.target().starts_with("jarvis_youtube"))
    }
    fn log(&self, record: &log::Record) {
        if self.enabled(record.metadata()) {
            eprintln!("{}", record.args());
        }
    }
    fn flush(&self) {}
}

fn init_logger() {
    static LOGGER: StderrLogger = StderrLogger;
    let _ = log::set_logger(&LOGGER).map(|()| log::set_max_level(log::LevelFilter::Info));
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn request_routes_c0_events_and_uninstall_to_null() {
        let calls = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let calls_ref = calls.clone();
        let callback: Callback = Arc::new(move |method, _params| {
            calls_ref.lock().unwrap().push(method);
            Box::pin(async { Ok(json!({})) })
        });
        let dir = std::env::temp_dir().join(format!(
            "jarvis-yt-plugin-request-{}-{}",
            std::process::id(),
            jarvis_home_common::random::<4>()
                .map(hex_lower)
                .unwrap_or_else(|_| "tmp".into())
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let youtube = Arc::new(jarvis_youtube::Youtube::new(Host::new(callback, dir.clone())));
        let plugin = Plugin {
            shared: Arc::new(Shared {
                inner: youtube,
                stopped: OnceCell::new(),
            }),
        };
        for method in [
            "volume.changed",
            "source.preempt",
            "source.changed",
            "net.changed",
        ] {
            let reply = plugin.request(method, json!({})).await;
            assert_eq!(reply.unwrap(), Value::Null, "{method}");
        }
        let reply = plugin.request("uninstall", Value::Null).await;
        assert_eq!(reply.unwrap(), Value::Null);
        // Cast disabled by default: events/uninstall do not touch system.* host methods.
        assert!(
            calls
                .lock()
                .unwrap()
                .iter()
                .all(|method| !method.starts_with("system.") && method != "net.status"),
            "unexpected system.* calls: {:?}",
            calls.lock().unwrap()
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn hex_lower(bytes: [u8; 4]) -> String {
        bytes.iter().map(|byte| format!("{byte:02x}")).collect()
    }
}
