use std::error::Error;
use std::path::Path;

use tracing_appender::non_blocking::WorkerGuard;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::Layer;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

pub struct LogGuard {
    _file_guard: WorkerGuard,
}

fn configured_filter(rust_log: Option<&str>, fallback: &str) -> EnvFilter {
    rust_log
        .filter(|directives| !directives.trim().is_empty())
        .and_then(|directives| EnvFilter::try_new(directives).ok())
        .unwrap_or_else(|| EnvFilter::new(fallback))
}

pub(crate) fn redact_url_origin(value: &str) -> String {
    let Ok(url) = url::Url::parse(value) else {
        return "<invalid URL>".to_owned();
    };
    let Some(host) = url.host() else {
        return format!("{}://<unknown host>", url.scheme());
    };
    let host = match host {
        url::Host::Domain(host) => host.to_owned(),
        url::Host::Ipv4(host) => host.to_string(),
        url::Host::Ipv6(host) => format!("[{host}]"),
    };
    match url.port() {
        Some(port) => format!("{}://{host}:{port}", url.scheme()),
        None => format!("{}://{host}", url.scheme()),
    }
}

pub fn init(download_directory: &Path) -> Result<LogGuard, Box<dyn Error>> {
    let file_appender = tracing_appender::rolling::never(download_directory, "rbittorrent.log");
    let (file_writer, file_guard) = tracing_appender::non_blocking(file_appender);
    let rust_log = std::env::var("RUST_LOG").ok();

    let terminal_layer = tracing_subscriber::fmt::layer()
        .with_writer(std::io::stderr)
        .with_filter(configured_filter(rust_log.as_deref(), "info"));
    let file_layer = tracing_subscriber::fmt::layer()
        .with_ansi(false)
        .with_writer(file_writer)
        .with_filter(configured_filter(rust_log.as_deref(), "debug"));

    tracing_subscriber::registry()
        .with(terminal_layer)
        .with(file_layer)
        .try_init()?;

    Ok(LogGuard {
        _file_guard: file_guard,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rust_log_directives_override_defaults_and_invalid_values_fall_back() {
        let configured =
            configured_filter(Some("rbittorrent=trace,hyper=warn"), "info").to_string();
        assert!(configured.contains("rbittorrent=trace"));
        assert!(configured.contains("hyper=warn"));
        assert_eq!(
            configured_filter(Some("rbittorrent=not-a-level"), "debug").to_string(),
            "debug"
        );
        assert_eq!(configured_filter(Some("  "), "debug").to_string(), "debug");
        assert_eq!(configured_filter(None, "info").to_string(), "info");
    }

    #[test]
    fn url_log_label_keeps_only_the_origin() {
        assert_eq!(
            redact_url_origin(
                "https://user:password@seed.example:8443/private/file?passkey=top-secret"
            ),
            "https://seed.example:8443"
        );
        assert_eq!(
            redact_url_origin("http://[2001:db8::1]:8080/file?token=secret"),
            "http://[2001:db8::1]:8080"
        );
        assert_eq!(redact_url_origin("not a URL"), "<invalid URL>");
    }

    #[test]
    fn tracing_event_is_persisted_to_log_file() {
        let directory = tempfile::tempdir().unwrap();
        let guard = init(directory.path()).unwrap();

        tracing::error!(peer = "127.0.0.1:6881", "peer disconnected");
        drop(guard);

        let log = std::fs::read_to_string(directory.path().join("rbittorrent.log")).unwrap();
        assert!(log.contains("ERROR"));
        assert!(log.contains("peer disconnected"));
        assert!(log.contains("peer=\"127.0.0.1:6881\""));
    }
}
