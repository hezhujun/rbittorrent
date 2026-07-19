use std::error::Error;
use std::path::Path;

use tracing_appender::non_blocking::WorkerGuard;
use tracing_subscriber::Layer;
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

pub struct LogGuard {
    _file_guard: WorkerGuard,
}

pub fn init(download_directory: &Path) -> Result<LogGuard, Box<dyn Error>> {
    let file_appender = tracing_appender::rolling::never(download_directory, "rbittorrent.log");
    let (file_writer, file_guard) = tracing_appender::non_blocking(file_appender);

    let terminal_layer = tracing_subscriber::fmt::layer()
        .with_writer(std::io::stderr)
        .with_filter(LevelFilter::INFO);
    let file_layer = tracing_subscriber::fmt::layer()
        .with_ansi(false)
        .with_writer(file_writer)
        .with_filter(LevelFilter::DEBUG);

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
