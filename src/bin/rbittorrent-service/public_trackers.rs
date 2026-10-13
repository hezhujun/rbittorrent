use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub(crate) struct ServiceSettings {
    pub(crate) trackers: Vec<String>,
    #[serde(default = "default_max_working_trackers")]
    pub(crate) max_working_trackers: usize,
    #[serde(default = "default_auto_resume_interrupted")]
    pub(crate) auto_resume_interrupted: bool,
    #[serde(default)]
    pub(crate) upload_limit_bytes: u64,
    #[serde(default)]
    pub(crate) download_limit_bytes: u64,
}

fn default_auto_resume_interrupted() -> bool {
    true
}

fn default_max_working_trackers() -> usize {
    rbittorrent::task_manager::DEFAULT_MAX_WORKING_TRACKERS
}

#[derive(Clone)]
pub(crate) struct PublicTrackerSettings {
    path: PathBuf,
    lock: Arc<Mutex<()>>,
}

impl PublicTrackerSettings {
    pub(crate) fn new(root: &Path) -> Self {
        Self {
            path: root.join(".rbittorrent/public-trackers.json"),
            lock: Arc::default(),
        }
    }

    pub(crate) async fn load(&self) -> Result<ServiceSettings, Box<dyn std::error::Error>> {
        let _guard = self.lock.lock().await;
        let bytes = match tokio::fs::read(&self.path).await {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(ServiceSettings {
                    trackers: Vec::new(),
                    max_working_trackers: default_max_working_trackers(),
                    auto_resume_interrupted: true,
                    upload_limit_bytes: 0,
                    download_limit_bytes: 0,
                });
            }
            Err(error) => return Err(error.into()),
        };
        let mut saved: ServiceSettings = serde_json::from_slice(&bytes)?;
        validate_transfer_limits(saved.upload_limit_bytes, saved.download_limit_bytes)?;
        let normalized = normalize(saved.trackers.clone())?;
        if normalized != saved.trackers {
            saved.trackers = normalized;
            self.write_locked(&saved).await?;
        }
        Ok(saved)
    }

    pub(crate) async fn save(
        &self,
        trackers: Vec<String>,
        max_working_trackers: usize,
        auto_resume_interrupted: bool,
        upload_limit_bytes: u64,
        download_limit_bytes: u64,
    ) -> Result<ServiceSettings, Box<dyn std::error::Error>> {
        validate_transfer_limits(upload_limit_bytes, download_limit_bytes)?;
        let settings = ServiceSettings {
            trackers: normalize(trackers)?,
            max_working_trackers: validate_max_working_trackers(max_working_trackers)?,
            auto_resume_interrupted,
            upload_limit_bytes,
            download_limit_bytes,
        };
        let _guard = self.lock.lock().await;
        self.write_locked(&settings).await?;
        Ok(settings)
    }

    async fn write_locked(
        &self,
        settings: &ServiceSettings,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let parent = self.path.parent().unwrap();
        tokio::fs::create_dir_all(parent).await?;
        let temporary = parent.join(format!(
            ".public-trackers.{:016x}.tmp",
            rand::random::<u64>()
        ));
        let mut options = tokio::fs::OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        options.mode(0o600);
        let mut file = options.open(&temporary).await?;
        let result = async {
            file.write_all(&serde_json::to_vec_pretty(&settings)?)
                .await?;
            file.flush().await?;
            file.sync_data().await?;
            drop(file);
            tokio::fs::rename(&temporary, &self.path).await?;
            tokio::fs::File::open(parent).await?.sync_all().await
        }
        .await;
        if result.is_err() {
            let _ = tokio::fs::remove_file(&temporary).await;
        }
        result?;
        Ok(())
    }
}

pub(crate) fn validate_transfer_limits(
    upload: u64,
    download: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    let maximum = rbittorrent::transfer_limits::MAX_RATE_BYTES_PER_SECOND;
    if upload > maximum || download > maximum {
        return Err(format!(
            "transfer limits must be between 0 and {maximum} bytes per second (0 is unlimited)"
        )
        .into());
    }
    Ok(())
}

// Only conventional public endpoints are eligible for automatic sharing. In
// particular, a public torrent can still contain a user's private passkey URL.
pub(crate) fn shareable_tracker(candidate: &str) -> Option<String> {
    let url = url::Url::parse(candidate).ok()?;
    if !matches!(url.scheme(), "http" | "https" | "udp" | "ws" | "wss")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || !matches!(
            url.path(),
            "" | "/" | "/announce" | "/announce/" | "/announce.php"
        )
    {
        return None;
    }
    let host = url.host_str()?;
    if host == "localhost" || !host.contains('.') && !host.contains(':') {
        return None;
    }
    if let Ok(ip) = host.trim_matches(['[', ']']).parse::<std::net::IpAddr>() {
        let public = match ip {
            std::net::IpAddr::V4(ip) => {
                !ip.is_private()
                    && !ip.is_loopback()
                    && !ip.is_link_local()
                    && !ip.is_unspecified()
                    && !ip.is_multicast()
                    && !ip.is_broadcast()
                    && !ip.is_documentation()
            }
            std::net::IpAddr::V6(ip) => {
                !ip.is_loopback()
                    && !ip.is_unspecified()
                    && !ip.is_multicast()
                    && !ip.is_unique_local()
                    && !ip.is_unicast_link_local()
                    && ip.to_ipv4_mapped().is_none()
            }
        };
        if !public {
            return None;
        }
    }
    let normalized = url.to_string();
    normalize(vec![normalized.clone()]).ok()?;
    Some(normalized)
}

fn normalize(trackers: Vec<String>) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let mut normalized = Vec::new();
    let mut seen = HashSet::new();
    for tracker in trackers {
        let tracker = tracker.trim();
        if tracker.is_empty() {
            continue;
        }
        let parsed =
            rbittorrent::tracker::public_list::parse_public_tracker_list(tracker.as_bytes())?;
        if parsed.len() != 1 || parsed[0] != tracker {
            return Err(format!("invalid public tracker URL: {tracker}").into());
        }
        if seen.insert(tracker.to_owned()) {
            normalized.push(tracker.to_owned());
        }
    }
    Ok(normalized)
}

fn validate_max_working_trackers(maximum: usize) -> Result<usize, Box<dyn std::error::Error>> {
    if maximum == 0 {
        return Err("max working trackers must be greater than zero".into());
    }
    Ok(maximum)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn automatic_library_excludes_credentials_and_nonstandard_paths() {
        assert_eq!(
            shareable_tracker("udp://tracker.example.org:80/announce"),
            Some("udp://tracker.example.org:80/announce".into())
        );
        for url in [
            "https://tracker.example.org/abc/announce",
            "https://tracker.example.org/announce?passkey=secret",
            "https://user:secret@tracker.example.org/announce",
            "https://tracker.example.org/announce#secret",
            "http://127.0.0.1/announce",
            "udp://192.0.2.1:80/announce",
            "http://[::ffff:127.0.0.1]/announce",
            "http://localhost/announce",
        ] {
            assert_eq!(shareable_tracker(url), None, "{url}");
        }
    }

    #[tokio::test]
    async fn missing_settings_file_loads_an_empty_list() {
        let root = tempfile::tempdir().unwrap();
        let settings = PublicTrackerSettings::new(root.path());

        assert_eq!(
            settings.load().await.unwrap(),
            ServiceSettings {
                trackers: Vec::new(),
                max_working_trackers: default_max_working_trackers(),
                auto_resume_interrupted: true,
                upload_limit_bytes: 0,
                download_limit_bytes: 0,
            }
        );
    }

    #[tokio::test]
    async fn save_normalizes_and_persists_public_trackers() {
        let root = tempfile::tempdir().unwrap();
        let settings = PublicTrackerSettings::new(root.path());

        let saved = settings
            .save(
                vec![
                    " https://tracker.example/announce ".to_owned(),
                    String::new(),
                    "udp://tracker.example:6969/announce".to_owned(),
                    "https://tracker.example/announce".to_owned(),
                ],
                48,
                false,
                65_536,
                262_144,
            )
            .await
            .unwrap();

        assert_eq!(
            saved.trackers,
            vec![
                "https://tracker.example/announce",
                "udp://tracker.example:6969/announce"
            ]
        );
        assert!(!saved.auto_resume_interrupted);
        assert_eq!(saved.max_working_trackers, 48);
        assert_eq!(
            (saved.upload_limit_bytes, saved.download_limit_bytes),
            (65_536, 262_144)
        );
        assert_eq!(settings.load().await.unwrap(), saved);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            let mode = std::fs::metadata(&settings.path)
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }
    }

    #[tokio::test]
    async fn invalid_update_does_not_replace_existing_settings() {
        let root = tempfile::tempdir().unwrap();
        let settings = PublicTrackerSettings::new(root.path());
        settings
            .save(
                vec!["https://tracker.example/announce".to_owned()],
                default_max_working_trackers(),
                true,
                0,
                0,
            )
            .await
            .unwrap();

        assert!(
            settings
                .save(
                    vec!["file:///tmp/not-a-tracker".to_owned()],
                    default_max_working_trackers(),
                    false,
                    0,
                    0,
                )
                .await
                .is_err()
        );
        assert_eq!(
            settings.load().await.unwrap().trackers,
            vec!["https://tracker.example/announce"]
        );
    }

    #[tokio::test]
    async fn load_rewrites_legacy_duplicate_trackers() {
        let root = tempfile::tempdir().unwrap();
        let settings = PublicTrackerSettings::new(root.path());
        tokio::fs::create_dir_all(settings.path.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(
            &settings.path,
            br#"{
  "trackers": [
    "https://tracker.example/announce",
    "https://tracker.example/announce",
    "udp://tracker.example:6969/announce"
  ],
  "max_working_trackers": 32,
  "auto_resume_interrupted": true
}"#,
        )
        .await
        .unwrap();

        let loaded = settings.load().await.unwrap();
        assert_eq!(
            loaded.trackers,
            [
                "https://tracker.example/announce",
                "udp://tracker.example:6969/announce"
            ]
        );
        let persisted: ServiceSettings =
            serde_json::from_slice(&tokio::fs::read(&settings.path).await.unwrap()).unwrap();
        assert_eq!(persisted, loaded);
    }

    #[tokio::test]
    async fn legacy_tracker_file_defaults_auto_resume_to_enabled() {
        let root = tempfile::tempdir().unwrap();
        let settings = PublicTrackerSettings::new(root.path());
        tokio::fs::create_dir_all(settings.path.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(
            &settings.path,
            br#"{"trackers":["https://tracker.example/announce"]}"#,
        )
        .await
        .unwrap();

        let loaded = settings.load().await.unwrap();
        assert!(loaded.auto_resume_interrupted);
        assert_eq!(
            (loaded.upload_limit_bytes, loaded.download_limit_bytes),
            (0, 0)
        );
    }

    #[tokio::test]
    async fn invalid_persisted_transfer_limit_is_rejected_without_rewriting_disk() {
        let root = tempfile::tempdir().unwrap();
        let settings = PublicTrackerSettings::new(root.path());
        tokio::fs::create_dir_all(settings.path.parent().unwrap())
            .await
            .unwrap();
        for limit in ["-1", "0.5", "1073741825", "null"] {
            let bytes = format!(
                r#"{{"trackers":["https://tracker.example/announce","https://tracker.example/announce"],"upload_limit_bytes":{limit}}}"#
            );
            tokio::fs::write(&settings.path, &bytes).await.unwrap();
            assert!(settings.load().await.is_err(), "accepted {limit}");
            assert_eq!(
                tokio::fs::read(&settings.path).await.unwrap(),
                bytes.as_bytes()
            );
        }
    }
}
