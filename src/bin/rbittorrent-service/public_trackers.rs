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
                });
            }
            Err(error) => return Err(error.into()),
        };
        let mut saved: ServiceSettings = serde_json::from_slice(&bytes)?;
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
    ) -> Result<ServiceSettings, Box<dyn std::error::Error>> {
        let settings = ServiceSettings {
            trackers: normalize(trackers)?,
            max_working_trackers: validate_max_working_trackers(max_working_trackers)?,
            auto_resume_interrupted,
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
            tokio::fs::rename(&temporary, &self.path).await
        }
        .await;
        if result.is_err() {
            let _ = tokio::fs::remove_file(&temporary).await;
        }
        result?;
        Ok(())
    }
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

    #[tokio::test]
    async fn missing_settings_file_loads_an_empty_list() {
        let root = tempfile::tempdir().unwrap();
        let settings = PublicTrackerSettings::new(root.path());

        assert_eq!(
            settings.load().await.unwrap(),
            ServiceSettings {
                trackers: Vec::new(),
                max_working_trackers: default_max_working_trackers(),
                auto_resume_interrupted: true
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
            )
            .await
            .unwrap();

        assert!(
            settings
                .save(
                    vec!["file:///tmp/not-a-tracker".to_owned()],
                    default_max_working_trackers(),
                    false,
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

        assert!(settings.load().await.unwrap().auto_resume_interrupted);
    }
}
