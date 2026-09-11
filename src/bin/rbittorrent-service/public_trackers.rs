use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub(crate) struct ServiceSettings {
    pub(crate) trackers: Vec<String>,
    #[serde(default = "default_auto_resume_interrupted")]
    pub(crate) auto_resume_interrupted: bool,
}

fn default_auto_resume_interrupted() -> bool {
    true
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
                    auto_resume_interrupted: true,
                });
            }
            Err(error) => return Err(error.into()),
        };
        let mut saved: ServiceSettings = serde_json::from_slice(&bytes)?;
        saved.trackers = normalize(saved.trackers)?;
        Ok(saved)
    }

    pub(crate) async fn save(
        &self,
        trackers: Vec<String>,
        auto_resume_interrupted: bool,
    ) -> Result<ServiceSettings, Box<dyn std::error::Error>> {
        let settings = ServiceSettings {
            trackers: normalize(trackers)?,
            auto_resume_interrupted,
        };
        let _guard = self.lock.lock().await;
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
        Ok(settings)
    }
}

fn normalize(trackers: Vec<String>) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let mut normalized = Vec::new();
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
        if !normalized.iter().any(|existing| existing == tracker) {
            normalized.push(tracker.to_owned());
        }
        if normalized.len() > rbittorrent::tracker::public_list::MAX_PUBLIC_TRACKERS {
            return Err("too many public trackers".into());
        }
    }
    Ok(normalized)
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
            .save(vec!["https://tracker.example/announce".to_owned()], true)
            .await
            .unwrap();

        assert!(
            settings
                .save(vec!["file:///tmp/not-a-tracker".to_owned()], false)
                .await
                .is_err()
        );
        assert_eq!(
            settings.load().await.unwrap().trackers,
            vec!["https://tracker.example/announce"]
        );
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
