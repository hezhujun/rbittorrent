//! A read-only projection for collection privacy, without UI/peer telemetry.
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use tokio::sync::{Mutex, RwLock};

use super::{TorrentTaskEntry, TorrentTaskManager, TorrentTaskState};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiscoveryPolicySnapshot {
    pub private_hashes: HashSet<String>,
    pub public_hashes: HashMap<String, u64>,
    pub public_trackers: Vec<String>,
}

/// Holds only the task registry and configured public trackers. It has no task
/// mutation methods and does not retain a Manager's network-service ownership.
#[derive(Clone)]
pub struct DiscoveryPolicy {
    tasks: Arc<Mutex<HashMap<String, TorrentTaskEntry>>>,
    public_trackers: Arc<RwLock<Vec<String>>>,
}

impl DiscoveryPolicy {
    pub(super) fn new(manager: &TorrentTaskManager) -> Self {
        Self {
            tasks: Arc::clone(&manager.tasks),
            public_trackers: Arc::clone(&manager.public_trackers),
        }
    }

    pub async fn snapshot(&self) -> DiscoveryPolicySnapshot {
        let mut entries = self
            .tasks
            .lock()
            .await
            .iter()
            .map(|(id, entry)| (id.clone(), entry.state.clone()))
            .collect::<Vec<_>>();
        // Match the prior list ordering for identities sharing a v1 prefix.
        entries.sort_by(|left, right| left.0.cmp(&right.0));
        let mut snapshot = DiscoveryPolicySnapshot::default();
        for (id, state) in entries {
            let (private, public_v1, total_bytes) = match state {
                TorrentTaskState::PendingMetadata { .. } => continue,
                TorrentTaskState::V1(shared) => {
                    let state = shared.lock().await;
                    let file = state.file_manager.file();
                    (file.metainfo.private, true, file.total_size)
                }
                TorrentTaskState::V2(shared) => {
                    let state = shared.lock().await;
                    let file = state.file_manager.file();
                    (file.metainfo.private, false, file.total_size)
                }
            };
            if private {
                // Hybrid identity carries both hashes; v2 uses a 20-byte wire key.
                for hash in id.split('-') {
                    if let Some(hash) = hash.get(..40) {
                        snapshot.private_hashes.insert(hash.to_owned());
                    }
                }
            } else if public_v1 && let Some(hash) = id.get(..40) {
                snapshot.public_hashes.insert(hash.to_owned(), total_bytes);
            }
        }
        snapshot.public_trackers = self.public_trackers.read().await.clone();
        snapshot
    }
}
