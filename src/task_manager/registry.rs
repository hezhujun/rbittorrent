//! Task publication notifications without changing registry lock ownership.
use std::collections::HashMap;
use std::ops::{Deref, DerefMut};

use tokio::sync::{Mutex, MutexGuard, watch};

use super::TorrentTaskEntry;

pub(super) struct TaskRegistry {
    entries: Mutex<HashMap<String, TorrentTaskEntry>>,
    changed: watch::Sender<()>,
}

impl Default for TaskRegistry {
    fn default() -> Self {
        Self {
            entries: Mutex::default(),
            changed: watch::channel(()).0,
        }
    }
}

impl TaskRegistry {
    pub(super) async fn lock(&self) -> TaskRegistryGuard<'_> {
        self.guard(self.entries.lock().await)
    }

    #[cfg(test)]
    pub(super) fn try_lock(&self) -> Result<TaskRegistryGuard<'_>, tokio::sync::TryLockError> {
        self.entries.try_lock().map(|guard| self.guard(guard))
    }

    fn guard<'a>(
        &'a self,
        entries: MutexGuard<'a, HashMap<String, TorrentTaskEntry>>,
    ) -> TaskRegistryGuard<'a> {
        TaskRegistryGuard {
            entries,
            changed: &self.changed,
            mutated: false,
        }
    }

    pub(super) fn subscribe(&self) -> watch::Receiver<()> {
        self.changed.subscribe()
    }
}

pub(super) struct TaskRegistryGuard<'a> {
    entries: MutexGuard<'a, HashMap<String, TorrentTaskEntry>>,
    changed: &'a watch::Sender<()>,
    mutated: bool,
}

impl Deref for TaskRegistryGuard<'_> {
    type Target = HashMap<String, TorrentTaskEntry>;

    fn deref(&self) -> &Self::Target {
        &self.entries
    }
}

impl DerefMut for TaskRegistryGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.mutated = true;
        &mut self.entries
    }
}

impl Drop for TaskRegistryGuard<'_> {
    fn drop(&mut self) {
        if self.mutated {
            // Notify while still holding the lock so a subscriber cannot observe
            // the changed entry before its corresponding publication notification.
            // Read-only guards do not wake their own terminal-state waiters.
            self.changed.send_replace(());
        }
    }
}
