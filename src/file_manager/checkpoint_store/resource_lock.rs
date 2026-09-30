//! v1 checkpoint coordination. Completed batches lock the directories containing
//! every state file and its metadata blobs. Exact saves and removal retain an
//! exclusive gate. Directory identity is pinned only for this operation; external
//! directory replacement remains outside the in-process coordination contract.
use super::super::Clock;
#[cfg(unix)]
use std::path::Path;
use std::path::PathBuf;
use tokio::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

static GATE: RwLock<()> = RwLock::const_new(());

// Keep the old call sites explicit: their complete transactions still exclude
// every completed batch, including batches waiting for resource locks.
pub(in crate::file_manager) struct GlobalWriteLock;
impl GlobalWriteLock {
    pub(in crate::file_manager) async fn lock(&self) -> RwLockWriteGuard<'static, ()> {
        GATE.write().await
    }
}

#[cfg(unix)]
use std::{
    collections::{BTreeSet, HashMap},
    os::unix::fs::MetadataExt,
    sync::{Arc, LazyLock, Mutex, Weak},
};
#[cfg(unix)]
use tokio::sync::OwnedMutexGuard;

#[cfg(unix)]
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
struct Key {
    device: u64,
    directory: u64,
}
#[cfg(unix)]
struct Resource {
    lock: Arc<tokio::sync::Mutex<()>>,
    _directory: DirectoryPin,
}
#[cfg(all(unix, not(test)))]
type DirectoryPin = std::fs::File;
#[cfg(all(unix, test))]
type DirectoryPin = blocking_test::Pin;

#[cfg(unix)]
static RESOURCES: LazyLock<Mutex<HashMap<Key, Weak<Resource>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

pub(super) struct Admission {
    gate: RwLockReadGuard<'static, ()>,
    wait_us: u64,
}

#[cfg(unix)]
struct ResourceLocks {
    _locks: Vec<OwnedMutexGuard<()>>,
    _resources: Vec<Arc<Resource>>,
}

enum Held {
    #[cfg(unix)]
    Resources {
        // Locks and their pinned identities must outlive all checkpoint I/O.
        _locks: ResourceLocks,
        _gate: RwLockReadGuard<'static, ()>,
    },
    Global {
        _gate: RwLockWriteGuard<'static, ()>,
    },
}
pub(super) struct Guard {
    pub(super) wait_us: u64,
    pub(super) resolve_us: u64,
    pub(super) scope: &'static str,
    _held: Held,
}

pub(super) async fn begin_completed() -> Admission {
    let wait = Clock::start();
    let gate = GATE.read().await;
    Admission {
        gate,
        wait_us: wait.elapsed_us(),
    }
}

#[cfg(unix)]
fn resolve_directories(paths: &[PathBuf]) -> Option<Vec<(Key, DirectoryPin)>> {
    let mut directories = BTreeSet::new();
    for path in paths {
        let parent = path.parent()?;
        let parent = if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        };
        directories.insert((parent.to_path_buf(), false));
        directories.insert((parent.join(".checkpoint-meta"), true));
    }
    if directories.is_empty() {
        return None;
    }
    let mut pinned = Vec::new();
    for (path, metadata_directory) in directories {
        // Do not create missing directories or alter permissions while resolving
        // identity. Legacy/first saves use the gate and retain their I/O ordering.
        let before = std::fs::symlink_metadata(&path).ok()?;
        if metadata_directory && (before.file_type().is_symlink() || !before.is_dir()) {
            return None;
        }
        let directory = std::fs::File::open(&path).ok()?;
        let metadata = directory.metadata().ok()?;
        if !metadata.is_dir() {
            return None;
        }
        if metadata_directory && (before.dev() != metadata.dev() || before.ino() != metadata.ino())
        {
            return None;
        }
        #[cfg(test)]
        let directory = DirectoryPin::from(directory);
        pinned.push((
            Key {
                device: metadata.dev(),
                directory: metadata.ino(),
            },
            directory,
        ));
    }
    pinned.sort_unstable_by_key(|(key, _)| *key);
    pinned.dedup_by_key(|(key, _)| *key);
    Some(pinned)
}

#[cfg(unix)]
async fn resolve(paths: &[PathBuf]) -> Option<Vec<Arc<Resource>>> {
    let paths = paths.to_vec();
    #[cfg(test)]
    let hook = blocking_test::HOOK
        .try_with(|hook| hook.borrow_mut().take())
        .ok()
        .flatten();
    // Only copied paths and temporary directory pins enter the blocking job.
    // If its caller is cancelled, an already-started read can finish, but owns
    // no admission/request/resource/registry and cannot publish a checkpoint.
    // Tokio drops an unreceived result, releasing any late directory pins.
    let pinned = tokio::task::spawn_blocking(move || {
        let pinned = resolve_directories(&paths);
        #[cfg(test)]
        let pinned = blocking_test::after_resolve(hook, pinned);
        pinned
    })
    .await
    .ok()??;
    // Join failure and any incomplete identity set retain the conservative
    // fallback. Registration only happens on the surviving async caller.
    let mut registry = RESOURCES.lock().unwrap_or_else(|error| error.into_inner());
    registry.retain(|_, entry| entry.strong_count() != 0);
    Some(
        pinned
            .into_iter()
            .map(
                |(key, directory)| match registry.get(&key).and_then(Weak::upgrade) {
                    Some(resource) => resource,
                    None => {
                        let resource = Arc::new(Resource {
                            lock: Arc::new(tokio::sync::Mutex::new(())),
                            _directory: directory,
                        });
                        registry.insert(key, Arc::downgrade(&resource));
                        resource
                    }
                },
            )
            .collect(),
    )
}

impl Admission {
    pub(super) async fn lock(self, paths: &[PathBuf]) -> Guard {
        let resolve_clock = Clock::start();
        #[cfg(unix)]
        if let Some(resources) = resolve(paths).await {
            let resolve_us = resolve_clock.elapsed_us();
            let wait = Clock::start();
            let mut locks = Vec::with_capacity(resources.len());
            // All operations use the same total order, including overlapping
            // multi-directory batches. Never upgrade the gate while holding any.
            for resource in &resources {
                locks.push(Arc::clone(&resource.lock).lock_owned().await);
            }
            return Guard {
                wait_us: self.wait_us.saturating_add(wait.elapsed_us()),
                resolve_us,
                scope: "resource",
                _held: Held::Resources {
                    _locks: ResourceLocks {
                        _locks: locks,
                        _resources: resources,
                    },
                    _gate: self.gate,
                },
            };
        }
        #[cfg(not(unix))]
        let _ = paths;
        let resolve_us = resolve_clock.elapsed_us();
        // Resolution has dropped every temporary pin before this fallback.
        // Drop the reader before waiting for the fair writer gate; callers must
        // likewise hold no strong references to other pending requests yet.
        drop(self.gate);
        let wait = Clock::start();
        let gate = GATE.write().await;
        Guard {
            wait_us: self.wait_us.saturating_add(wait.elapsed_us()),
            resolve_us,
            scope: "global",
            _held: Held::Global { _gate: gate },
        }
    }
}

// A test admission owns one real read gate for multiple resource operations.
// It is separate from the resource guards so a held resource can be released
// while another operation still borrows the same admission. This avoids a test
// deadlock with fair gate writers from other concurrently executing tests.
#[cfg(test)]
static TEST_SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[cfg(test)]
pub(in crate::file_manager) struct TestAdmission {
    _gate: RwLockReadGuard<'static, ()>,
    _serial: tokio::sync::MutexGuard<'static, ()>,
}
#[cfg(test)]
pub(in crate::file_manager) struct ResourceTestGuard<'a> {
    #[cfg(unix)]
    locks: ResourceLocks,
    _admission: &'a TestAdmission,
}
#[cfg(test)]
impl ResourceTestGuard<'_> {
    pub(in crate::file_manager) fn scope(&self) -> &'static str {
        "resource"
    }
    pub(in crate::file_manager) fn other_resource_owners(&self) -> usize {
        #[cfg(unix)]
        return self
            .locks
            ._resources
            .iter()
            .map(|resource| Arc::strong_count(resource).saturating_sub(1))
            .max()
            .unwrap_or(0);
        #[cfg(not(unix))]
        0
    }
}
#[cfg(test)]
impl TestAdmission {
    pub(in crate::file_manager) async fn lock(
        &self,
        paths: &[PathBuf],
    ) -> Result<ResourceTestGuard<'_>, &'static str> {
        #[cfg(unix)]
        {
            let resources = resolve(paths)
                .await
                .ok_or("test resource identity is unavailable")?;
            let mut locks = Vec::with_capacity(resources.len());
            for resource in &resources {
                locks.push(Arc::clone(&resource.lock).lock_owned().await);
            }
            Ok(ResourceTestGuard {
                locks: ResourceLocks {
                    _locks: locks,
                    _resources: resources,
                },
                _admission: self,
            })
        }
        #[cfg(not(unix))]
        {
            let _ = paths;
            Err("test resource locks require Unix identities")
        }
    }
}
#[cfg(test)]
pub(in crate::file_manager) async fn test_admission() -> TestAdmission {
    let serial = TEST_SERIAL.lock().await;
    TestAdmission {
        _gate: GATE.read().await,
        _serial: serial,
    }
}

#[cfg(all(test, unix))]
mod blocking_test {
    use super::{Arc, Key};
    use std::cell::RefCell;
    use tokio::sync::oneshot;

    tokio::task_local! {
        pub(super) static HOOK: RefCell<Option<Hook>>;
    }

    pub(super) enum Hook {
        Pause {
            ready: oneshot::Sender<Vec<Key>>,
            release: std::sync::mpsc::Receiver<()>,
            dropped: oneshot::Sender<()>,
        },
        Panic,
    }

    // The File field is dropped before its last marker. Thus the notification
    // observes actual returned-pin destruction, not merely closure completion.
    pub(super) struct Pin {
        _file: std::fs::File,
        marker: Option<Arc<DropSignal>>,
    }
    impl From<std::fs::File> for Pin {
        fn from(file: std::fs::File) -> Self {
            Self {
                _file: file,
                marker: None,
            }
        }
    }
    struct DropSignal(Option<oneshot::Sender<()>>);
    impl Drop for DropSignal {
        fn drop(&mut self) {
            if let Some(sender) = self.0.take() {
                let _ = sender.send(());
            }
        }
    }

    pub(super) fn after_resolve(
        hook: Option<Hook>,
        mut pinned: Option<Vec<(Key, Pin)>>,
    ) -> Option<Vec<(Key, Pin)>> {
        match hook {
            Some(Hook::Pause {
                ready,
                release,
                dropped,
            }) => {
                let marker = Arc::new(DropSignal(Some(dropped)));
                let mut keys = Vec::new();
                if let Some(pins) = &mut pinned {
                    for (key, pin) in pins {
                        pin.marker = Some(Arc::clone(&marker));
                        keys.push(*key);
                    }
                }
                drop(marker);
                let _ = ready.send(keys);
                // Dropping the sender on an assertion failure also releases the
                // worker; no test failure can strand the blocking pool forever.
                let _ = release.recv();
            }
            Some(Hook::Panic) => panic!("injected directory resolver panic"),
            None => (),
        }
        pinned
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use futures_util::poll;
    use std::time::Duration;

    async fn namespace(path: &Path) {
        tokio::fs::create_dir_all(path.join(".checkpoint-meta"))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn v1_resource_identity_handles_directory_aliases_and_atomic_leaf_replacement() {
        let _serial = TEST_SERIAL.lock().await;
        let cwd = std::env::current_dir().unwrap();
        let temporary = tempfile::tempdir_in(&cwd).unwrap();
        let parent = temporary.path().join("MiXeD-目录");
        namespace(&parent).await;
        let path = parent.join("files.json");
        let resources = resolve(std::slice::from_ref(&path)).await.unwrap();
        assert_eq!(resources.len(), 2);
        let alias = temporary.path().join("alias");
        std::os::unix::fs::symlink(&parent, &alias).unwrap();
        let mut aliases = vec![
            alias.join("files.json"),
            path.strip_prefix(&cwd).unwrap().to_path_buf(),
            parent.join("other-manifest.json"),
        ];
        let case_alias = temporary.path().join("mixed-目录");
        if case_alias.exists() {
            aliases.push(case_alias.join("files.json"));
        }
        tokio::fs::write(&path, b"old").await.unwrap();
        let replacement = parent.join("replacement");
        tokio::fs::write(&replacement, b"new").await.unwrap();
        tokio::fs::rename(&replacement, &path).await.unwrap();
        aliases.push(path);
        for alias in aliases {
            let other = resolve(&[alias]).await.unwrap();
            assert_eq!(resources.len(), other.len());
            assert!(resources.iter().zip(&other).all(|(a, b)| Arc::ptr_eq(a, b)));
        }
        let weak = Arc::downgrade(&resources[0]);
        drop(resources);
        assert!(
            weak.upgrade().is_none(),
            "the registry must not retain pins"
        );
    }

    #[tokio::test]
    async fn v1_resource_sets_sort_deduplicate_and_cover_nested_metadata_targets() {
        let _serial = TEST_SERIAL.lock().await;
        let temporary = tempfile::tempdir().unwrap();
        let first = temporary.path().join("first");
        let second = temporary.path().join("second");
        namespace(&first).await;
        namespace(&second).await;
        namespace(&first.join(".checkpoint-meta")).await;
        let a = first.join("files.json");
        let b = second.join("payload.rbittorrent");
        let forward = resolve(&[a.clone(), b.clone(), a.clone()]).await.unwrap();
        let reverse = resolve(&[b, a.clone()]).await.unwrap();
        assert_eq!(forward.len(), 4);
        assert!(forward.iter().zip(&reverse).all(|(a, b)| Arc::ptr_eq(a, b)));
        let manifest = resolve(&[a]).await.unwrap();
        let nested = resolve(&[first.join(".checkpoint-meta").join("custom.json")])
            .await
            .unwrap();
        assert!(
            manifest
                .iter()
                .any(|a| nested.iter().any(|b| Arc::ptr_eq(a, b))),
            "a custom manifest inside another metadata directory must conflict"
        );
    }

    #[tokio::test]
    async fn v1_resource_waiter_cancellation_and_independent_progress_share_one_test_admission() {
        let temporary = tempfile::tempdir().unwrap();
        let first = temporary.path().join("first");
        let second = temporary.path().join("second");
        namespace(&first).await;
        namespace(&second).await;
        let a = [first.join("files.json")];
        let b = [second.join("files.json")];
        let admission = test_admission().await;
        let held = admission.lock(&a).await.unwrap();
        let mut waiting = Box::pin(admission.lock(&a));
        tokio::time::timeout(Duration::from_secs(2), async {
            tokio::select! {
                result = &mut waiting => panic!("shared resource escaped its guard: {}", result.is_ok()),
                () = async {
                    while held.other_resource_owners() == 0 {
                        tokio::task::yield_now().await;
                    }
                } => (),
            }
        }).await.expect("the waiter must resolve the same pinned resource");
        let mut writer = Box::pin(GATE.write());
        assert!(poll!(&mut writer).is_pending());
        // This uses the already admitted reader; a fair pending writer cannot
        // turn an artificial test hold into a reader/writer dependency cycle.
        let other = tokio::time::timeout(Duration::from_secs(2), admission.lock(&b))
            .await
            .unwrap()
            .unwrap();
        drop(waiting);
        assert_eq!(held.other_resource_owners(), 0);
        drop(held);
        drop(other);
        drop(admission);
        drop(
            tokio::time::timeout(Duration::from_secs(2), writer)
                .await
                .unwrap(),
        );
    }

    #[tokio::test]
    async fn v1_resource_unknown_namespaces_fall_back_without_creating_or_changing_paths() {
        let _serial = TEST_SERIAL.lock().await;
        let temporary = tempfile::tempdir().unwrap();
        let missing = temporary.path().join("missing").join("files.json");
        let guard = begin_completed()
            .await
            .lock(std::slice::from_ref(&missing))
            .await;
        assert_eq!(guard.scope, "global");
        assert!(!missing.parent().unwrap().exists());
        drop(guard);
        let inline = temporary.path().join("inline");
        tokio::fs::create_dir(&inline).await.unwrap();
        let guard = begin_completed()
            .await
            .lock(&[inline.join("files.json")])
            .await;
        assert_eq!(guard.scope, "global");
        assert!(!inline.join(".checkpoint-meta").exists());
        drop(guard);
        let external = temporary.path().join("external");
        tokio::fs::create_dir(&external).await.unwrap();
        std::os::unix::fs::symlink(&external, inline.join(".checkpoint-meta")).unwrap();
        let guard = begin_completed()
            .await
            .lock(&[inline.join("files.json")])
            .await;
        assert_eq!(guard.scope, "global");
        assert!(
            tokio::fs::symlink_metadata(inline.join(".checkpoint-meta"))
                .await
                .unwrap()
                .file_type()
                .is_symlink()
        );
    }
    #[tokio::test]
    async fn v1_resource_cancelled_blocking_resolution_releases_gate_and_late_pins() {
        let _serial = TEST_SERIAL.lock().await;
        let temporary = tempfile::tempdir().unwrap();
        let parent = temporary.path().join("state");
        namespace(&parent).await;
        let path = parent.join("files.json");
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel();
        let hook = blocking_test::Hook::Pause {
            ready: ready_tx,
            release: release_rx,
            dropped: dropped_tx,
        };
        let mut caller = Box::pin(blocking_test::HOOK.scope(
            std::cell::RefCell::new(Some(hook)),
            async {
                begin_completed()
                    .await
                    .lock(std::slice::from_ref(&path))
                    .await
            },
        ));
        let keys = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::select! {
                _ = &mut caller => panic!("resolver returned before its blocking pause was released"),
                keys = ready_rx => keys.unwrap(),
            }
        }).await.unwrap();
        assert_eq!(keys.len(), 2);
        drop(caller);
        // The blocking closure still holds pins, but must not hold the gate.
        let writer = tokio::time::timeout(Duration::from_secs(2), GATE.write())
            .await
            .expect("cancelled resolution must not retain its admission");
        assert!(!path.exists());
        {
            let registry = RESOURCES.lock().unwrap();
            assert!(
                keys.iter()
                    .all(|key| registry.get(key).and_then(Weak::upgrade).is_none())
            );
        }
        release_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), dropped_rx)
            .await
            .expect("unreceived blocking results must close their pins")
            .unwrap();
        // A late completion cannot enter the registry or write behind removal's
        // exclusive gate. Check while still holding that gate.
        assert!(!path.exists());
        {
            let registry = RESOURCES.lock().unwrap();
            assert!(
                keys.iter()
                    .all(|key| registry.get(key).and_then(Weak::upgrade).is_none())
            );
        }
        drop(writer);
        assert!(resolve(std::slice::from_ref(&path)).await.is_some());
    }

    #[tokio::test]
    async fn v1_resource_blocking_join_failure_falls_back_and_next_resolution_recovers() {
        let _serial = TEST_SERIAL.lock().await;
        let temporary = tempfile::tempdir().unwrap();
        namespace(temporary.path()).await;
        let path = temporary.path().join("files.json");
        let guard = blocking_test::HOOK
            .scope(
                std::cell::RefCell::new(Some(blocking_test::Hook::Panic)),
                async {
                    begin_completed()
                        .await
                        .lock(std::slice::from_ref(&path))
                        .await
                },
            )
            .await;
        assert_eq!(guard.scope, "global");
        assert!(!path.exists());
        drop(guard);
        let guard = begin_completed()
            .await
            .lock(std::slice::from_ref(&path))
            .await;
        assert_eq!(guard.scope, "resource");
    }

    #[tokio::test]
    async fn v1_resource_blocking_resolution_rechecks_metadata_directory_each_time() {
        let _serial = TEST_SERIAL.lock().await;
        let temporary = tempfile::tempdir().unwrap();
        namespace(temporary.path()).await;
        let path = temporary.path().join("files.json");
        let initial = resolve(std::slice::from_ref(&path)).await.unwrap();
        let metadata = temporary.path().join(".checkpoint-meta");
        let old_metadata = temporary.path().join("old-meta");
        tokio::fs::rename(&metadata, &old_metadata).await.unwrap();
        // This target aliases the old pinned directory but is now a forbidden
        // metadata symlink. Fresh validation must reject it, not reuse its key.
        std::os::unix::fs::symlink(&old_metadata, &metadata).unwrap();
        assert!(resolve(std::slice::from_ref(&path)).await.is_none());
        tokio::fs::remove_file(&metadata).await.unwrap();
        namespace(temporary.path()).await;
        let current = resolve(std::slice::from_ref(&path)).await.unwrap();
        assert_eq!(current.len(), initial.len());
        assert_eq!(
            initial
                .iter()
                .filter(|a| current.iter().any(|b| Arc::ptr_eq(a, b)))
                .count(),
            1,
            "only the unchanged state parent may share its old resource"
        );
    }
}
