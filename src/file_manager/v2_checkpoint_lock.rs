//! Operation-scoped v2 checkpoint locks. Atomic replacement changes the leaf inode,
//! so Unix keys use a pinned parent directory identity and a generated basename.
//! Public non-generated IDs and non-Unix platforms retain a conservative global
//! gate. This does not replace task lifecycle admission or protect against external
//! directory replacement while an operation is in flight.
use super::Clock;
use std::{io, path::Path};
use tokio::sync::{RwLock, RwLockWriteGuard};

static GATE: RwLock<()> = RwLock::const_new(());

// Only tests that deliberately hold a checkpoint guard across another acquire,
// or queue the fallback writer, participate. Production never takes this lock.
#[cfg(test)]
pub(super) static TEST_SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[cfg(unix)]
use std::{
    collections::HashMap,
    os::unix::fs::MetadataExt,
    sync::{Arc, LazyLock, Mutex, Weak},
};
#[cfg(unix)]
use tokio::sync::{OwnedMutexGuard, RwLockReadGuard};

#[cfg(unix)]
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct Key {
    device: u64,
    directory: u64,
    basename: [u8; 64],
}
#[cfg(unix)]
struct Resource {
    lock: Arc<tokio::sync::Mutex<()>>,
    // Pin the directory, not the replaceable state file, through wait and write.
    _parent: tokio::fs::File,
}
#[cfg(unix)]
static RESOURCES: LazyLock<Mutex<HashMap<Key, Weak<Resource>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

#[cfg(unix)]
fn generated_basename(path: &Path) -> Option<[u8; 64]> {
    let name = path.file_name()?.to_str()?.strip_suffix(".v2.json")?;
    if name.len() != 64 || !name.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let mut basename = [0; 64];
    for (out, byte) in basename.iter_mut().zip(name.bytes()) {
        *out = byte.to_ascii_lowercase();
    }
    Some(basename)
}

// Order is gate -> parent lookup -> short registry lookup -> resource lock.
// No operation holding a resource ever upgrades the gate to a writer.
enum Pending {
    #[cfg(unix)]
    Resource {
        resource: Arc<Resource>,
        gate: RwLockReadGuard<'static, ()>,
    },
    Global {
        gate: RwLockWriteGuard<'static, ()>,
    },
}
struct Request {
    pending: Pending,
    wait_us: u64,
    resolve_us: u64,
}

enum Held {
    #[cfg(unix)]
    Resource {
        // Release the lock before its directory pin, and the gate last.
        _lock: OwnedMutexGuard<()>,
        _resource: Arc<Resource>,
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

impl Request {
    async fn prepare(path: &Path) -> io::Result<Self> {
        let directory = path
            .parent()
            .ok_or_else(|| io::Error::other("v2 resume state path has no parent directory"))?;
        let directory = if directory.as_os_str().is_empty() {
            Path::new(".")
        } else {
            directory
        };
        #[cfg(unix)]
        if let Some(basename) = generated_basename(path) {
            let wait = Clock::start();
            let gate = GATE.read().await;
            let wait_us = wait.elapsed_us();
            let resolve = Clock::start();
            // Creation stays in persistence, never enable_persistence. It must
            // precede parent identity lookup for a previously absent directory.
            tokio::fs::create_dir_all(directory).await?;
            let parent = match tokio::fs::File::open(directory).await {
                Ok(parent) => parent,
                Err(error) if error.kind() == io::ErrorKind::PermissionDenied => {
                    // A writable/searchable directory need not be readable. The
                    // old writer supported it: retain that behavior under the
                    // conservative gate when its identity cannot be pinned.
                    // Release the reader first; never upgrade the fair gate.
                    drop(gate);
                    return Self::prepare_global(directory, wait_us, resolve.elapsed_us()).await;
                }
                Err(error) => return Err(error),
            };
            let metadata = parent.metadata().await?;
            let key = Key {
                device: metadata.dev(),
                directory: metadata.ino(),
                basename,
            };
            let resource = {
                let mut registry = RESOURCES.lock().unwrap_or_else(|error| error.into_inner());
                registry.retain(|_, resource| resource.strong_count() != 0);
                match registry.get(&key).and_then(Weak::upgrade) {
                    Some(resource) => resource,
                    None => {
                        let resource = Arc::new(Resource {
                            lock: Arc::new(tokio::sync::Mutex::new(())),
                            _parent: parent,
                        });
                        registry.insert(key, Arc::downgrade(&resource));
                        resource
                    }
                }
            };
            return Ok(Self {
                pending: Pending::Resource { resource, gate },
                wait_us,
                resolve_us: resolve.elapsed_us(),
            });
        }
        Self::prepare_global(directory, 0, 0).await
    }

    async fn prepare_global(
        directory: &Path,
        prior_wait_us: u64,
        prior_resolve_us: u64,
    ) -> io::Result<Self> {
        let wait = Clock::start();
        let gate = GATE.write().await;
        let wait_us = wait.elapsed_us();
        let resolve = Clock::start();
        tokio::fs::create_dir_all(directory).await?;
        Ok(Self {
            pending: Pending::Global { gate },
            wait_us: prior_wait_us.saturating_add(wait_us),
            resolve_us: prior_resolve_us.saturating_add(resolve.elapsed_us()),
        })
    }

    async fn lock(self) -> Guard {
        match self.pending {
            #[cfg(unix)]
            Pending::Resource { resource, gate } => {
                let wait = Clock::start();
                let lock = Arc::clone(&resource.lock).lock_owned().await;
                Guard {
                    wait_us: self.wait_us.saturating_add(wait.elapsed_us()),
                    resolve_us: self.resolve_us,
                    scope: "resource",
                    _held: Held::Resource {
                        _lock: lock,
                        _resource: resource,
                        _gate: gate,
                    },
                }
            }
            Pending::Global { gate } => Guard {
                wait_us: self.wait_us,
                resolve_us: self.resolve_us,
                scope: "global",
                _held: Held::Global { _gate: gate },
            },
        }
    }
}

pub(super) async fn acquire(path: &Path) -> io::Result<Guard> {
    Ok(Request::prepare(path).await?.lock().await)
}

#[cfg(all(test, unix))]
impl Guard {
    pub(super) fn other_resource_owners(&self) -> usize {
        match &self._held {
            Held::Resource {
                _resource: resource,
                ..
            } => Arc::strong_count(resource).saturating_sub(1),
            Held::Global { .. } => 0,
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use futures_util::poll;

    fn filename(value: u8) -> String {
        format!("{}.v2.json", hex::encode([value; 32]))
    }
    fn resource(request: &Request) -> &Arc<Resource> {
        match &request.pending {
            Pending::Resource { resource, .. } => resource,
            Pending::Global { .. } => panic!("expected a generated resource name"),
        }
    }

    #[tokio::test]
    async fn v2_resource_lock_serializes_aliases_across_atomic_leaf_replacement() {
        let _serial = TEST_SERIAL.lock().await;
        let cwd = std::env::current_dir().unwrap();
        let directory = tempfile::tempdir_in(&cwd).unwrap();
        let parent = directory.path().join("MiXeD");
        let path = parent.join(filename(0xab));
        assert!(!parent.exists());
        let first = Request::prepare(&path).await.unwrap();
        let owner = Arc::clone(resource(&first));
        let held = first.lock().await;
        assert!(parent.is_dir());
        let alias = directory.path().join("alias");
        std::os::unix::fs::symlink(&parent, &alias).unwrap();
        let relative = path.strip_prefix(&cwd).unwrap().to_path_buf();
        let mut aliases = vec![
            relative,
            alias.join(filename(0xab)),
            parent.join(format!(
                "{}.v2.json",
                hex::encode([0xab; 32]).to_uppercase()
            )),
        ];
        let case_parent = directory.path().join("mixed");
        if case_parent.exists() {
            aliases.push(case_parent.join(filename(0xab)));
        }
        for alias in aliases {
            let same = Request::prepare(&alias).await.unwrap();
            assert!(Arc::ptr_eq(&owner, resource(&same)));
            let mut waiting = Box::pin(same.lock());
            assert!(poll!(&mut waiting).is_pending());
            drop(waiting);
        }
        tokio::fs::write(&path, b"old").await.unwrap();
        let replacement = parent.join("replacement");
        tokio::fs::write(&replacement, b"new").await.unwrap();
        tokio::fs::rename(replacement, &path).await.unwrap();
        let same = Request::prepare(&path).await.unwrap();
        assert!(Arc::ptr_eq(&owner, resource(&same)));
        let mut waiting = Box::pin(same.lock());
        assert!(poll!(&mut waiting).is_pending());
        drop(held);
        drop(waiting.await);
    }

    #[tokio::test]
    async fn v2_resource_lock_separates_files_and_pins_replaced_parent_identity() {
        let _serial = TEST_SERIAL.lock().await;
        let directory = tempfile::tempdir().unwrap();
        let parent = directory.path().join("state");
        let first = Request::prepare(&parent.join(filename(1))).await.unwrap();
        let owner = Arc::clone(resource(&first));
        let held = first.lock().await;
        let other = Request::prepare(&parent.join(filename(2))).await.unwrap();
        assert!(!Arc::ptr_eq(&owner, resource(&other)));
        let mut other = Box::pin(other.lock());
        assert!(poll!(&mut other).is_ready());
        // Retaining the old directory handle prevents inode reuse. Recreating a
        // path denotes a different parent; external replacement is not fenced.
        tokio::fs::rename(&parent, directory.path().join("old-state"))
            .await
            .unwrap();
        let replacement = Request::prepare(&parent.join(filename(1))).await.unwrap();
        assert!(!Arc::ptr_eq(&owner, resource(&replacement)));
        assert_ne!(
            owner._parent.metadata().await.unwrap().ino(),
            resource(&replacement)
                ._parent
                .metadata()
                .await
                .unwrap()
                .ino()
        );
        drop(replacement.lock().await);
        drop(held);
    }

    #[tokio::test]
    async fn v2_resource_lock_fallback_conflicts_with_generated_names_and_cancels_cleanly() {
        let _serial = TEST_SERIAL.lock().await;
        let directory = tempfile::tempdir().unwrap();
        let generated = directory.path().join(filename(3));
        let arbitrary = directory.path().join("Custom-任意-ID.v2.json");
        assert!(generated_basename(&arbitrary).is_none());
        let normal = acquire(&generated).await.unwrap();
        let mut fallback = Box::pin(acquire(&arbitrary));
        assert!(poll!(&mut fallback).is_pending());
        // Dropping the queued global writer must not strand the gate.
        drop(fallback);
        drop(normal);
        let fallback = acquire(&arbitrary).await.unwrap();
        assert_eq!(fallback.scope, "global");
        let mut normal = Box::pin(acquire(&generated));
        assert!(poll!(&mut normal).is_pending());
        drop(normal);
        drop(fallback);
        assert_eq!(acquire(&generated).await.unwrap().scope, "resource");
    }

    #[tokio::test]
    async fn v2_resource_lock_reclaims_expired_registry_entries() {
        let _serial = TEST_SERIAL.lock().await;
        let directory = tempfile::tempdir().unwrap();
        let metadata = tokio::fs::metadata(directory.path()).await.unwrap();
        for value in 0..32 {
            drop(
                acquire(&directory.path().join(filename(value)))
                    .await
                    .unwrap(),
            );
        }
        // Each lookup sweeps dead weak entries. Only the last expired entry can
        // remain for this otherwise idle parent; history does not grow the map.
        let count = RESOURCES
            .lock()
            .unwrap()
            .keys()
            .filter(|key| key.device == metadata.dev() && key.directory == metadata.ino())
            .count();
        assert!(count <= 1);
        let elsewhere = tempfile::tempdir().unwrap();
        let _other = acquire(&elsewhere.path().join(filename(1))).await.unwrap();
        assert!(
            !RESOURCES
                .lock()
                .unwrap()
                .keys()
                .any(|key| key.device == metadata.dev() && key.directory == metadata.ino())
        );
    }
}
