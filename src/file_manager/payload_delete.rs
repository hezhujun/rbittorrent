//! Delete only metainfo-owned payload paths while holding the reservation lock.
use super::*;

pub(crate) async fn delete_v1(file: &FileItem) -> Result<(), Box<dyn std::error::Error>> {
    let root = Path::new(
        file.dir_path
            .as_deref()
            .ok_or("missing download directory")?,
    );
    let paths = RuntimeDataManager::normalized_payload_paths(file).await?;
    delete_owned(root, &file.id, paths).await
}

pub(crate) async fn delete_v2(file: &V2FileItem) -> Result<(), Box<dyn std::error::Error>> {
    let paths = RuntimeDataManager::normalized_v2_payload_paths(file).await?;
    delete_owned(&file.download_directory, &file.id, paths).await
}

async fn check_parent(root: &Path, path: &Path) -> Result<bool, Box<dyn std::error::Error>> {
    let relative = path.strip_prefix(root)?;
    if relative.as_os_str().is_empty()
        || relative
            .components()
            .any(|c| !matches!(c, Component::Normal(_)))
    {
        return Err("unsafe payload deletion path".into());
    }
    let mut parent = root.to_path_buf();
    if let Some(parts) = relative.parent() {
        for part in parts.components() {
            parent.push(part);
            match tokio::fs::symlink_metadata(&parent).await {
                Ok(meta) if !meta.is_dir() || meta.file_type().is_symlink() => {
                    return Err(
                        "refusing to traverse payload parent symlink or non-directory".into(),
                    );
                }
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
                Err(e) => return Err(e.into()),
            }
        }
    }
    Ok(true)
}

async fn delete_owned(
    root: &Path,
    id: &str,
    mut paths: Vec<PathBuf>,
) -> Result<(), Box<dyn std::error::Error>> {
    let root = tokio::fs::canonicalize(root).await?;
    // Partial blocks belong to this identity too; do not recurse through cache directories.
    use sha2::{Digest as _, Sha256};
    let cache = root
        .join(".rbittorrent/partial-pieces")
        .join(hex::encode(Sha256::digest(id.as_bytes())));
    if check_parent(&root, &cache.join("probe")).await? {
        match tokio::fs::read_dir(&cache).await {
            Ok(mut entries) => {
                while let Some(entry) = entries.next_entry().await? {
                    let path = entry.path();
                    if path.extension().is_some_and(|ext| ext == "json")
                        && path
                            .file_stem()
                            .and_then(|stem| stem.to_str())
                            .is_some_and(|stem| stem.parse::<u32>().is_ok())
                    {
                        paths.push(path);
                    }
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
    }
    let reservations = PAYLOAD_PATH_RESERVATIONS.lock().await;
    RuntimeDataManager::ensure_payload_reservations_available(id, &paths, &reservations)?;
    // Validate every parent and leaf before removing any payload. Never recursively
    // remove a directory: other torrents and user files may share it.
    for path in &paths {
        if check_parent(&root, path).await? {
            match tokio::fs::symlink_metadata(path).await {
                Ok(meta) if !meta.is_file() && !meta.file_type().is_symlink() => {
                    return Err("payload deletion target is not a file".into());
                }
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
    }
    for path in &paths {
        if !check_parent(&root, path).await? {
            continue;
        }
        match tokio::fs::remove_file(path).await {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
    }
    let mut directories = std::collections::BTreeSet::new();
    for path in &paths {
        let mut parent = path.parent();
        while let Some(dir) = parent {
            if dir == root || !dir.starts_with(&root) {
                break;
            }
            directories.insert(dir.to_path_buf());
            parent = dir.parent();
        }
    }
    for directory in directories.into_iter().rev() {
        // Only empty directories are removable, and cleanup is best effort.
        let _ = tokio::fs::remove_dir(directory).await;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn deletes_only_owned_files_and_tolerates_missing_files() {
        let dir = tempfile::tempdir().unwrap();
        let root = tokio::fs::canonicalize(dir.path()).await.unwrap();
        tokio::fs::create_dir(root.join("shared")).await.unwrap();
        let owned = root.join("shared/owned");
        let other = root.join("shared/other");
        tokio::fs::write(&owned, b"payload").await.unwrap();
        tokio::fs::write(&other, b"unrelated").await.unwrap();
        delete_owned(&root, "owner", vec![owned.clone(), root.join("missing")])
            .await
            .unwrap();
        assert!(!owned.exists());
        assert_eq!(tokio::fs::read(other).await.unwrap(), b"unrelated");
        delete_owned(&root, "owner", vec![owned]).await.unwrap();
    }

    #[tokio::test]
    async fn conflicting_owner_prevents_deletion() {
        let dir = tempfile::tempdir().unwrap();
        let root = tokio::fs::canonicalize(dir.path()).await.unwrap();
        let path = root.join("shared");
        tokio::fs::write(&path, b"keep").await.unwrap();
        PAYLOAD_PATH_RESERVATIONS
            .lock()
            .await
            .insert(path.clone(), "other".into());
        assert!(
            delete_owned(&root, "owner", vec![path.clone()])
                .await
                .is_err()
        );
        assert!(path.exists());
        PAYLOAD_PATH_RESERVATIONS.lock().await.remove(&path);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn refuses_parent_symlinks_and_unlinks_leaf_without_following_it() {
        let dir = tempfile::tempdir().unwrap();
        let root = tokio::fs::canonicalize(dir.path()).await.unwrap();
        let outside = tempfile::tempdir().unwrap();
        let target = outside.path().join("keep");
        tokio::fs::write(&target, b"keep").await.unwrap();
        std::os::unix::fs::symlink(outside.path(), root.join("parent")).unwrap();
        assert!(
            delete_owned(&root, "owner", vec![root.join("parent/keep")])
                .await
                .is_err()
        );
        std::os::unix::fs::symlink(&target, root.join("leaf")).unwrap();
        delete_owned(&root, "owner", vec![root.join("leaf")])
            .await
            .unwrap();
        assert_eq!(tokio::fs::read(target).await.unwrap(), b"keep");
        assert!(
            delete_owned(&root, "owner", vec![root.join("../escape")])
                .await
                .is_err()
        );
    }
}
