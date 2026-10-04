//! Owner-only atomic state-file operations, independent of their stored schema.
use std::path::{Path, PathBuf};
use tokio::{fs::File, io::AsyncWriteExt};

// The caller owns cancellation and observation. Dropping an unfinished write has
// the same semantics as dropping a Tokio filesystem operation; no task is spawned.
pub(crate) struct AtomicStateFile {
    destination: PathBuf,
    temporary: PathBuf,
    file: Option<File>,
}

impl AtomicStateFile {
    pub(crate) async fn create(path: &Path) -> Result<Self, Box<dyn std::error::Error>> {
        let directory = path.parent().ok_or("atomic state path has no parent")?;
        let file_name = path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("state");
        let (temporary, file) = loop {
            let temporary =
                directory.join(format!(".{file_name}.{:016x}.tmp", rand::random::<u64>()));
            let mut options = tokio::fs::OpenOptions::new();
            options.create_new(true).write(true);
            #[cfg(unix)]
            options.mode(0o600);
            match options.open(&temporary).await {
                Ok(file) => break (temporary, file),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error.into()),
            }
        };
        Ok(Self {
            destination: path.to_owned(),
            temporary,
            file: Some(file),
        })
    }

    #[cfg(unix)]
    pub(crate) async fn set_owner_only(&self) -> std::io::Result<()> {
        use std::os::unix::fs::PermissionsExt;
        self.file
            .as_ref()
            .expect("atomic file is open")
            .set_permissions(std::fs::Permissions::from_mode(0o600))
            .await
    }

    pub(crate) async fn write_and_flush(&mut self, contents: &[u8]) -> std::io::Result<()> {
        let file = self.file.as_mut().expect("atomic file is open");
        file.write_all(contents).await?;
        file.flush().await
    }

    pub(crate) async fn sync_data(&self) -> std::io::Result<()> {
        self.file
            .as_ref()
            .expect("atomic file is open")
            .sync_data()
            .await
    }

    pub(crate) fn close(&mut self) {
        drop(self.file.take());
    }

    pub(crate) async fn replace(&self) -> std::io::Result<()> {
        tokio::fs::rename(&self.temporary, &self.destination).await
    }

    pub(crate) async fn discard(mut self) {
        drop(self.file.take());
        let _ = tokio::fs::remove_file(&self.temporary).await;
    }
}

pub(crate) async fn write_owner_only_atomic(
    path: &Path,
    contents: &[u8],
) -> Result<(), Box<dyn std::error::Error>> {
    let mut write = AtomicStateFile::create(path).await?;
    let error = {
        let result: Result<(), Box<dyn std::error::Error>> = async {
            #[cfg(unix)]
            write.set_owner_only().await?;
            write.write_and_flush(contents).await?;
            write.sync_data().await?;
            write.close();
            write.replace().await?;
            Ok(())
        }
        .await;
        match result {
            Ok(()) => return Ok(()),
            Err(error) => error.to_string(),
        }
    };
    write.discard().await;
    Err(std::io::Error::other(error).into())
}

pub(crate) async fn cleanup_legacy_temporary(
    path: &Path,
) -> Result<(), Box<dyn std::error::Error>> {
    match tokio::fs::symlink_metadata(path).await {
        Ok(metadata) if metadata.file_type().is_symlink() || metadata.is_file() => {
            tokio::fs::remove_file(path).await?;
        }
        Ok(_) => return Err("legacy temporary state path is not a regular file".into()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn failed_replace_keeps_destination_and_removes_temporary() {
        let directory = tempfile::tempdir().unwrap();
        let destination = directory.path().join("state.json");
        tokio::fs::create_dir(&destination).await.unwrap();
        tokio::fs::write(destination.join("owned"), b"preserve")
            .await
            .unwrap();
        assert!(
            write_owner_only_atomic(&destination, b"replacement")
                .await
                .is_err()
        );
        assert_eq!(
            tokio::fs::read(destination.join("owned")).await.unwrap(),
            b"preserve"
        );
        let mut entries = tokio::fs::read_dir(directory.path()).await.unwrap();
        assert_eq!(
            entries.next_entry().await.unwrap().unwrap().path(),
            destination
        );
        assert!(entries.next_entry().await.unwrap().is_none());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn replace_is_owner_only_and_does_not_follow_destination_symlink() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let directory = tempfile::tempdir().unwrap();
        let target = directory.path().join("external");
        let destination = directory.path().join("state.json");
        tokio::fs::write(&target, b"untouched").await.unwrap();
        symlink(&target, &destination).unwrap();
        write_owner_only_atomic(&destination, b"new state")
            .await
            .unwrap();
        assert_eq!(tokio::fs::read(&target).await.unwrap(), b"untouched");
        assert_eq!(tokio::fs::read(&destination).await.unwrap(), b"new state");
        let metadata = tokio::fs::symlink_metadata(&destination).await.unwrap();
        assert!(metadata.is_file());
        assert_eq!(metadata.permissions().mode() & 0o7777, 0o600);
    }
}
