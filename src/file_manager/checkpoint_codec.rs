use super::checkpoint_model::{CheckpointSource, V1Checkpoint, V1CheckpointRef};
use super::*;
use serde::ser::SerializeMap;
#[cfg(test)]
#[path = "checkpoint_codec_tests.rs"]
mod tests;
use sha2::{Digest as _, Sha256};
use std::collections::{BTreeMap, VecDeque};
use std::sync::{
    Mutex,
    atomic::{AtomicBool, Ordering},
};

type StateResult<T> = Result<T, Box<dyn std::error::Error>>;

#[derive(Default)]
pub(super) struct CheckpointCodec {
    split: AtomicBool,
    // Small, process-local cache of already verified immutable metadata.
    blobs: Mutex<VecDeque<(PathBuf, String, Metainfo)>>,
}

#[derive(Serialize, Deserialize)]
struct Progress {
    id: String,
    metainfo_file_path: Option<String>,
    dir_path: Option<String>,
    status: FileDownloadStatus,
    total_size: u64,
    downloaded: u64,
    uploaded: u64,
    left: u64,
    #[serde(default)]
    selected_pieces: Vec<bool>,
    finished_pieces: Vec<bool>,
    verified_pieces: Vec<bool>,
    download_speed: u64,
    upload_speed: u64,
}

#[derive(Serialize, Deserialize)]
struct SplitState {
    checkpoint_version: u8,
    metainfo_blob: String,
    #[serde(flatten)]
    progress: Progress,
}

// Preserve the lexical field ordering of the former serde_json::Value map.
// Borrow progress directly rather than cloning bitmaps and building a JSON tree.
#[derive(Serialize)]
struct SplitStateRef<'a> {
    checkpoint_version: u8,
    dir_path: &'a Option<String>,
    download_speed: u64,
    downloaded: u64,
    finished_pieces: &'a [bool],
    id: &'a str,
    left: u64,
    metainfo_blob: String,
    metainfo_file_path: &'a Option<String>,
    selected_pieces: &'a [bool],
    status: &'a FileDownloadStatus,
    total_size: u64,
    upload_speed: u64,
    uploaded: u64,
    verified_pieces: &'a [bool],
}

impl Progress {
    #[cfg(test)]
    fn from_file(file: &FileItem) -> Self {
        Self {
            id: file.id.clone(),
            metainfo_file_path: file.metainfo_file_path.clone(),
            dir_path: file.dir_path.clone(),
            status: file.status.clone(),
            total_size: file.total_size,
            downloaded: file.downloaded,
            uploaded: file.uploaded,
            left: file.left,
            selected_pieces: file.selected_pieces.clone(),
            finished_pieces: file.finished_pieces.clone(),
            verified_pieces: file.verified_pieces.clone(),
            download_speed: file.download_speed,
            upload_speed: file.upload_speed,
        }
    }
    fn into_checkpoint(self, metainfo: Metainfo) -> V1Checkpoint {
        V1Checkpoint {
            id: self.id,
            metainfo,
            metainfo_file_path: self.metainfo_file_path,
            dir_path: self.dir_path,
            status: self.status,
            total_size: self.total_size,
            downloaded: self.downloaded,
            uploaded: self.uploaded,
            left: self.left,
            selected_pieces: self.selected_pieces,
            finished_pieces: self.finished_pieces,
            verified_pieces: self.verified_pieces,
            download_speed: self.download_speed,
            upload_speed: self.upload_speed,
        }
    }
}

impl CheckpointCodec {
    pub(super) fn enable(&self) {
        self.split.store(true, Ordering::Relaxed);
    }
    fn metadata_directory(path: &Path) -> StateResult<PathBuf> {
        Ok(path
            .parent()
            .ok_or("checkpoint path has no parent")?
            .join(".checkpoint-meta"))
    }
    async fn check_directory(directory: &Path, create: bool) -> StateResult<()> {
        if create {
            match tokio::fs::create_dir(directory).await {
                Ok(()) => (),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => (),
                Err(e) => return Err(e.into()),
            }
        }
        let metadata = tokio::fs::symlink_metadata(directory).await?;
        if metadata.file_type().is_symlink() || !metadata.is_dir() {
            return Err("checkpoint metadata directory is not a real directory".into());
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            // The directory was checked immediately above; no cross-operation
            // permission or directory identity cache is consulted here.
            if metadata.permissions().mode() & 0o7777 != 0o700 {
                #[cfg(test)]
                checkpoint_permission_tests::record(checkpoint_permission_tests::Chmod::Directory);
                tokio::fs::set_permissions(directory, std::fs::Permissions::from_mode(0o700))
                    .await?;
            }
        }
        Ok(())
    }
    fn cache(&self, path: PathBuf, hash: String, metainfo: Metainfo) {
        let mut cache = self
            .blobs
            .lock()
            .expect("checkpoint metadata cache poisoned");
        cache.retain(|entry| entry.0 != path || entry.1 != hash);
        while cache.len() >= 16 {
            cache.pop_front();
        }
        cache.push_back((path, hash, metainfo));
    }
    async fn prepare_split<'a>(
        &self,
        path: &Path,
        file: V1CheckpointRef<'a>,
    ) -> StateResult<SplitStateRef<'a>> {
        #[cfg(test)]
        tests::record_preparation(file.id);
        let directory = Self::metadata_directory(path)?;
        Self::check_directory(&directory, true).await?;
        let cached = self
            .blobs
            .lock()
            .expect("checkpoint metadata cache poisoned")
            .iter()
            .find(|(p, _, meta)| *p == directory && meta == file.metainfo)
            .map(|(_, h, _)| h.clone());
        if let Some(hash) = &cached {
            let blob = directory.join(format!("{hash}.json"));
            prepare_sensitive_file_for_read(&blob, &blob.with_extension("tmp")).await?;
        }
        let hash = match cached {
            Some(hash) if tokio::fs::try_exists(directory.join(format!("{hash}.json"))).await? => {
                hash
            }
            _ => {
                let bytes = serde_json::to_vec(file.metainfo)?;
                let hash = hex::encode(Sha256::digest(&bytes));
                let blob = directory.join(format!("{hash}.json"));
                prepare_sensitive_file_for_read(&blob, &blob.with_extension("tmp")).await?;
                match tokio::fs::read(&blob).await {
                    Ok(existing) if Sha256::digest(&existing) != Sha256::digest(&bytes) => {
                        return Err("checkpoint metadata digest mismatch".into());
                    }
                    Ok(_) => (),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                        write_owner_only_atomic(&blob, &bytes).await?
                    }
                    Err(e) => return Err(e.into()),
                }
                // Seal the blob and its directory entry before publishing a reference.
                #[cfg(unix)]
                {
                    tokio::fs::File::open(&directory).await?.sync_all().await?;
                    if let Some(parent) = directory.parent() {
                        tokio::fs::File::open(parent).await?.sync_all().await?;
                    }
                }
                self.cache(directory, hash.clone(), file.metainfo.clone());
                hash
            }
        };
        Ok(SplitStateRef {
            checkpoint_version: 2,
            dir_path: file.dir_path,
            download_speed: file.download_speed,
            downloaded: file.downloaded,
            finished_pieces: file.finished_pieces,
            id: file.id,
            left: file.left,
            metainfo_blob: hash,
            metainfo_file_path: file.metainfo_file_path,
            selected_pieces: file.selected_pieces,
            status: file.status,
            total_size: file.total_size,
            upload_speed: file.upload_speed,
            uploaded: file.uploaded,
            verified_pieces: file.verified_pieces,
        })
    }
    async fn decode(&self, path: &Path, value: serde_json::Value) -> StateResult<V1Checkpoint> {
        if value.get("checkpoint_version").is_none() {
            return Ok(serde_json::from_value(value)?);
        }
        let state: SplitState = serde_json::from_value(value)?;
        if state.checkpoint_version != 2
            || state.metainfo_blob.len() != 64
            || !state.metainfo_blob.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err("unsupported checkpoint version or invalid metadata reference".into());
        }
        self.enable();
        let directory = Self::metadata_directory(path)?;
        Self::check_directory(&directory, false).await?;
        let cached = self
            .blobs
            .lock()
            .expect("checkpoint metadata cache poisoned")
            .iter()
            .find(|(p, h, _)| *p == directory && *h == state.metainfo_blob)
            .map(|(_, _, meta)| meta.clone());
        let metainfo = match cached {
            Some(meta) => meta,
            None => {
                let blob = directory.join(format!("{}.json", state.metainfo_blob));
                prepare_sensitive_file_for_read(&blob, &blob.with_extension("tmp")).await?;
                let bytes = tokio::fs::read(&blob).await?;
                if hex::encode(Sha256::digest(&bytes)) != state.metainfo_blob {
                    return Err("checkpoint metadata digest mismatch".into());
                }
                let meta: Metainfo = serde_json::from_slice(&bytes)?;
                self.cache(directory, state.metainfo_blob, meta.clone());
                meta
            }
        };
        Ok(state.progress.into_checkpoint(metainfo))
    }
    pub(super) async fn encode_file<T: CheckpointSource>(
        &self,
        path: &Path,
        file: &T,
    ) -> StateResult<Vec<u8>> {
        let file = file.checkpoint();
        if !self.split.load(Ordering::Relaxed) {
            return Ok(serde_json::to_vec(&file)?);
        }
        Ok(serde_json::to_vec(&self.prepare_split(path, file).await?)?)
    }
    pub(super) async fn decode_file(&self, path: &Path, bytes: &[u8]) -> StateResult<FileItem> {
        self.decode(path, serde_json::from_slice(bytes)?)
            .await
            .map(Into::into)
    }
    pub(super) async fn encode_manifest<T: CheckpointSource>(
        &self,
        path: &Path,
        files: &HashMap<String, T>,
    ) -> StateResult<Vec<u8>> {
        if !self.split.load(Ordering::Relaxed) {
            return Ok(serde_json::to_vec(&InlineManifest(files))?);
        }
        let mut values = BTreeMap::new();
        // Prepare metadata in the original HashMap iteration order. Only the
        // final output is sorted, matching the old JSON Value map exactly.
        for (id, file) in files {
            values.insert(id, self.prepare_split(path, file.checkpoint()).await?);
        }
        Ok(serde_json::to_vec(&values)?)
    }
    pub(super) async fn decode_manifest(
        &self,
        path: &Path,
        bytes: &[u8],
    ) -> StateResult<HashMap<String, FileItem>> {
        Ok(self
            .decode_checkpoints(path, bytes)
            .await?
            .into_iter()
            .map(|(id, checkpoint)| (id, checkpoint.into()))
            .collect())
    }

    pub(super) async fn decode_checkpoints(
        &self,
        path: &Path,
        bytes: &[u8],
    ) -> StateResult<HashMap<String, V1Checkpoint>> {
        let values: serde_json::Map<String, serde_json::Value> = serde_json::from_slice(bytes)?;
        let mut files = HashMap::new();
        for (id, value) in values {
            files.insert(id, self.decode(path, value).await?);
        }
        Ok(files)
    }
}

// Adapt each entry while traversing the original map. Rebuilding a HashMap of
// snapshots here would change legacy byte order and split preparation order.
struct InlineManifest<'a, T>(&'a HashMap<String, T>);

impl<T: CheckpointSource> Serialize for InlineManifest<'_, T> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for (id, file) in self.0 {
            map.serialize_entry(id, &file.checkpoint())?;
        }
        map.end()
    }
}
