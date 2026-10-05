//! Immutable payload I/O inputs. No progress bitmap, tracker metadata, runtime
//! cache, reservation owner or checkpoint acknowledgement is carried by a plan.
use super::{FileItem, FileManager, PieceFileChunk, V2FileItem, v2_file_path};
use crate::metainfo::{MetainfoFile, MetainfoV2, V2PieceVerification};
use crate::peer::block::verify_piece_hash;
use std::borrow::Cow;
use std::error::Error;
use std::path::{Component, Path, PathBuf};
use tokio::io::{AsyncSeekExt, AsyncWriteExt, SeekFrom};

pub(super) struct V1LayoutRef<'a> {
    name: &'a str,
    file_info: &'a MetainfoFile,
    dir_path: Option<&'a str>,
}
impl<'a> From<&'a FileItem> for V1LayoutRef<'a> {
    fn from(file: &'a FileItem) -> Self {
        Self {
            name: &file.metainfo.info.name,
            file_info: &file.metainfo.info.file_info,
            dir_path: file.dir_path.as_deref(),
        }
    }
}
impl V1LayoutRef<'_> {
    fn get_file_relative_path(&self, index: usize) -> Option<PathBuf> {
        match self.file_info {
            MetainfoFile::File(_) => (index == 0).then(|| PathBuf::from(self.name)),
            MetainfoFile::Directory(directory) => directory.files.get(index).map(|file| {
                let mut path = PathBuf::from(self.name);
                path.extend(&file.path);
                path
            }),
        }
    }
    fn get_file_absolute_path(&self, index: usize) -> Option<PathBuf> {
        self.dir_path.and_then(|root| {
            self.get_file_relative_path(index)
                .map(|path| Path::new(root).join(path))
        })
    }
    pub(super) async fn validate_paths(&self) -> Result<(), Box<dyn std::error::Error>> {
        let download_directory = Path::new(self.dir_path.ok_or("dir path is none")?);
        let file_count = match self.file_info {
            MetainfoFile::File(_) => 1,
            MetainfoFile::Directory(directory) => directory.files.len(),
        };
        for file_index in 0..file_count {
            let (expected_length, padding, symlink_target) = match self.file_info {
                MetainfoFile::File(info) => (info.length, info.attributes.padding, None),
                MetainfoFile::Directory(directory) => {
                    let entry = &directory.files[file_index];
                    (
                        entry.length,
                        entry.attributes.padding,
                        entry
                            .attributes
                            .symlink
                            .then_some((entry.path.len(), entry.symlink_path.as_ref())),
                    )
                }
            };
            if padding {
                continue;
            }
            let relative_path = self
                .get_file_relative_path(file_index)
                .ok_or("file path is none")?;
            let mut existing_prefix = download_directory.to_path_buf();
            if let Some(parent) = relative_path.parent() {
                for component in parent.components() {
                    let Component::Normal(component) = component else {
                        return Err("payload path contains an unsafe component".into());
                    };
                    existing_prefix.push(component);
                    match tokio::fs::symlink_metadata(&existing_prefix).await {
                        Ok(metadata) if metadata.file_type().is_symlink() => {
                            return Err(format!(
                                "refusing to traverse managed payload symlink {}",
                                existing_prefix.display()
                            )
                            .into());
                        }
                        Ok(metadata) if !metadata.is_dir() => {
                            return Err(format!(
                                "managed payload parent is not a directory {}",
                                existing_prefix.display()
                            )
                            .into());
                        }
                        Ok(_) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => break,
                        Err(error) => return Err(error.into()),
                    }
                }
            }
            let payload_path = download_directory.join(relative_path);
            if let Some((path_depth, target_path)) = symlink_target {
                #[cfg(unix)]
                {
                    let target_path = target_path.ok_or("symlink path not found")?;
                    let mut expected_target = PathBuf::new();
                    for _ in 0..path_depth.saturating_sub(1) {
                        expected_target.push("..");
                    }
                    expected_target.extend(target_path);
                    match tokio::fs::symlink_metadata(&payload_path).await {
                        Ok(metadata) if metadata.file_type().is_symlink() => {
                            if tokio::fs::read_link(&payload_path).await? != expected_target {
                                return Err("existing symlink has a different target".into());
                            }
                        }
                        Ok(_) => {
                            return Err("refusing to replace an existing symlink path".into());
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => return Err(error.into()),
                    }
                }
                #[cfg(not(unix))]
                let _ = (path_depth, target_path, &payload_path);
                continue;
            }
            match tokio::fs::symlink_metadata(&payload_path).await {
                Ok(metadata) if metadata.file_type().is_symlink() => {
                    return Err(format!(
                        "refusing to read managed payload symlink {}",
                        payload_path.display()
                    )
                    .into());
                }
                Ok(metadata) if !metadata.is_file() => {
                    return Err(format!(
                        "managed payload path is not a regular file {}",
                        payload_path.display()
                    )
                    .into());
                }
                Ok(metadata) if metadata.len() > expected_length => {
                    return Err(format!(
                        "managed payload exceeds expected length: {} has {} bytes, expected {}",
                        payload_path.display(),
                        metadata.len(),
                        expected_length
                    )
                    .into());
                }
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    pub(super) async fn materialize_empty_files(&self) -> Result<(), Box<dyn std::error::Error>> {
        self.validate_paths().await?;
        let empty_file_indexes = match self.file_info {
            MetainfoFile::File(info)
                if info.length == 0 && !info.attributes.padding && !info.attributes.symlink =>
            {
                vec![0]
            }
            MetainfoFile::File(_) => Vec::new(),
            MetainfoFile::Directory(directory) => directory
                .files
                .iter()
                .enumerate()
                .filter(|(_, entry)| {
                    entry.length == 0 && !entry.attributes.padding && !entry.attributes.symlink
                })
                .map(|(index, _)| index)
                .collect(),
        };
        for file_index in empty_file_indexes {
            let path = self
                .get_file_absolute_path(file_index)
                .ok_or("file path is none")?;
            FileManager::materialize_empty_file(&path).await?;
        }
        Ok(())
    }

    #[cfg(unix)]
    pub(super) async fn materialize_symlinks(&self) -> Result<(), Box<dyn std::error::Error>> {
        let MetainfoFile::Directory(directory) = self.file_info else {
            return Ok(());
        };
        let download_directory = self.dir_path.ok_or("dir path is none")?;
        let torrent_root = Path::new(download_directory).join(self.name);

        for entry in directory
            .files
            .iter()
            .filter(|entry| entry.attributes.symlink)
        {
            let link_path = torrent_root.join(entry.path.iter().collect::<PathBuf>());
            let target_path = entry
                .symlink_path
                .as_ref()
                .ok_or("symlink path not found")?;
            let mut relative_target = PathBuf::new();
            for _ in 0..entry.path.len().saturating_sub(1) {
                relative_target.push("..");
            }
            relative_target.extend(target_path);

            match tokio::fs::symlink_metadata(&link_path).await {
                Ok(metadata) if metadata.file_type().is_symlink() => {
                    if tokio::fs::read_link(&link_path).await? != relative_target {
                        return Err("existing symlink has a different target".into());
                    }
                }
                Ok(_) => return Err("refusing to replace an existing symlink path".into()),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    if let Some(parent) = link_path.parent() {
                        tokio::fs::create_dir_all(parent).await?;
                    }
                    tokio::fs::symlink(&relative_target, &link_path).await?;
                }
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    #[cfg(not(unix))]
    pub(super) async fn materialize_symlinks(&self) -> Result<(), Box<dyn std::error::Error>> {
        let has_symlink = match self.file_info {
            MetainfoFile::File(_) => false,
            MetainfoFile::Directory(directory) => {
                directory.files.iter().any(|entry| entry.attributes.symlink)
            }
        };
        if has_symlink {
            return Err("symlink materialization is unsupported on this platform".into());
        }
        Ok(())
    }

    #[cfg(unix)]
    pub(super) async fn apply_executable_permissions(
        &self,
    ) -> Result<(), Box<dyn std::error::Error>> {
        use std::os::unix::fs::PermissionsExt;

        let executable_file_indexes: Vec<usize> = match self.file_info {
            MetainfoFile::File(info) if info.attributes.executable => vec![0],
            MetainfoFile::File(_) => Vec::new(),
            MetainfoFile::Directory(directory) => directory
                .files
                .iter()
                .enumerate()
                .filter(|(_, entry)| {
                    entry.attributes.executable
                        && !entry.attributes.symlink
                        && !entry.attributes.padding
                })
                .map(|(index, _)| index)
                .collect(),
        };

        for file_index in executable_file_indexes {
            let path = self
                .get_file_absolute_path(file_index)
                .ok_or("file path is none")?;
            let metadata = tokio::fs::metadata(&path).await?;
            let mode = metadata.permissions().mode();
            if mode & 0o111 != 0o111 {
                let permissions = std::fs::Permissions::from_mode(mode | 0o111);
                tokio::fs::set_permissions(path, permissions).await?;
            }
        }
        Ok(())
    }

    #[cfg(not(unix))]
    pub(super) async fn apply_executable_permissions(
        &self,
    ) -> Result<(), Box<dyn std::error::Error>> {
        Ok(())
    }
}

pub(crate) enum PayloadLayoutPlan {
    V1 {
        name: String,
        file_info: MetainfoFile,
        root: Option<String>,
    },
    V2 {
        root: PathBuf,
        empty_paths: Vec<Vec<String>>,
    },
}
impl PayloadLayoutPlan {
    pub(crate) fn v1(file: &FileItem) -> Self {
        Self::V1 {
            name: file.metainfo.info.name.clone(),
            file_info: file.metainfo.info.file_info.clone(),
            root: file.dir_path.clone(),
        }
    }
    pub(crate) fn v2(file: &V2FileItem) -> Self {
        Self::V2 {
            root: file.download_directory.clone(),
            empty_paths: file
                .metainfo
                .info
                .files
                .iter()
                .filter(|entry| entry.length == 0)
                .map(|entry| entry.path.clone())
                .collect(),
        }
    }
    pub(crate) async fn finish(&self) -> Result<(), Box<dyn Error>> {
        match self {
            Self::V1 {
                name,
                file_info,
                root,
            } => {
                let layout = V1LayoutRef {
                    name,
                    file_info,
                    dir_path: root.as_deref(),
                };
                layout.materialize_empty_files().await?;
                layout.materialize_symlinks().await?;
                layout.apply_executable_permissions().await
            }
            Self::V2 { root, empty_paths } => {
                let paths: Vec<&[String]> = empty_paths.iter().map(Vec::as_slice).collect();
                materialize_v2_paths(root, &paths).await
            }
        }
    }
    async fn finish_at_initial_completion(&self) -> Result<(), Box<dyn Error>> {
        match self {
            Self::V1 {
                name,
                file_info,
                root,
            } => {
                let layout = V1LayoutRef {
                    name,
                    file_info,
                    dir_path: root.as_deref(),
                };
                layout.materialize_symlinks().await?;
                layout.apply_executable_permissions().await
            }
            Self::V2 { .. } => self.finish().await,
        }
    }
}

struct WriteTarget {
    path: PathBuf,
    offset: u64,
    begin: usize,
    length: usize,
    create_parent: bool,
}

pub(super) struct WriteTargets(Vec<Result<Option<WriteTarget>, String>>);
impl WriteTargets {
    pub(super) fn v1(file: &FileItem, index: u64, length: usize) -> Result<Self, String> {
        Self::v1_inner(file, index, length, true)
    }

    fn v1_piece(file: &FileItem, index: u64, length: usize) -> Result<Self, String> {
        Self::v1_inner(file, index, length, false)
    }

    fn v1_inner(
        file: &FileItem,
        index: u64,
        length: usize,
        populate_cache: bool,
    ) -> Result<Self, String> {
        if index >= file.metainfo.info.pieces.len() as u64 {
            return Err("piece index out of range".into());
        }
        if file.dir_path.is_none() {
            return Err("dir path is none".into());
        }
        match &file.metainfo.info.file_info {
            MetainfoFile::File(info) => {
                let expected = if index == file.metainfo.info.pieces.len() as u64 - 1 {
                    info.length
                        - (file.metainfo.info.pieces.len() - 1) as u64
                            * file.metainfo.info.piece_length as u64
                } else {
                    file.metainfo.info.piece_length as u64
                };
                if length as u64 != expected {
                    return Err("piece length not match".into());
                }
                let path = file.get_file_absolute_path(0).ok_or("file path is none")?;
                Ok(Self(vec![Ok(Some(WriteTarget {
                    path,
                    offset: index * file.metainfo.info.piece_length as u64,
                    begin: 0,
                    length,
                    create_parent: false,
                }))]))
            }
            MetainfoFile::Directory(info) => {
                if populate_cache {
                    // The public writer retains its original lazy-cache side effect.
                    file.init_piece_to_files_map();
                }
                let chunks = if let Some(mapping) = file.piece_to_files_map.get() {
                    Cow::Borrowed(
                        mapping
                            .get(&index)
                            .ok_or("piece index out of range")?
                            .as_slice(),
                    )
                } else {
                    let chunks = piece_file_chunks(
                        &info.files,
                        index,
                        file.metainfo.info.piece_length as u64,
                    );
                    if chunks.is_empty() {
                        return Err("piece index out of range".into());
                    }
                    Cow::Owned(chunks)
                };
                let mut begin = 0;
                let mut targets = Vec::with_capacity(chunks.len());
                for chunk in chunks.iter() {
                    let Some(entry) = info.files.get(chunk.file_index) else {
                        targets.push(Err("file index out of range".into()));
                        break;
                    };
                    if entry.attributes.padding {
                        begin += chunk.length as usize;
                        targets.push(Ok(None));
                        continue;
                    }
                    let target = file
                        .get_file_absolute_path(chunk.file_index)
                        .ok_or_else(|| "file path is none".to_owned())
                        .map(|path| {
                            Some(WriteTarget {
                                path,
                                offset: chunk.file_offset,
                                begin,
                                length: chunk.length as usize,
                                create_parent: true,
                            })
                        });
                    targets.push(target);
                    begin += chunk.length as usize;
                }
                Ok(Self(targets))
            }
        }
    }
    pub(super) fn v2(
        metainfo: &MetainfoV2,
        root: &Path,
        index: usize,
        length: usize,
    ) -> Result<Self, String> {
        let location = metainfo
            .piece_location(index)
            .ok_or("piece index out of range")?;
        let path = v2_file_path(root, &location.path).map_err(|error| error.to_string())?;
        Ok(Self(vec![Ok(Some(WriteTarget {
            path,
            offset: location.offset,
            begin: 0,
            length,
            create_parent: true,
        }))]))
    }
    pub(super) async fn write(&self, piece: &[u8]) -> Result<(), Box<dyn Error>> {
        for target in &self.0 {
            let Some(target) = target.as_ref().map_err(|error| error.clone())? else {
                continue;
            };
            if target.create_parent
                && let Some(parent) = target.path.parent()
            {
                tokio::fs::create_dir_all(parent).await?;
            }
            let mut file = tokio::fs::File::options()
                .write(true)
                .create(true)
                .truncate(false)
                .open(&target.path)
                .await?;
            file.seek(SeekFrom::Start(target.offset)).await?;
            file.write_all(&piece[target.begin..target.begin + target.length])
                .await?;
            file.flush().await?;
            file.sync_data().await?;
        }
        Ok(())
    }
}

// Compute only this piece's intersections. Unlike the compatibility writer,
// capturing a shared-state plan must not initialize a whole-torrent cache while
// holding the torrent lock. Padding participates in geometry; empty files do not.
fn piece_file_chunks(
    files: &[crate::metainfo::MetainfoDirectoryFileInfo],
    index: u64,
    piece_length: u64,
) -> Vec<PieceFileChunk> {
    let mut skip = index * piece_length;
    let mut remaining = piece_length;
    let mut chunks = Vec::new();
    for (file_index, file) in files.iter().enumerate() {
        if skip >= file.length {
            skip -= file.length;
            continue;
        }
        let length = remaining.min(file.length - skip);
        chunks.push(PieceFileChunk {
            file_index,
            file_offset: skip,
            length,
        });
        remaining -= length;
        if remaining == 0 {
            break;
        }
        skip = 0;
    }
    chunks
}

enum PieceHash {
    V1([u8; 20]),
    V2(V2PieceVerification),
}

pub(crate) struct PayloadWritePlan {
    hash: PieceHash,
    targets: Result<WriteTargets, String>,
    layout: PayloadLayoutPlan,
    initial_completion: bool,
    downloaded: u64,
    left: u64,
    downloaded_delta: u64,
    payload_length: u64,
}

pub(crate) struct PayloadWriteReceipt {
    downloaded_delta: u64,
    completed_bytes: u64,
}
impl PayloadWriteReceipt {
    pub(crate) fn downloaded_delta(&self) -> u64 {
        self.downloaded_delta
    }
    pub(crate) fn completed_bytes(&self) -> u64 {
        self.completed_bytes
    }
}

impl PayloadWritePlan {
    pub(crate) fn v1(
        file: &FileItem,
        index: u32,
        received: u64,
        length: usize,
    ) -> Result<Self, Box<dyn Error>> {
        let length_u64 = u64::try_from(length)?;
        if received > length_u64 {
            return Err("downloaded byte count exceeds piece length".into());
        }
        let index = index as usize;
        let hash = *file
            .metainfo
            .info
            .pieces
            .get(index)
            .ok_or("piece index out of range")?;
        let finished = *file
            .finished_pieces
            .get(index)
            .ok_or("finished piece state is missing")?;
        let verified = *file
            .verified_pieces
            .get(index)
            .ok_or("verified piece state is missing")?;
        let selected = *file
            .selected_pieces
            .get(index)
            .ok_or("selected piece state is missing")?;
        if !selected {
            return Err("piece is not selected for download".into());
        }
        if finished || verified {
            return Err("piece is already completed".into());
        }
        file.downloaded
            .checked_add(received)
            .ok_or("downloaded byte count overflow")?;
        file.left
            .checked_sub(length_u64)
            .ok_or("piece length exceeds bytes left")?;
        Ok(Self {
            hash: PieceHash::V1(hash),
            targets: WriteTargets::v1_piece(file, index as u64, length),
            layout: PayloadLayoutPlan::v1(file),
            initial_completion: file
                .verified_pieces
                .iter()
                .enumerate()
                .all(|(i, done)| i == index || *done),
            downloaded: file.downloaded,
            left: file.left,
            downloaded_delta: received,
            payload_length: length_u64,
        })
    }
    pub(crate) fn v2(
        file: &V2FileItem,
        index: u32,
        received: u64,
        length: usize,
    ) -> Result<Self, Box<dyn Error>> {
        let payload_length = u64::try_from(length)?;
        if received != payload_length {
            return Err("v2 received byte count does not match assembled piece".into());
        }
        let index = index as usize;
        let selected = *file
            .selected_pieces
            .get(index)
            .ok_or("piece index out of range")?;
        if !selected {
            return Err("piece is not selected for download".into());
        }
        if file.finished_pieces[index] || file.verified_pieces[index] {
            return Err("piece is already completed".into());
        }
        Ok(Self {
            hash: PieceHash::V2(file.metainfo.piece_verification(index)?),
            targets: WriteTargets::v2(&file.metainfo, &file.download_directory, index, length),
            layout: PayloadLayoutPlan::v2(file),
            initial_completion: file
                .verified_pieces
                .iter()
                .enumerate()
                .all(|(i, done)| i == index || *done),
            downloaded: file.downloaded,
            left: file.left,
            downloaded_delta: payload_length,
            payload_length,
        })
    }
    pub(crate) fn layout(&self) -> &PayloadLayoutPlan {
        &self.layout
    }
    pub(crate) async fn write(&self, piece: &[u8]) -> Result<PayloadWriteReceipt, Box<dyn Error>> {
        let valid = match self.hash {
            PieceHash::V1(hash) => verify_piece_hash(piece, &hash),
            PieceHash::V2(verification) => verification.verify(piece)?,
        };
        if !valid {
            return Err("piece hash does not match metainfo".into());
        }
        self.targets
            .as_ref()
            .map_err(|error| error.clone())?
            .write(piece)
            .await?;
        if self.initial_completion {
            self.layout.finish_at_initial_completion().await?;
        }
        // v2 historically checks counters only after payload/layout I/O. v1 has
        // already admitted both counters before hash verification and writing.
        if matches!(self.hash, PieceHash::V2(_)) {
            self.downloaded
                .checked_add(self.downloaded_delta)
                .ok_or("downloaded byte count overflow")?;
            self.left
                .checked_sub(self.payload_length)
                .ok_or("piece length exceeds bytes left")?;
        }
        Ok(PayloadWriteReceipt {
            downloaded_delta: self.downloaded_delta,
            completed_bytes: self.payload_length,
        })
    }
}

pub(super) async fn materialize_v2_paths(
    download_directory: &Path,
    paths: &[&[String]],
) -> Result<(), Box<dyn Error>> {
    for &path in paths {
        let mut existing_prefix = download_directory.to_path_buf();
        for component in path.iter().take(path.len().saturating_sub(1)) {
            existing_prefix.push(component);
            match tokio::fs::symlink_metadata(&existing_prefix).await {
                Ok(metadata) if metadata.file_type().is_symlink() => {
                    return Err(format!(
                        "refusing to traverse managed v2 payload symlink {}",
                        existing_prefix.display()
                    )
                    .into());
                }
                Ok(metadata) if !metadata.is_dir() => {
                    return Err(format!(
                        "managed v2 payload parent is not a directory {}",
                        existing_prefix.display()
                    )
                    .into());
                }
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => break,
                Err(error) => return Err(error.into()),
            }
        }
        let path = v2_file_path(download_directory, path)?;
        FileManager::materialize_empty_file(&path).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
