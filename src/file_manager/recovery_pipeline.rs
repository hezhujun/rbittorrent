//! One scan owner, one owned blocking hash and at most one following read job.
//! Cooperative cancellation drains both issued jobs before returning. Dropping an
//! arbitrary caller future cannot synchronously join Tokio blocking work; its jobs
//! own only read paths/bytes/metadata and cannot publish state or write payload/checkpoints.
use super::recovery_timing::RecoveryTiming;
use crate::{metainfo::MetainfoV2, peer::block::verify_piece_hash};
use std::{
    error::Error,
    future::Future,
    ops::{Deref, DerefMut},
    path::Path,
    sync::Arc,
    time::Instant,
};

pub(super) const MAX_PIECE_LENGTH: u64 = 2 * 1024 * 1024;

/// Admission only: unusual public `FileItem` values retain the serial reader's
/// behavior. Its actual allocation follows the final file length or cached
/// chunks, so checking the declared piece length alone is not a memory bound.
pub(super) fn admits_v1(file: &super::FileItem) -> bool {
    let Ok(piece_length) = u64::try_from(file.metainfo.info.piece_length) else {
        return false;
    };
    if !(1..=MAX_PIECE_LENGTH).contains(&piece_length) {
        return false;
    }
    let Some(last_offset) = u64::try_from(file.metainfo.info.pieces.len())
        .ok()
        .and_then(|count| count.checked_sub(1))
        .and_then(|index| index.checked_mul(piece_length))
    else {
        return false;
    };
    let total_length = match &file.metainfo.info.file_info {
        crate::metainfo::MetainfoFile::File(inner) => Some(inner.length),
        crate::metainfo::MetainfoFile::Directory(inner) => inner
            .files
            .iter()
            .try_fold(0_u64, |total, file| total.checked_add(file.length)),
    };
    if !total_length
        .and_then(|length| length.checked_sub(last_offset))
        .is_some_and(|last_length| (1..=piece_length).contains(&last_length))
    {
        return false;
    }
    // A missing map is built lazily by the existing reader, which splits each
    // chunk at a piece boundary. A supplied cache must obey the same byte cap.
    !matches!(
        file.metainfo.info.file_info,
        crate::metainfo::MetainfoFile::Directory(_)
    ) || file.piece_to_files_map.get().is_none_or(|map| {
        map.values().all(|chunks| {
            chunks
                .iter()
                .try_fold(0_u64, |total, chunk| total.checked_add(chunk.length))
                .is_some_and(|length| length <= piece_length)
        })
    })
}
#[derive(Clone, Default)]
pub(super) struct Hooks {
    #[cfg(test)]
    inner: Option<Arc<super::recovery_pipeline_tests::Hooks>>,
}
impl Hooks {
    pub fn for_path(path: &Path) -> Self {
        #[cfg(not(test))]
        let _ = path;
        Self {
            #[cfg(test)]
            inner: super::recovery_pipeline_tests::hooks_for(path),
        }
    }
    pub async fn read_started(&self, index: usize) {
        #[cfg(test)]
        if let Some(hook) = &self.inner {
            hook.read_started(index).await;
        }
        #[cfg(not(test))]
        let _ = index;
    }
    pub async fn read_finished(&self, index: usize) {
        #[cfg(test)]
        if let Some(hook) = &self.inner {
            hook.read_finished(index).await;
        }
        #[cfg(not(test))]
        let _ = index;
    }
    pub fn hash_started(&self, index: usize) {
        #[cfg(test)]
        if let Some(hook) = &self.inner {
            hook.hash_started(index);
        }
        #[cfg(not(test))]
        let _ = index;
    }
    pub fn hash_finished(&self, index: usize) {
        #[cfg(test)]
        if let Some(hook) = &self.inner {
            hook.hash_finished(index);
        }
        #[cfg(not(test))]
        let _ = index;
    }
}
pub(super) struct PieceBuffer {
    bytes: Vec<u8>,
    // Fields drop in order: bytes are freed before the live-buffer lease.
    #[cfg(test)]
    _lease: Option<super::recovery_pipeline_tests::BufferLease>,
}
impl PieceBuffer {
    pub fn allocate(size: usize, hooks: &Hooks) -> Self {
        Self::from_vec(vec![0; size], hooks)
    }
    pub fn from_vec(bytes: Vec<u8>, hooks: &Hooks) -> Self {
        #[cfg(not(test))]
        let _ = hooks;
        Self {
            #[cfg(test)]
            _lease: hooks
                .inner
                .as_ref()
                .map(|hook| hook.buffer_created(bytes.len())),
            bytes,
        }
    }
    pub fn into_vec(self) -> Vec<u8> {
        self.bytes
    }
}
impl Deref for PieceBuffer {
    type Target = Vec<u8>;
    fn deref(&self) -> &Vec<u8> {
        &self.bytes
    }
}
impl DerefMut for PieceBuffer {
    fn deref_mut(&mut self) -> &mut Vec<u8> {
        &mut self.bytes
    }
}

pub(super) enum ReadError {
    Io(std::io::Error),
    Other(String),
}
impl ReadError {
    pub fn from_box(error: Box<dyn Error>) -> Self {
        match error.downcast::<std::io::Error>() {
            Ok(error) => Self::Io(*error),
            Err(error) => Self::Other(error.to_string()),
        }
    }
    pub fn incomplete(&self) -> bool {
        matches!(self,Self::Io(error) if matches!(error.kind(),std::io::ErrorKind::NotFound|std::io::ErrorKind::UnexpectedEof))
    }
    pub fn into_box(self) -> Box<dyn Error> {
        match self {
            Self::Io(error) => Box::new(error),
            Self::Other(error) => error.into(),
        }
    }
}
pub(super) struct ReadWork {
    pub result: Result<PieceBuffer, ReadError>,
    pub timing: RecoveryTiming,
}
pub(super) enum HashJob {
    V1([u8; 20]),
    V2(Arc<MetainfoV2>, usize),
}
impl HashJob {
    fn verify(self, bytes: &[u8]) -> Result<bool, String> {
        match self {
            Self::V1(expected) => Ok(verify_piece_hash(bytes, &expected)),
            Self::V2(metadata, index) => metadata
                .verify_piece(index, bytes)
                .map_err(|error| error.to_string()),
        }
    }
}

type HashWork = (Result<bool, String>, Option<[Instant; 3]>);
type ObservedHashWork = (Result<bool, String>, Option<[Instant; 4]>);

async fn observe_hash(
    handle: tokio::task::JoinHandle<HashWork>,
    enabled: bool,
) -> Result<ObservedHashWork, tokio::task::JoinError> {
    let result = handle.await;
    // Capture inside this branch, before join! also waits for the next read.
    // The interval since verify returned includes worker epilogue/payload drop
    // and result dispatch/polling; it is not a pure scheduler measurement.
    let observed = enabled.then(Instant::now);
    result.map(|(result, timestamps)| {
        (
            result,
            timestamps.map(|[submitted, started, finished]| {
                [
                    submitted,
                    started,
                    finished,
                    observed.expect("a timed hash has observation enabled"),
                ]
            }),
        )
    })
}

pub(super) async fn scan<I, R, F, H>(
    mut indices: I,
    mut read: R,
    mut hash_job: H,
    directory: &Path,
    shutdown: Option<&tokio::sync::watch::Receiver<bool>>,
    timing: &mut RecoveryTiming,
    hooks: &Hooks,
) -> Result<Vec<bool>, Box<dyn Error>>
where
    I: Iterator<Item = usize>,
    R: FnMut(usize) -> F,
    F: Future<Output = ReadWork>,
    H: FnMut(usize) -> HashJob,
{
    let enabled = timing.enabled();
    let mut verified = Vec::new();
    super::check_preparation_shutdown(shutdown)?;
    let Some(mut index) = indices.next() else {
        return Ok(verified);
    };
    let mut current = read(index).await;
    loop {
        timing.merge_read_work(&mut current.timing);
        let handle = match current.result {
            Ok(piece) => {
                let job = hash_job(index);
                let hooks = hooks.clone();
                let submitted = enabled.then(Instant::now);
                Some(tokio::task::spawn_blocking(move || {
                    let started = enabled.then(Instant::now);
                    hooks.hash_started(index);
                    let result = job.verify(&piece);
                    let finished = enabled.then(Instant::now);
                    hooks.hash_finished(index);
                    let timestamps = submitted.map(|submitted| {
                        [
                            submitted,
                            started.expect("a timed hash records its worker start"),
                            finished.expect("a timed hash records its worker finish"),
                        ]
                    });
                    (result, timestamps)
                }))
            }
            Err(error) if error.incomplete() => None,
            Err(error) => return Err(error.into_box()),
        };
        let next_index = indices.next();
        let (hashed, next) = tokio::join!(
            async {
                match handle {
                    Some(handle) => observe_hash(handle, enabled).await,
                    None => Ok((Ok(false), None)),
                }
            },
            async {
                match next_index {
                    Some(index) if !shutdown.is_some_and(|stop| *stop.borrow()) => {
                        Some(read(index).await)
                    }
                    _ => None,
                }
            },
        );
        // Account the issued prefetch even when the current hash or cancellation
        // ends the scan. It is never classified early or published independently.
        let mut next = next;
        if let Some(work) = &mut next {
            timing.merge_read_work(&mut work.timing);
        }
        let (result, timestamps) = hashed.map_err(std::io::Error::other)?;
        if let Some([submitted, started, finished, observed]) = timestamps {
            timing.record_hash(submitted, started, finished, observed);
        }
        let valid = result.map_err(std::io::Error::other)?;
        timing.pieces_verified += u64::from(valid);
        timing.pieces_invalid += u64::from(!valid);
        #[cfg(test)]
        super::revalidation_tests::after_piece_read(directory, index).await;
        #[cfg(not(test))]
        let _ = directory;
        super::check_preparation_shutdown(shutdown)?;
        verified.push(valid);
        let Some(next) = next else {
            break;
        };
        index = next_index.expect("a prefetched read has an index");
        current = next;
    }
    Ok(verified)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        file_manager::{PieceFileChunk, tests::single_file_item},
        metainfo::{MetainfoDirectoryFileInfo, MetainfoDirectoryInfo, MetainfoFile},
    };
    use std::collections::HashMap;

    #[test]
    fn recovery_pipeline_admission_bounds_actual_single_file_tail() {
        let mut file = single_file_item(
            Path::new("."),
            "payload",
            MAX_PIECE_LENGTH as i64,
            vec![[0; 20]; 2],
            MAX_PIECE_LENGTH * 2,
        );
        assert!(admits_v1(&file));
        let MetainfoFile::File(inner) = &mut file.metainfo.info.file_info else {
            unreachable!();
        };
        inner.length = MAX_PIECE_LENGTH * 2 + 1;
        assert!(!admits_v1(&file));
        let MetainfoFile::File(inner) = &mut file.metainfo.info.file_info else {
            unreachable!();
        };
        inner.length = MAX_PIECE_LENGTH;
        assert!(!admits_v1(&file));
        file.metainfo.info.piece_length = 0;
        assert!(!admits_v1(&file));
        file.metainfo.info.piece_length = -1;
        assert!(!admits_v1(&file));
    }

    #[test]
    fn recovery_pipeline_admission_checks_cached_chunk_sums_without_rebuilding() {
        let mut file = single_file_item(Path::new("."), "payload", 16, vec![[0; 20]], 16);
        file.metainfo.info.file_info = MetainfoFile::Directory(MetainfoDirectoryInfo {
            files: vec![MetainfoDirectoryFileInfo {
                length: 16,
                path: vec!["payload".to_owned()],
                attributes: Default::default(),
                sha1: None,
                symlink_path: None,
            }],
        });
        assert!(admits_v1(&file));
        assert!(file.piece_to_files_map.get().is_none());
        for (lengths, expected) in [
            (vec![8, 8], true),
            (vec![8, 9], false),
            (vec![u64::MAX, 1], false),
        ] {
            file.piece_to_files_map.take();
            file.piece_to_files_map
                .set(HashMap::from([(
                    0,
                    lengths
                        .into_iter()
                        .map(|length| PieceFileChunk {
                            file_index: 0,
                            file_offset: 0,
                            length,
                        })
                        .collect(),
                )]))
                .unwrap();
            assert_eq!(admits_v1(&file), expected);
        }
        file.piece_to_files_map.take();
        let MetainfoFile::Directory(inner) = &mut file.metainfo.info.file_info else {
            unreachable!();
        };
        let mut another = inner.files[0].clone();
        another.length = u64::MAX;
        inner.files.push(another);
        assert!(!admits_v1(&file));
    }
}

#[cfg(test)]
#[path = "recovery_pipeline/timing_tests.rs"]
mod timing_tests;
