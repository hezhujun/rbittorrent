//! One read-only blocking job per admitted recovery piece. Paths and chunk
//! geometry are owned by that job; file handles are opened anew for every chunk.
//! Only the awaiting scan owner may publish verification/checkpoint state.
use super::{
    FileItem, PieceFileChunk,
    recovery_pipeline::{Hooks, PieceBuffer, ReadError, ReadWork},
    recovery_timing::{Phase, RecoveryTiming},
    v2_file_path,
};
use crate::metainfo::{MetainfoFile, MetainfoV2};
use std::{
    io::{Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    time::Instant,
};

pub(super) const MAX_BLOCKING_PIECE_LENGTH: u64 = 16 * 1024;

/// Choose by the declared piece length, so even a short last piece keeps the
/// scan's read mode. Larger admitted pieces retain the original async reader.
pub(super) fn uses_blocking_read(piece_length: u64) -> bool {
    (1..=MAX_BLOCKING_PIECE_LENGTH).contains(&piece_length)
}

enum Chunk {
    Padding(usize),
    File {
        path: PathBuf,
        offset: u64,
        length: usize,
    },
    // Preserve the original loop's error order: earlier I/O is attempted before
    // an invalid later file index/path is reported.
    Error(ReadError),
}

enum ReadPlan {
    Single {
        path: PathBuf,
        offset: u64,
        length: usize,
    },
    Multi {
        length: usize,
        chunks: Vec<Chunk>,
    },
}

impl ReadPlan {
    fn v1(file: &FileItem, index: usize) -> Result<Self, ReadError> {
        if index >= file.metainfo.info.pieces.len() {
            return Err(ReadError::Other("piece index out of range".into()));
        }
        if file.dir_path.is_none() {
            return Err(ReadError::Other("dir path is none".into()));
        }
        match &file.metainfo.info.file_info {
            MetainfoFile::File(inner) => {
                let length = if index == file.metainfo.info.pieces.len() - 1 {
                    inner.length
                        - (file.metainfo.info.pieces.len() - 1) as u64
                            * file.metainfo.info.piece_length as u64
                } else {
                    file.metainfo.info.piece_length as u64
                };
                Ok(Self::Single {
                    path: file
                        .get_file_absolute_path(0)
                        .ok_or_else(|| ReadError::Other("file path is none".into()))?,
                    offset: index as u64 * file.metainfo.info.piece_length as u64,
                    length: length as usize,
                })
            }
            MetainfoFile::Directory(inner) => {
                file.init_piece_to_files_map();
                let map = file
                    .piece_to_files_map
                    .get()
                    .ok_or_else(|| ReadError::Other("piece to files map is none".into()))?;
                let source = map
                    .get(&(index as u64))
                    .ok_or_else(|| ReadError::Other("piece index out of range".into()))?;
                let length =
                    usize::try_from(source.iter().map(PieceFileChunk::length).sum::<u64>())
                        .map_err(|error| ReadError::Other(error.to_string()))?;
                let mut chunks = Vec::with_capacity(source.len());
                for chunk in source {
                    let Some(info) = inner.files.get(chunk.file_index) else {
                        chunks.push(Chunk::Error(ReadError::Other(
                            "file index out of range".into(),
                        )));
                        break;
                    };
                    if info.attributes.padding {
                        chunks.push(Chunk::Padding(chunk.length as usize));
                    } else if let Some(path) = file.get_file_absolute_path(chunk.file_index) {
                        chunks.push(Chunk::File {
                            path,
                            offset: chunk.file_offset,
                            length: chunk.length as usize,
                        });
                    } else {
                        chunks.push(Chunk::Error(ReadError::Other("file path is none".into())));
                        break;
                    }
                }
                Ok(Self::Multi { length, chunks })
            }
        }
    }

    fn v2(metainfo: &MetainfoV2, directory: &Path, index: usize) -> Result<Self, ReadError> {
        let location = metainfo
            .piece_location(index)
            .expect("piece indices below piece_count always have a location");
        Ok(Self::Single {
            path: v2_file_path(directory, &location.path).map_err(ReadError::from_box)?,
            offset: location.offset,
            length: usize::try_from(location.length)
                .map_err(|error| ReadError::Other(error.to_string()))?,
        })
    }

    fn read(self, timing: &mut RecoveryTiming, hooks: &Hooks) -> Result<PieceBuffer, ReadError> {
        timing.phase(Phase::Path);
        match self {
            Self::Single {
                path,
                offset,
                length,
            } => {
                timing.phase(Phase::Open);
                timing.open_attempts += 1;
                let mut file = std::fs::File::open(path).map_err(ReadError::Io)?;
                timing.opens += 1;
                timing.phase(Phase::Seek);
                file.seek(SeekFrom::Start(offset)).map_err(ReadError::Io)?;
                timing.phase(Phase::Allocate);
                let mut piece = PieceBuffer::allocate(length, hooks);
                timing.phase(Phase::Read);
                timing.read_attempts += 1;
                let result = file.read_exact(&mut piece);
                timing.read_errors += u64::from(result.is_err());
                result.map_err(ReadError::Io)?;
                timing.bytes_read += piece.len() as u64;
                timing.phase(Phase::State);
                Ok(piece)
            }
            Self::Multi { length, chunks } => {
                timing.phase(Phase::Allocate);
                let mut piece = PieceBuffer::allocate(length, hooks);
                let mut piece_offset = 0;
                for chunk in chunks {
                    timing.phase(Phase::Path);
                    match chunk {
                        Chunk::Padding(length) => piece_offset += length,
                        Chunk::Error(error) => return Err(error),
                        Chunk::File {
                            path,
                            offset,
                            length,
                        } => {
                            timing.phase(Phase::Open);
                            timing.open_attempts += 1;
                            let mut file = std::fs::File::open(path).map_err(ReadError::Io)?;
                            timing.opens += 1;
                            timing.phase(Phase::Seek);
                            file.seek(SeekFrom::Start(offset)).map_err(ReadError::Io)?;
                            timing.phase(Phase::Read);
                            timing.read_attempts += 1;
                            let result =
                                file.read_exact(&mut piece[piece_offset..piece_offset + length]);
                            timing.read_errors += u64::from(result.is_err());
                            result.map_err(ReadError::Io)?;
                            timing.bytes_read += length as u64;
                            timing.phase(Phase::State);
                            piece_offset += length;
                        }
                    }
                }
                timing.phase(Phase::Allocate);
                piece.truncate(piece_offset);
                timing.phase(Phase::State);
                Ok(piece)
            }
        }
    }
}

pub(super) async fn v1(file: &FileItem, index: usize, enabled: bool, hooks: &Hooks) -> ReadWork {
    read(
        Path::new(file.dir_path.as_deref().unwrap_or("")),
        index,
        enabled,
        hooks,
        || ReadPlan::v1(file, index),
    )
    .await
}

pub(super) async fn v2(
    metainfo: &MetainfoV2,
    directory: &Path,
    index: usize,
    enabled: bool,
    hooks: &Hooks,
) -> ReadWork {
    read(directory, index, enabled, hooks, || {
        ReadPlan::v2(metainfo, directory, index)
    })
    .await
}

async fn read(
    directory: &Path,
    index: usize,
    enabled: bool,
    hooks: &Hooks,
    plan: impl FnOnce() -> Result<ReadPlan, ReadError>,
) -> ReadWork {
    hooks.read_started(index).await;
    #[cfg(test)]
    let test_hooks = tests::hooks_for(directory, index);
    #[cfg(not(test))]
    let _ = directory;
    let prepare_started = enabled.then(Instant::now);
    let plan = plan();
    let worker_hooks = hooks.clone();
    let submitted = enabled.then(Instant::now);
    let handle = tokio::task::spawn_blocking(move || {
        let started = enabled.then(Instant::now);
        let mut timing = RecoveryTiming::read_work(enabled);
        timing.pieces_considered = 1;
        #[cfg(test)]
        if let Some(hooks) = &test_hooks {
            hooks.started();
        }
        let result = plan.and_then(|plan| plan.read(&mut timing, &worker_hooks));
        timing.pieces_read = u64::from(result.is_ok());
        timing.seal();
        let finished = enabled.then(Instant::now);
        #[cfg(test)]
        if let Some(hooks) = &test_hooks {
            hooks.finished();
        }
        (ReadWork { result, timing }, started.zip(finished))
    });
    // This future is drained by the scan's join, including on cooperative Stop.
    // An externally dropped future can leave only an owned, read-only worker.
    let joined = handle.await;
    // Freeze observation before read_finished hooks or the scan's other hash
    // branch can delay completion. Worker epilogue/dispatch/poll are included.
    let observed = enabled.then(Instant::now);
    let work = match joined {
        Ok((mut work, timestamps)) => {
            if let Some((started, finished)) = timestamps {
                work.timing.record_read(
                    prepare_started.expect("a timed read records preparation"),
                    submitted.expect("a timed read records submission"),
                    started,
                    finished,
                    observed.expect("a timed read records observation"),
                );
            }
            work
        }
        Err(error) => {
            // No complete worker clock/counters survived the failed join. Count
            // its issued piece, retain the fatal error, and do not fabricate a job.
            let mut timing = RecoveryTiming::default();
            timing.pieces_considered = 1;
            ReadWork {
                result: Err(ReadError::Io(std::io::Error::other(error))),
                timing,
            }
        }
    };
    hooks.read_finished(index).await;
    work
}

#[cfg(test)]
mod tests;
