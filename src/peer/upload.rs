use std::collections::HashSet;
use std::error::Error;

use super::message::PeerMessage;
use crate::file_manager::{FileItem, FileManager, V2FileItem};

// Both torrent layouts share upload admission, bounded full-duplex writes,
// Fast rejection and success-only accounting. Only the disk layout differs.
pub(super) enum UploadFile<'a> {
    V1(&'a FileItem),
    V2(&'a V2FileItem),
}

impl UploadFile<'_> {
    pub(super) fn uploaded(&self) -> u64 {
        match self {
            Self::V1(file) => file.uploaded,
            Self::V2(file) => file.uploaded,
        }
    }

    pub(super) async fn response(
        &self,
        request: &PeerMessage,
    ) -> Result<PeerMessage, Box<dyn Error>> {
        match self {
            Self::V1(file) => piece_response_for_request(file, request).await,
            Self::V2(file) => {
                let PeerMessage::Request {
                    piece_index,
                    begin,
                    length,
                } = request
                else {
                    return Err("expected request message".into());
                };
                let block =
                    FileManager::read_v2_upload_block(file, *piece_index, *begin, *length).await?;
                Ok(PeerMessage::Piece {
                    piece_index: *piece_index,
                    begin: *begin,
                    block,
                })
            }
        }
    }
}

pub async fn piece_response_for_request(
    file: &FileItem,
    request: &PeerMessage,
) -> Result<PeerMessage, Box<dyn Error>> {
    let PeerMessage::Request {
        piece_index,
        begin,
        length,
    } = request
    else {
        return Err("expected request message".into());
    };
    if *length == 0 {
        return Err("request length must be positive".into());
    }

    let verified = file
        .verified_pieces
        .get(usize::try_from(*piece_index)?)
        .ok_or("piece index out of range")?;
    if !verified {
        return Err("requested piece is not verified".into());
    }

    let piece = FileManager::read_piece_from_file(file, u64::from(*piece_index)).await?;
    let block_start = usize::try_from(*begin)?;
    let block_end = block_start
        .checked_add(usize::try_from(*length)?)
        .ok_or("request block range overflow")?;
    let block = piece
        .get(block_start..block_end)
        .ok_or("request block range exceeds piece")?
        .to_vec();

    Ok(PeerMessage::Piece {
        piece_index: *piece_index,
        begin: *begin,
        block,
    })
}

/// Admission is shared across v1 and v2; wire rejection and queue mutation stay
/// with the session, so a failed/short write cannot consume an upload request.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum UploadAdmission {
    Serve,
    Wait,
    Discard,
}

pub(super) fn upload_admission(
    request: &PeerMessage,
    choking: bool,
    fast: bool,
    allowed_fast: &HashSet<u32>,
    super_seed: bool,
    assigned_piece: Option<u32>,
) -> UploadAdmission {
    let allowed_while_choked = matches!(
        request,
        PeerMessage::Request { piece_index, .. }
            if fast && allowed_fast.contains(piece_index)
    );
    let allowed_by_super_seed = matches!(
        request,
        PeerMessage::Request { piece_index, .. }
            if !super_seed || assigned_piece == Some(*piece_index)
    );
    if !allowed_by_super_seed {
        UploadAdmission::Discard
    } else if choking && !allowed_while_choked {
        UploadAdmission::Wait
    } else {
        UploadAdmission::Serve
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allowed_fast_does_not_bypass_super_seed_assignment() {
        let request = PeerMessage::Request {
            piece_index: 7,
            begin: 0,
            length: 16,
        };
        let allowed = HashSet::from([7]);
        assert_eq!(
            upload_admission(&request, true, true, &allowed, true, Some(8)),
            UploadAdmission::Discard
        );
        assert_eq!(
            upload_admission(&request, true, true, &allowed, true, Some(7)),
            UploadAdmission::Serve
        );
        assert_eq!(
            upload_admission(&request, true, false, &allowed, true, Some(7)),
            UploadAdmission::Wait
        );
        assert_eq!(
            upload_admission(&request, false, false, &allowed, true, Some(7)),
            UploadAdmission::Serve
        );
        assert_eq!(
            upload_admission(&request, false, true, &allowed, true, None),
            UploadAdmission::Discard
        );
    }
}
