//! Source classification shared by task orchestration and pending task persistence.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TorrentTaskSourceType {
    Magnet,
    Http,
    TorrentFile,
    Unknown,
}
