use std::io;

use serde::{Deserialize, Serialize};
use thiserror::Error;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error, Serialize, Deserialize)]
pub enum Refusal {
    #[error("the invite is invalid, expired, or replaced")]
    InviteUnavailable,
    #[error("all recipient slots are used")]
    Full,
    #[error("the waiting room is full")]
    QueueFull,
    #[error("the sender has not approved this device")]
    ApprovalRequired,
    #[error("the sender declined the request")]
    Declined,
    #[error("this download was cancelled")]
    Cancelled,
    #[error("a download is already active for this device")]
    Busy,
    #[error("a download was already saved for this device")]
    AlreadySaved,
    #[error("the resume window expired")]
    ResumeExpired,
    #[error("the requested offset is invalid")]
    InvalidOffset,
    #[error("the saved-file receipt is invalid")]
    InvalidReceipt,
    #[error("the display name is invalid")]
    InvalidName,
}

#[derive(Debug, Error)]
pub enum Error {
    #[error("an invite is invalid or uses an unsupported route")]
    InvalidInvite,
    #[error("the recipient limit must be between 1 and 5")]
    InvalidLimit,
    #[error("the display name must contain 1–64 UTF-8 bytes and no control characters")]
    InvalidDisplayName,
    #[error(
        "the file name must contain 1–255 UTF-8 bytes and no path separators or control characters"
    )]
    InvalidFileName,
    #[error("the source must be a seekable regular file")]
    InvalidSource,
    #[error("the file exceeds 2,000,000,000 bytes")]
    FileTooLarge,
    #[error("the original file changed")]
    SourceChanged,
    #[error("the original file could no longer be read")]
    SourceUnreadable,
    #[error("the file payload did not match its SHA-256 manifest")]
    Integrity,
    #[error("the peer sent invalid FileTransfer protocol data")]
    Protocol,
    #[error("the network operation did not complete")]
    Network,
    #[error("no reachable route is available")]
    NoRoute,
    #[error("the join code directory is unavailable")]
    DirectoryUnavailable,
    #[error("the share is closed")]
    Closed,
    #[error("the share still has unfinished recipients")]
    ShareNotFinished,
    #[error("the transfer was cancelled")]
    Cancelled,
    #[error("the partial expired. Accept again to start from zero")]
    ResumeExpired,
    #[error("there is no pending request with that code")]
    UnknownRequest,
    #[error("the operating system could not supply secure randomness")]
    Entropy,
    #[error("a background worker ended unexpectedly")]
    Worker,
    #[error(transparent)]
    Refused(#[from] Refusal),
    #[error("{action}: {source}")]
    Io {
        action: &'static str,
        #[source]
        source: io::Error,
    },
}

impl Error {
    pub(crate) fn io(action: &'static str) -> impl FnOnce(io::Error) -> Self {
        move |source| Self::Io { action, source }
    }
}
