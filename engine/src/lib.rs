//! Transfer engines for peer sessions and direct HTTP downloads.

#![forbid(unsafe_code)]

#[cfg(any(feature = "peer-transfer", feature = "http-download"))]
mod cancellation;
#[cfg(feature = "http-download")]
pub mod http_download;
#[cfg(feature = "http3")]
mod web_quic;

#[cfg(feature = "peer-transfer")]
mod codes;
#[cfg(feature = "peer-transfer")]
mod destination;
#[cfg(feature = "peer-transfer")]
mod error;
#[cfg(feature = "peer-transfer")]
mod invite;
#[cfg(feature = "peer-transfer")]
mod receiver;
#[cfg(feature = "peer-transfer")]
mod room;
#[cfg(feature = "peer-transfer")]
mod sender;
#[cfg(feature = "peer-transfer")]
mod source;
#[cfg(feature = "peer-transfer")]
mod transport;
#[cfg(feature = "peer-transfer")]
mod wire;

#[cfg(feature = "peer-transfer")]
pub use codes::CodeDirectory;
#[cfg(feature = "peer-transfer")]
pub use destination::{PendingDownload, Publication};
#[cfg(feature = "peer-transfer")]
pub use error::{Error, Refusal, Result};
#[cfg(feature = "peer-transfer")]
pub use invite::Invite;
#[cfg(feature = "peer-transfer")]
pub use receiver::{DownloadControl, DownloadProgress, JoinStatus, Receiver, SavedFile};
#[cfg(feature = "peer-transfer")]
pub use room::{CloseReason, PendingRequest, RecipientProgress, RecipientStage, ShareSnapshot};
#[cfg(feature = "peer-transfer")]
pub use sender::Share;
#[cfg(feature = "peer-transfer")]
pub use transport::{Network, NetworkChange};
#[cfg(feature = "peer-transfer")]
pub use wire::FileOffer;

#[cfg(feature = "peer-transfer")]
use std::time::Duration;

/// Decimal 2 GB.
#[cfg(feature = "peer-transfer")]
pub const MAX_FILE_BYTES: u64 = 2_000_000_000;
pub const CHUNK_BYTES: usize = 1024 * 1024;
#[cfg(feature = "peer-transfer")]
pub const INVITE_LIFETIME: Duration = Duration::from_secs(15 * 60);
#[cfg(feature = "peer-transfer")]
pub const RESUME_WINDOW: Duration = Duration::from_secs(30 * 60);

#[cfg(feature = "peer-transfer")]
fn random_bytes<const N: usize>() -> Result<[u8; N]> {
    let mut bytes = [0; N];
    getrandom::fill(&mut bytes).map_err(|_| Error::Entropy)?;
    Ok(bytes)
}

#[cfg(feature = "peer-transfer")]
fn now() -> Duration {
    #[cfg(any(target_os = "android", target_os = "linux"))]
    {
        use rustix::time::{ClockId, clock_gettime};
        let boot = clock_gettime(ClockId::Boottime);
        Duration::new(boot.tv_sec as u64, boot.tv_nsec as u32)
    }
    #[cfg(not(any(target_os = "android", target_os = "linux")))]
    {
        use std::{sync::OnceLock, time::Instant};
        static START: OnceLock<Instant> = OnceLock::new();
        START.get_or_init(Instant::now).elapsed()
    }
}
