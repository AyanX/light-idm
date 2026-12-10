use std::time::Duration;

use iroh::endpoint::{RecvStream, SendStream};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::{
    Error, MAX_FILE_BYTES, Refusal, Result,
    invite::{Secret, ShareId},
};

pub(crate) const ALPN: &[u8] = b"filetransfer/1";
pub(crate) const CONTROL_TIMEOUT: Duration = Duration::from_secs(10);
pub(crate) const DATA_IDLE: Duration = Duration::from_secs(90);
pub(crate) const ACK_CHUNKS: usize = 4;
pub(crate) const DATA_VERSION: u8 = 1;
const MAX_FRAME: usize = 1024;

pub(crate) type DigestBytes = [u8; 32];

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileOffer {
    pub name: String,
    pub size: u64,
    pub sha256: DigestBytes,
}

impl FileOffer {
    pub(crate) fn validate(&self) -> Result<()> {
        validate_file_name(&self.name)?;
        if self.size > MAX_FILE_BYTES {
            return Err(Error::FileTooLarge);
        }
        Ok(())
    }
}

pub(crate) fn validate_file_name(name: &str) -> Result<()> {
    if name.trim().is_empty()
        || name.len() > 255
        || matches!(name, "." | "..")
        || name
            .chars()
            .any(|ch| ch.is_control() || matches!(ch, '/' | '\\'))
    {
        return Err(Error::InvalidFileName);
    }
    Ok(())
}

pub(crate) fn validate_display_name(name: &str) -> Result<()> {
    if name.trim().is_empty() || name.len() > 64 || name.chars().any(char::is_control) {
        return Err(Error::InvalidDisplayName);
    }
    Ok(())
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Request {
    pub share: ShareId,
    pub command: Command,
}

#[derive(Serialize, Deserialize)]
pub(crate) enum Command {
    Join { secret: Secret, name: String },
    Status,
    Start { offset: u64, restart: bool },
    Cancel,
    Saved(Secret),
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum Reply {
    Pending(u32),
    Approved(FileOffer),
    Transfer { offer: FileOffer, offset: u64 },
    Cancelled,
    Saved,
    Refused(Refusal),
}

pub(crate) async fn read_frame<T: DeserializeOwned>(
    input: &mut RecvStream,
    wait: Duration,
) -> Result<T> {
    tokio::time::timeout(wait, async {
        let mut prefix = [0; 2];
        read_payload(input, &mut prefix).await?;
        let len = u16::from_be_bytes(prefix) as usize;
        if len == 0 || len > MAX_FRAME {
            return Err(Error::Protocol);
        }
        let mut buffer = [0; MAX_FRAME];
        read_payload(input, &mut buffer[..len]).await?;
        let (record, tail) =
            postcard::take_from_bytes(&buffer[..len]).map_err(|_| Error::Protocol)?;
        if !tail.is_empty() {
            return Err(Error::Protocol);
        }
        Ok(record)
    })
    .await
    .map_err(|_| Error::Network)?
}

pub(crate) async fn write_frame<T: Serialize>(output: &mut SendStream, record: &T) -> Result<()> {
    let mut buffer = [0; MAX_FRAME + 2];
    let len = postcard::to_slice(record, &mut buffer[2..])
        .map_err(|_| Error::Protocol)?
        .len();
    if len == 0 {
        return Err(Error::Protocol);
    }
    buffer[..2].copy_from_slice(&(len as u16).to_be_bytes());
    write_payload(output, &buffer[..2 + len], CONTROL_TIMEOUT).await
}

pub(crate) async fn read_payload(input: &mut RecvStream, mut bytes: &mut [u8]) -> Result<()> {
    while !bytes.is_empty() {
        let n = tokio::time::timeout(DATA_IDLE, input.read(bytes))
            .await
            .map_err(|_| Error::Network)?
            .map_err(|_| Error::Network)?
            .ok_or(Error::Protocol)?;
        bytes = &mut bytes[n..];
    }
    Ok(())
}

pub(crate) async fn write_payload(
    output: &mut SendStream,
    bytes: &[u8],
    wait: Duration,
) -> Result<()> {
    tokio::time::timeout(wait, output.write_all(bytes))
        .await
        .map_err(|_| Error::Network)?
        .map_err(|_| Error::Network)
}

pub(crate) fn finish(output: &mut SendStream) -> Result<()> {
    output.finish().map_err(|_| Error::Network)
}

pub(crate) async fn expect_eof(input: &mut RecvStream) -> Result<()> {
    match tokio::time::timeout(CONTROL_TIMEOUT, input.read(&mut [0; 1]))
        .await
        .map_err(|_| Error::Network)?
        .map_err(|_| Error::Network)?
    {
        None => Ok(()),
        Some(_) => Err(Error::Protocol),
    }
}
