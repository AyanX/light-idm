use std::{fs::File, io, os::unix::fs::FileExt, path::PathBuf};

use sha2::{Digest, Sha256};
use tempfile::TempPath;
use tokio::sync::oneshot;

use crate::{CHUNK_BYTES, Error, FileOffer, Result, source::chunk_length, wire::DigestBytes};

/// Controls the visibility of a pending download. The engine closes the writer
/// before calling either method. A failed publication must leave the item pending.
pub trait Publication: Send + 'static {
    fn publish(&mut self) -> io::Result<()>;
    fn discard(&mut self);
}

/// One private, writable and readable pending file owned by the receiver.
pub struct PendingDownload {
    pending: Option<PendingFile>,
}

struct PendingFile {
    file: Option<File>,
    publication: Option<Box<dyn Publication>>,
}

impl PendingDownload {
    /// The writer must be a seekable handle to a new or empty pending item.
    pub fn new(file: File, publication: impl Publication) -> Result<Self> {
        let pending = PendingFile {
            file: Some(file),
            publication: Some(Box::new(publication)),
        };
        let metadata = pending
            .file()
            .metadata()
            .map_err(Error::io("inspect pending download"))?;
        if !metadata.is_file() || metadata.len() != 0 {
            return Err(Error::io("prepare pending download")(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected an empty regular file",
            )));
        }
        Ok(Self {
            pending: Some(pending),
        })
    }

    /// Stage alongside the final path and atomically publish without overwriting
    /// any existing file. A temporary file is private to this process's user.
    pub fn at_path(destination: impl Into<PathBuf>) -> Result<Self> {
        let destination = destination.into();
        match destination.symlink_metadata() {
            Ok(_) => {
                return Err(Error::io("prepare pending download")(
                    io::ErrorKind::AlreadyExists.into(),
                ));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(Error::io("inspect destination")(error)),
        }
        let parent = destination
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| std::path::Path::new("."));
        let temporary = tempfile::Builder::new()
            .prefix(".filetransfer-")
            .suffix(".part")
            .tempfile_in(parent)
            .map_err(Error::io("create pending download"))?;
        let (file, path) = temporary.into_parts();
        Self::new(
            file,
            LocalPublication {
                path: Some(path),
                destination,
            },
        )
    }

    async fn with_file<T: Send + 'static>(
        &mut self,
        operation: impl FnOnce(&File) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        // A dropped future leaves cleanup with the worker until its I/O returns.
        let pending = self.pending.take().expect("pending file is open");
        let (pending, result) = tokio::task::spawn_blocking(move || {
            let result = operation(pending.file());
            (pending, result)
        })
        .await
        .map_err(|_| Error::Worker)?;
        self.pending = Some(pending);
        result
    }

    pub(crate) async fn write(
        &mut self,
        offset: u64,
        buffer: Vec<u8>,
        len: usize,
    ) -> Result<Vec<u8>> {
        self.with_file(move |file| {
            file.write_all_at(&buffer[..len], offset)
                .map_err(Error::io("write pending download"))?;
            Ok(buffer)
        })
        .await
    }

    pub(crate) async fn verify(
        &mut self,
        offer: &FileOffer,
        check_running: impl Fn() -> Result<()> + Send + 'static,
    ) -> Result<()> {
        let size = offer.size;
        let expected = offer.sha256;
        let (worker, waiting) = oneshot::channel::<()>();
        let result = self
            .with_file(move |file| {
                let check_running = || {
                    if worker.is_closed() {
                        return Err(Error::Cancelled);
                    }
                    check_running()
                };
                check_running()?;
                if file
                    .metadata()
                    .map_err(Error::io("inspect pending download"))?
                    .len()
                    != size
                {
                    return Err(Error::Integrity);
                }
                let mut sha = Sha256::new();
                let mut buffer = vec![0; CHUNK_BYTES];
                let mut offset = 0;
                while offset < size {
                    check_running()?;
                    let bytes = &mut buffer[..chunk_length(size, offset)];
                    file.read_exact_at(bytes, offset)
                        .map_err(Error::io("verify pending download"))?;
                    sha.update(&*bytes);
                    offset += bytes.len() as u64;
                }
                let actual: DigestBytes = sha.finalize().into();
                if actual != expected {
                    return Err(Error::Integrity);
                }
                check_running()?;
                file.sync_all().map_err(Error::io("flush pending download"))
            })
            .await;
        drop(waiting);
        result
    }

    pub(crate) fn publish(mut self) -> Result<()> {
        let mut pending = self.pending.take().expect("pending file is open");
        drop(pending.file.take());
        if let Some(publication) = &mut pending.publication {
            publication
                .publish()
                .map_err(Error::io("publish verified download"))?;
        }
        pending.publication = None;
        Ok(())
    }
}

impl PendingFile {
    fn file(&self) -> &File {
        self.file.as_ref().expect("pending file is open")
    }
}

impl Drop for PendingFile {
    fn drop(&mut self) {
        drop(self.file.take());
        if let Some(publication) = &mut self.publication {
            publication.discard();
        }
    }
}

struct LocalPublication {
    path: Option<TempPath>,
    destination: PathBuf,
}

impl Publication for LocalPublication {
    fn publish(&mut self) -> io::Result<()> {
        let path = self.path.take().expect("temporary path is available");
        path.persist_noclobber(&self.destination)
            .map_err(|error| error.error)
    }

    fn discard(&mut self) {
        self.path = None;
    }
}
