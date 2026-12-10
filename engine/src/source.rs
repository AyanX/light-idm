use std::{fs::File, os::unix::fs::FileExt, time::SystemTime};

use sha2::{Digest, Sha256};

use crate::{
    CHUNK_BYTES, Error, MAX_FILE_BYTES, Result,
    wire::{DigestBytes, FileOffer, validate_file_name},
};

#[derive(PartialEq, Eq)]
struct Stamp {
    size: u64,
    modified: SystemTime,
}

impl Stamp {
    fn read(file: &File) -> Result<Self> {
        let info = file.metadata().map_err(|_| Error::SourceUnreadable)?;
        if !info.is_file() {
            return Err(Error::InvalidSource);
        }
        Ok(Self {
            size: info.len(),
            modified: info.modified().map_err(|_| Error::SourceUnreadable)?,
        })
    }
}

pub(crate) struct Source {
    file: File,
    stamp: Stamp,
    pub offer: FileOffer,
    pub hashes: Vec<DigestBytes>,
}

impl Source {
    pub fn index(file: File, name: String) -> Result<Self> {
        validate_file_name(&name)?;
        let stamp = Stamp::read(&file)?;
        if stamp.size > MAX_FILE_BYTES {
            return Err(Error::FileTooLarge);
        }
        let mut whole = Sha256::new();
        let count = chunk_count(stamp.size);
        let mut hashes = Vec::with_capacity(count);
        let mut buffer = vec![0; CHUNK_BYTES];
        for index in 0..count {
            let start = chunk_offset(index);
            let bytes = &mut buffer[..chunk_length(stamp.size, start)];
            file.read_exact_at(bytes, start)
                .map_err(|_| Error::SourceUnreadable)?;
            whole.update(&*bytes);
            hashes.push(Sha256::digest(bytes).into());
        }
        let offer = FileOffer {
            name,
            size: stamp.size,
            sha256: whole.finalize().into(),
        };
        let source = Self {
            file,
            stamp,
            offer,
            hashes,
        };
        source.check()?;
        Ok(source)
    }

    pub fn check(&self) -> Result<()> {
        if Stamp::read(&self.file)? != self.stamp {
            return Err(Error::SourceChanged);
        }
        Ok(())
    }

    pub fn read_chunk(&self, offset: u64, buffer: &mut [u8]) -> Result<usize> {
        self.check()?;
        let count = chunk_length(self.offer.size, offset);
        let bytes = &mut buffer[..count];
        self.file
            .read_exact_at(bytes, offset)
            .map_err(|_| Error::SourceUnreadable)?;
        if !has_digest(bytes, &self.hashes[(offset / CHUNK_BYTES as u64) as usize]) {
            return Err(Error::SourceChanged);
        }
        Ok(count)
    }
}

pub(crate) fn chunk_count(size: u64) -> usize {
    size.div_ceil(CHUNK_BYTES as u64) as usize
}

pub(crate) fn chunk_length(size: u64, start: u64) -> usize {
    (size - start).min(CHUNK_BYTES as u64) as usize
}

fn chunk_offset(index: usize) -> u64 {
    index as u64 * CHUNK_BYTES as u64
}

pub(crate) fn valid_offset(size: u64, offset: u64) -> bool {
    offset == size || (offset < size && offset.is_multiple_of(CHUNK_BYTES as u64))
}

pub(crate) fn has_digest(bytes: &[u8], expected: &DigestBytes) -> bool {
    let actual: DigestBytes = Sha256::digest(bytes).into();
    &actual == expected
}
