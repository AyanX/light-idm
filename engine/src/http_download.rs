use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    os::unix::fs::{FileExt, MetadataExt},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};

use reqwest::{
    Response, StatusCode, Url,
    header::{self, HeaderMap, HeaderName, HeaderValue},
    redirect::Policy,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::{
    task::JoinSet,
    time::{self, Instant, MissedTickBehavior},
};

use crate::cancellation::Cancellation;

pub use reqwest::{Certificate, Client};

const BATCH: usize = 256 * 1024;
const MIN_RANGE: u64 = 4 * 1024 * 1024;
const MAX_PARTS: usize = 32;
const SAVED_VERSION: u8 = 1;
const UNKNOWN: u64 = u64::MAX;

#[derive(Debug, Error)]
pub enum Error {
    #[error("download stopped")]
    Stopped,
    #[error("invalid download request")]
    Request,
    #[error("destination does not support random access")]
    Destination,
    #[error("HTTP download failed")]
    Http(#[source] reqwest::Error),
    #[error("HTTP {0}")]
    Status(StatusCode),
    #[error("server returned an inconsistent byte range")]
    Range,
    #[error("server closed the response before sending all bytes")]
    Truncated,
    #[error("download storage error: {0}")]
    Io(#[from] io::Error),
    #[error("could not save download state: {0}")]
    State(#[from] postcard::Error),
    #[error("download worker stopped unexpectedly")]
    Worker,
}

impl From<reqwest::Error> for Error {
    fn from(error: reqwest::Error) -> Self {
        Self::Http(error.without_url())
    }
}

pub fn client(certificates: Vec<Certificate>) -> Result<Client, Error> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    Ok(Client::builder()
        .tls_certs_only(certificates)
        .http1_only()
        .redirect(Policy::limited(10))
        .referer(false)
        .no_proxy()
        .connect_timeout(Duration::from_secs(15))
        .read_timeout(Duration::from_secs(30))
        .build()?)
}

pub struct Request {
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub parts: usize,
    pub checkpoint: PathBuf,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Progress {
    pub downloaded: u64,
    pub total: Option<u64>,
    pub mode: TransferMode,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransferMode {
    Probing,
    Sequential,
    Quic,
    Ranges(u8),
}

pub enum Command {
    Continue { bytes_per_second: u64 },
    Pause,
    Cancel,
}

#[derive(Default)]
struct JobControl {
    stop: Cancellation,
    stop_kind: AtomicU8,
    rate: AtomicU64,
    pace: tokio::sync::Mutex<Option<(u64, Instant)>>,
}

impl JobControl {
    fn apply(&self, command: Command) {
        match command {
            Command::Continue { bytes_per_second } => self.rate.store(bytes_per_second, Relaxed),
            Command::Pause => {
                self.stop_kind.fetch_max(1, Relaxed);
                self.stop.cancel();
            }
            Command::Cancel => {
                self.stop_kind.store(2, Relaxed);
                self.stop.cancel();
            }
        }
    }

    async fn pace(&self, mut length: usize) -> Result<(), Error> {
        while length > 0 {
            if self.rate.load(Relaxed) == 0 {
                return Ok(());
            }
            let mut next = self.pace.lock().await;
            let rate = self.rate.load(Relaxed);
            if rate == 0 {
                *next = None;
                return Ok(());
            }
            let allowance = length.min((rate / 10).clamp(1, BATCH as u64) as usize);
            let now = Instant::now();
            let start = match *next {
                Some((previous, ready)) if previous == rate => ready.max(now),
                _ => now,
            };
            let ready = start + Duration::from_secs_f64(allowance as f64 / rate as f64);
            *next = Some((rate, ready));
            tokio::select! {
                biased;
                _ = self.stop.wait() => return Err(Error::Stopped),
                _ = time::sleep_until(ready) => {}
            }
            length -= allowance;
        }
        Ok(())
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Part {
    start: u64,
    end: u64,
    next: u64,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
enum Validator {
    Etag(String),
    // Keep the serialized form of older checkpoints. Unchecked dates cannot resume.
    LastModified(String),
}

impl Validator {
    fn strong_etag(headers: &HeaderMap) -> Option<Self> {
        let etag = headers.get(header::ETAG)?.to_str().ok()?;
        let opaque = etag.strip_prefix('"')?.strip_suffix('"')?;
        opaque
            .bytes()
            .all(|byte| byte == b'!' || (b'#'..=b'~').contains(&byte))
            .then(|| Self::Etag(etag.to_owned()))
    }

    fn matches_conditional_response(&self, headers: &HeaderMap) -> bool {
        let name = match self {
            Self::Etag(_) => header::ETAG,
            Self::LastModified(_) => header::LAST_MODIFIED,
        };
        // A 206 answering If-Range may omit the validator (RFC 9110 §15.3.7).
        headers
            .get(name)
            .is_none_or(|actual| actual.as_bytes() == self.value().as_bytes())
    }

    fn value(&self) -> &str {
        match self {
            Self::Etag(value) | Self::LastModified(value) => value,
        }
    }
}

struct RangeValidators {
    strong: Option<Validator>,
    observed: Mutex<HeaderMap>,
}

impl RangeValidators {
    fn from_probe(headers: &HeaderMap) -> Self {
        let strong = Validator::strong_etag(headers);
        let mut observed = HeaderMap::new();
        if strong.is_none() {
            for name in [header::ETAG, header::LAST_MODIFIED] {
                if let Some(value) = headers.get(&name) {
                    observed.insert(name, value.clone());
                }
            }
        }
        Self {
            strong,
            observed: Mutex::new(observed),
        }
    }

    fn matches_response(&self, headers: &HeaderMap) -> bool {
        if let Some(validator) = &self.strong {
            return validator.matches_conditional_response(headers);
        }
        let mut observed = self.observed.lock().expect("range validators");
        for name in [header::ETAG, header::LAST_MODIFIED] {
            let Some(received) = headers.get(&name) else {
                continue;
            };
            match observed.get(&name) {
                Some(previous) if previous != received => return false,
                Some(_) => {}
                None => {
                    observed.insert(name, received.clone());
                }
            }
        }
        true
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Checkpoint {
    version: u8,
    key: [u8; 32],
    device: u64,
    inode: u64,
    total: Option<u64>,
    validator: Option<Validator>,
    parallelism: u8,
    parts: Vec<Part>,
}

impl Checkpoint {
    fn resumes(&self, current: &Self, file_length: u64) -> bool {
        if self.version != SAVED_VERSION
            || self.key != current.key
            || self.device != current.device
            || self.inode != current.inode
            || self.validator.is_none()
            || self.validator != current.validator
            || self.total != current.total
            || self.parts.is_empty()
            || self.parts.len() > 4 * MAX_PARTS
        {
            return false;
        }

        let mut next_start = 0;
        for part in &self.parts {
            if part.start != next_start
                || part.end <= part.start
                || !(part.start..=part.end).contains(&part.next)
                || (part.next > part.start && part.next > file_length)
            {
                return false;
            }
            next_start = part.end;
        }
        Some(next_start) == self.total
    }

    fn bytes(&self) -> u64 {
        self.parts.iter().map(|part| part.next - part.start).sum()
    }
}

struct Job {
    client: Client,
    url: Url,
    headers: HeaderMap,
    file: File,
    control: JobControl,
    total: AtomicU64,
    downloaded: AtomicU64,
    // 0 while probing, 1 for an HTTP/1.1 response, 2 for HTTP/3, or 3 plus the range count.
    mode: AtomicU8,
    checkpoint: Mutex<Checkpoint>,
}

impl Job {
    fn progress(&self) -> Progress {
        let total = self.total.load(Relaxed);
        Progress {
            downloaded: self.downloaded.load(Relaxed),
            total: (total != UNKNOWN).then_some(total),
            mode: match self.mode.load(Relaxed) {
                0 => TransferMode::Probing,
                1 => TransferMode::Sequential,
                2 => TransferMode::Quic,
                ranges => TransferMode::Ranges(ranges - 3),
            },
        }
    }

    fn reset(&self, state: Checkpoint) {
        self.downloaded.store(state.bytes(), Relaxed);
        self.total.store(state.total.unwrap_or(UNKNOWN), Relaxed);
        *self.checkpoint.lock().expect("download state") = state;
    }

    async fn get(
        &self,
        range: Option<(u64, u64)>,
        validator: Option<&Validator>,
    ) -> Result<Response, Error> {
        let mut request = self
            .client
            .get(self.url.clone())
            .headers(self.headers.clone());
        if let Some((start, end)) = range {
            request = request.header(header::RANGE, format!("bytes={start}-{end}"));
            if let Some(validator) = validator {
                request = request.header(header::IF_RANGE, validator.value());
            }
        }
        tokio::select! {
            biased;
            _ = self.control.stop.wait() => Err(Error::Stopped),
            response = request.send() => Ok(response?),
        }
    }

    async fn copy(
        &self,
        mut response: Response,
        mut offset: u64,
        end: Option<u64>,
        part: Option<usize>,
    ) -> Result<u64, Error> {
        if response
            .headers()
            .get(header::CONTENT_ENCODING)
            .is_some_and(|encoding| encoding != "identity")
        {
            return Err(Error::Range);
        }
        let mut buffer = Vec::with_capacity(BATCH);
        loop {
            let input = tokio::select! {
                biased;
                _ = self.control.stop.wait() => return Err(Error::Stopped),
                input = response.chunk() => input?,
            };
            let Some(mut input) = input else { break };
            let received_end = offset
                .checked_add(buffer.len() as u64)
                .and_then(|offset| offset.checked_add(input.len() as u64))
                .ok_or(Error::Range)?;
            if end.is_some_and(|end| received_end > end) {
                return Err(Error::Range);
            }
            while !input.is_empty() {
                let count = (BATCH - buffer.len()).min(input.len());
                buffer.extend_from_slice(&input.split_to(count));
                if buffer.len() == BATCH {
                    offset = self.write(&buffer, offset, part).await?;
                    buffer.clear();
                }
            }
        }

        if !buffer.is_empty() {
            offset = self.write(&buffer, offset, part).await?;
        }
        if end.is_some_and(|end| end != offset) {
            return Err(Error::Truncated);
        }
        Ok(offset)
    }

    async fn write(&self, data: &[u8], mut offset: u64, part: Option<usize>) -> Result<u64, Error> {
        let rate = self.control.rate.load(Relaxed);
        let slice = if rate == 0 {
            BATCH
        } else {
            (rate / 4).clamp(1024, BATCH as u64) as usize
        };
        for bytes in data.chunks(slice) {
            self.control.pace(bytes.len()).await?;
            if self.control.stop_kind.load(Relaxed) != 0 {
                return Err(Error::Stopped);
            }
            self.file.write_all_at(bytes, offset)?;
            offset += bytes.len() as u64;
            if let Some(index) = part {
                self.checkpoint.lock().expect("download state").parts[index].next = offset;
            }
            self.downloaded.fetch_add(bytes.len() as u64, Relaxed);
        }
        Ok(offset)
    }

    async fn range(
        &self,
        index: usize,
        total: u64,
        validators: &RangeValidators,
    ) -> Result<(), Error> {
        let mut failures = 0;
        loop {
            let part = self.checkpoint.lock().expect("download state").parts[index].clone();
            if part.next == part.end {
                return Ok(());
            }

            let result = async {
                let response = self
                    .get(Some((part.next, part.end - 1)), validators.strong.as_ref())
                    .await?;
                match response.status() {
                    StatusCode::PARTIAL_CONTENT => {}
                    StatusCode::OK | StatusCode::RANGE_NOT_SATISFIABLE => return Err(Error::Range),
                    status => return Err(Error::Status(status)),
                }
                if !validators.matches_response(response.headers()) {
                    return Err(Error::Range);
                }
                let (start, end, size) = response_range(response.headers()).ok_or(Error::Range)?;
                if start != part.next || end >= part.end || size != total {
                    return Err(Error::Range);
                }
                self.copy(response, start, Some(end + 1), Some(index)).await
            }
            .await;

            match result {
                Ok(_) => failures = 0,
                Err(error) if retryable(&error) && failures < 3 => {
                    failures += 1;
                    tokio::select! {
                        biased;
                        _ = self.control.stop.wait() => return Err(Error::Stopped),
                        _ = time::sleep(Duration::from_millis(200 << failures)) => {}
                    }
                }
                Err(error) => return Err(error),
            }
        }
    }

    fn save(&self, path: &Path) -> Result<(), Error> {
        let state = self.checkpoint.lock().expect("download state").clone();
        self.file.sync_data()?;
        let temporary = path.with_extension("new");
        let mut output = File::create(&temporary)?;
        output.write_all(&postcard::to_allocvec(&state)?)?;
        output.sync_all()?;
        fs::rename(temporary, path)?;
        Ok(())
    }

    async fn ranged(
        self: &Arc<Self>,
        path: &Path,
        total: u64,
        validators: RangeValidators,
        count: usize,
    ) -> Result<(), Error> {
        let indices: Vec<_> = self
            .checkpoint
            .lock()
            .expect("download state")
            .parts
            .iter()
            .enumerate()
            .filter_map(|(index, part)| (part.next < part.end).then_some(index))
            .collect();
        self.mode.store(3 + indices.len().min(count) as u8, Relaxed);
        let mut indices = indices.into_iter();
        let mut workers = JoinSet::new();
        let validators = Arc::new(validators);
        let spawn = |workers: &mut JoinSet<_>, index| {
            let job = Arc::clone(self);
            let validators = Arc::clone(&validators);
            workers.spawn(async move { job.range(index, total, &validators).await });
        };
        for index in indices.by_ref().take(count) {
            spawn(&mut workers, index);
        }
        let mut timer = time::interval_at(
            Instant::now() + Duration::from_secs(2),
            Duration::from_secs(2),
        );
        timer.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut saved = self.downloaded.load(Relaxed);
        let outcome = loop {
            tokio::select! {
                result = workers.join_next() => match result {
                    Some(Ok(Ok(()))) => {
                        if let Some(index) = indices.next() {
                            spawn(&mut workers, index);
                        }
                    }
                    Some(Ok(Err(error))) => break Err(error),
                    Some(Err(_)) => break Err(Error::Worker),
                    None => break Ok(()),
                },
                _ = timer.tick() => {
                    let current = self.downloaded.load(Relaxed);
                    if saved != current {
                        if let Err(error) = self.save(path) {
                            break Err(error);
                        }
                        saved = current;
                    }
                }
            }
        };
        workers.shutdown().await;
        outcome
    }

    async fn sequential(&self, response: Response, path: &Path) -> Result<u64, Error> {
        #[cfg(feature = "http3")]
        if response.status() == StatusCode::OK {
            let quic = tokio::select! {
                biased;
                _ = self.control.stop.wait() => return Err(Error::Stopped),
                response = crate::web_quic::prefer_quic(
                    &self.client, &self.url, &self.headers, &response,
                ) => response,
            };
            if let Some(quic) = quic {
                drop(response);
                return match self.copy_full_response(quic, path).await {
                    Err(Error::Http(_) | Error::Truncated | Error::Range) => {
                        let tcp = self.get(None, None).await?;
                        self.copy_full_response(tcp, path).await
                    }
                    result => result,
                };
            }
        }
        self.copy_full_response(response, path).await
    }

    async fn copy_full_response(&self, response: Response, path: &Path) -> Result<u64, Error> {
        if response.status() != StatusCode::OK {
            return Err(Error::Status(response.status()));
        }
        let mut state = self.checkpoint.lock().expect("download state").clone();
        state.total = response.content_length();
        state.validator = None;
        state.parts.clear();
        let end = state.total;
        self.file.set_len(0)?;
        self.reset(state);
        self.save(path)?;
        let mode = if response.version() == reqwest::Version::HTTP_3 {
            2
        } else {
            1
        };
        self.mode.store(mode, Relaxed);
        self.copy(response, 0, end, None).await
    }

    async fn transfer(self: &Arc<Self>, path: &Path, count: usize) -> Result<u64, Error> {
        let probe = self.get(Some((0, 0)), None).await?;
        let total = match probe.status() {
            StatusCode::OK => return self.sequential(probe, path).await,
            StatusCode::PARTIAL_CONTENT => match response_range(probe.headers()) {
                Some((0, 0, total)) if total <= i64::MAX as u64 => Some(total),
                _ => None,
            },
            StatusCode::RANGE_NOT_SATISFIABLE | StatusCode::BAD_REQUEST | StatusCode::FORBIDDEN => {
                None
            }
            status => return Err(Error::Status(status)),
        };
        let Some(total) = total else {
            drop(probe);
            return self.sequential(self.get(None, None).await?, path).await;
        };
        let validators = RangeValidators::from_probe(probe.headers());
        drop(probe);

        let mut state = self.checkpoint.lock().expect("download state").clone();
        state.total = Some(total);
        state.validator.clone_from(&validators.strong);
        let file_length = self.file.metadata()?.len();
        let saved = read_checkpoint(path)?.filter(|saved| saved.resumes(&state, file_length));
        let count = if count == 0 {
            saved
                .as_ref()
                .map_or(10, |saved| usize::from(saved.parallelism))
                .clamp(1, MAX_PARTS)
        } else {
            count.clamp(1, MAX_PARTS)
        };
        if let Some(saved) = saved {
            state = saved;
        } else {
            self.file.set_len(0)?;
            let segment = total.div_ceil((count * 4) as u64).max(MIN_RANGE);
            let mut start = 0;
            while start < total {
                let end = start.saturating_add(segment).min(total);
                state.parts.push(Part {
                    start,
                    end,
                    next: start,
                });
                start = end;
            }
        }
        state.parallelism = count as u8;
        self.reset(state);
        self.save(path)?;

        let outcome = self.ranged(path, total, validators, count).await;
        match outcome {
            Ok(()) => Ok(total),
            Err(Error::Range) => self.sequential(self.get(None, None).await?, path).await,
            Err(error) => {
                if self.control.stop_kind.load(Relaxed) < 2 {
                    self.save(path)?;
                }
                Err(error)
            }
        }
    }
}

fn retryable(error: &Error) -> bool {
    match error {
        Error::Http(_) | Error::Truncated => true,
        Error::Status(status) => {
            status.is_server_error() || *status == StatusCode::TOO_MANY_REQUESTS
        }
        _ => false,
    }
}

fn response_range(headers: &HeaderMap) -> Option<(u64, u64, u64)> {
    let (unit, value) = headers
        .get(header::CONTENT_RANGE)?
        .to_str()
        .ok()?
        .split_once(' ')?;
    if !unit.eq_ignore_ascii_case("bytes") {
        return None;
    }
    let (range, total) = value.split_once('/')?;
    let (start, end) = range.split_once('-')?;
    let start = start.parse().ok()?;
    let end = end.parse().ok()?;
    let total = total.parse().ok()?;
    (start <= end && end < total).then_some((start, end, total))
}

fn read_checkpoint(path: &Path) -> Result<Option<Checkpoint>, Error> {
    match fs::metadata(path) {
        Ok(meta) if meta.len() <= 64 * 1024 => Ok(postcard::from_bytes(&fs::read(path)?).ok()),
        Ok(_) => Ok(None),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

pub async fn download(
    client: Client,
    request: Request,
    file: File,
    mut report: impl FnMut(Progress) -> Command,
) -> Result<u64, Error> {
    let Request {
        url,
        headers,
        parts,
        checkpoint,
    } = request;
    let url = Url::parse(&url).map_err(|_| Error::Request)?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(Error::Request);
    }
    let mut request_headers = HeaderMap::new();
    let mut digest = Sha256::new();
    digest.update(url.as_str().as_bytes());
    for (name, value) in headers {
        let name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| Error::Request)?;
        if name == header::RANGE || name == header::IF_RANGE || name == header::ACCEPT_ENCODING {
            continue;
        }
        let value = HeaderValue::from_str(&value).map_err(|_| Error::Request)?;
        digest.update(name.as_str().len().to_le_bytes());
        digest.update(name.as_str().as_bytes());
        digest.update(value.len().to_le_bytes());
        digest.update(value.as_bytes());
        request_headers.insert(name, value);
    }
    request_headers.insert(
        header::ACCEPT_ENCODING,
        HeaderValue::from_static("identity"),
    );

    let metadata = file.metadata()?;
    if !metadata.is_file() {
        return Err(Error::Destination);
    }
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(checkpoint.with_extension("lock"))?;
    lock.try_lock().map_err(io::Error::from)?;

    let job = Arc::new(Job {
        client,
        url,
        headers: request_headers,
        file,
        control: JobControl::default(),
        total: AtomicU64::new(UNKNOWN),
        downloaded: AtomicU64::new(0),
        mode: AtomicU8::new(0),
        checkpoint: Mutex::new(Checkpoint {
            version: SAVED_VERSION,
            key: digest.finalize().into(),
            device: metadata.dev(),
            inode: metadata.ino(),
            total: None,
            validator: None,
            parallelism: 1,
            parts: Vec::new(),
        }),
    });
    job.control.apply(report(job.progress()));
    let mut timer = time::interval_at(
        Instant::now() + Duration::from_millis(150),
        Duration::from_millis(150),
    );
    timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let transfer = job.transfer(&checkpoint, parts);
    tokio::pin!(transfer);
    let result = loop {
        tokio::select! {
            result = &mut transfer => break result,
            _ = timer.tick() => job.control.apply(report(job.progress())),
        }
    };
    match result {
        Ok(total) => {
            job.file.set_len(total)?;
            job.total.store(total, Relaxed);
            job.save(&checkpoint)?;
            let _ = report(job.progress());
            Ok(total)
        }
        Err(error) => {
            if job.control.stop_kind.load(Relaxed) == 2 {
                let _ = fs::remove_file(&checkpoint);
            }
            let _ = report(job.progress());
            Err(error)
        }
    }
}
