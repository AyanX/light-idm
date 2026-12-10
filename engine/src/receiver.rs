use std::{future::Future, time::Duration};

use iroh::{
    Endpoint, EndpointAddr, EndpointId, RelayMap,
    endpoint::{Connection, RecvStream, SendStream},
};
use tokio::{sync::watch, time};

use crate::{
    CHUNK_BYTES, Error, FileOffer, Invite, Network, NetworkChange, PendingDownload, RESUME_WINDOW,
    Refusal, Result, codes,
    invite::{Route, Secret},
    now,
    source::{chunk_count, chunk_length, has_digest},
    transport::{self, Link},
    wire::{self, ACK_CHUNKS, CONTROL_TIMEOUT, Command, DATA_VERSION, DigestBytes, Reply, Request},
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JoinStatus {
    Pending { code: u32 },
    Approved(FileOffer),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SavedFile {
    pub size: u64,
    pub receipt_acknowledged: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DownloadProgress {
    Ready,
    Receiving {
        verified_bytes: u64,
        total_bytes: u64,
    },
    Reconnecting {
        verified_bytes: u64,
        total_bytes: u64,
        remaining_until_boot_millis: u64,
    },
    Verifying,
    Saved(SavedFile),
    Cancelled,
    RestartAvailable,
    Failed,
}

/// Shares progress and cancellation with the UI while the receiver owns its file.
#[derive(Clone)]
pub struct DownloadControl {
    cancel: crate::cancellation::Cancellation,
    progress: watch::Sender<DownloadProgress>,
}

impl Default for DownloadControl {
    fn default() -> Self {
        Self {
            cancel: crate::cancellation::Cancellation::default(),
            progress: watch::channel(DownloadProgress::Ready).0,
        }
    }
}

impl DownloadControl {
    pub fn cancel(&self) {
        self.cancel.cancel();
    }

    pub fn subscribe(&self) -> watch::Receiver<DownloadProgress> {
        self.progress.subscribe()
    }

    fn set(&self, progress: DownloadProgress) {
        self.progress.send_replace(progress);
    }

    async fn while_running<T>(
        &self,
        deadline: Option<Duration>,
        operation: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        tokio::select! {
            biased;
            _ = self.cancel.wait() => Err(Error::Cancelled),
            _ = wait_for_expiry(deadline), if deadline.is_some() => Err(Error::ResumeExpired),
            output = operation => output,
        }
    }
}

async fn wait_for_expiry(deadline: Option<Duration>) {
    if let Some(deadline) = deadline {
        while let Some(remaining) = deadline.checked_sub(now()).filter(|value| !value.is_zero()) {
            time::sleep(remaining.min(Duration::from_secs(1))).await;
        }
    }
}

/// The receiver identity and its in-memory approval, checkpoint, and receipt.
pub struct Receiver {
    endpoint: Endpoint,
    sender_addr: EndpointAddr,
    invite: Invite,
    offer: Option<FileOffer>,
    phase: Phase,
    resume_window: Duration,
}

enum Phase {
    Open,
    Cancelled { reported: bool },
    Saved { size: u64, receipt: Option<Secret> },
}

#[derive(Default)]
struct Partial {
    started: bool,
    offset: u64,
    retry_until: Option<Duration>,
}

struct CompletedDownload {
    link: Link,
    receipt: Secret,
}

struct Exchange {
    link: Link,
    send: SendStream,
    recv: RecvStream,
}

impl Receiver {
    pub async fn new(invite: Invite, network: Network) -> Result<Self> {
        if !matches!(
            (&invite.route, network),
            (Route::Relay(_), Network::PublicRelays) | (Route::Direct(_), Network::Direct)
        ) {
            return Err(Error::InvalidInvite);
        }
        let endpoint = transport::bind(network, false).await?;
        Ok(Self::on_endpoint(
            invite,
            endpoint,
            &network.relay_mode().relay_map(),
        ))
    }

    /// Resolve a code and use the same endpoint to request and receive the file.
    pub async fn from_join_code(code: &str, directory: &str) -> Result<Self> {
        let directory: EndpointId = directory.parse().map_err(|_| Error::DirectoryUnavailable)?;
        let network = Network::PublicRelays;
        let endpoint = transport::bind(network, false).await?;
        match codes::resolve(&endpoint, directory, code).await {
            Ok(invite) if matches!(invite.route, Route::Relay(_)) => Ok(Self::on_endpoint(
                invite,
                endpoint,
                &network.relay_mode().relay_map(),
            )),
            result => {
                endpoint.close().await;
                Err(result.err().unwrap_or(Error::InvalidInvite))
            }
        }
    }

    fn on_endpoint(invite: Invite, endpoint: Endpoint, relays: &RelayMap) -> Self {
        Self {
            endpoint,
            sender_addr: invite.address(relays),
            invite,
            offer: None,
            phase: Phase::Open,
            resume_window: RESUME_WINDOW,
        }
    }

    pub async fn request_join(&mut self, display_name: &str) -> Result<JoinStatus> {
        wire::validate_display_name(display_name)?;
        self.join_command(Command::Join {
            secret: self.invite.secret,
            name: display_name.to_owned(),
        })
        .await
    }

    pub async fn status(&mut self) -> Result<JoinStatus> {
        self.join_command(Command::Status).await
    }

    async fn join_command(&mut self, command: Command) -> Result<JoinStatus> {
        self.check_open()?;
        match self.simple(command).await? {
            Reply::Pending(code) if code < 1_000_000 => Ok(JoinStatus::Pending { code }),
            Reply::Approved(offer) => {
                offer.validate()?;
                self.offer = Some(offer.clone());
                Ok(JoinStatus::Approved(offer))
            }
            Reply::Refused(reason) => Err(reason.into()),
            _ => Err(Error::Protocol),
        }
    }

    fn check_open(&self) -> Result<()> {
        match self.phase {
            Phase::Open => Ok(()),
            Phase::Cancelled { .. } => Err(Error::Cancelled),
            Phase::Saved { .. } => Err(Refusal::AlreadySaved.into()),
        }
    }

    /// Accept into a private destination. Automatically reconnects using the same
    /// partial. After `ResumeExpired`, call again with a new empty destination.
    pub async fn accept(
        &mut self,
        mut pending: PendingDownload,
        control: &DownloadControl,
    ) -> Result<SavedFile> {
        self.check_open()?;
        let offer = self.offer.clone().ok_or(Refusal::ApprovalRequired)?;
        let result = async {
            let completed = self.download(&mut pending, &offer, control).await?;
            control.set(DownloadProgress::Verifying);
            let cancel = control.cancel.subscribe();
            let connection = completed.link.0.clone();
            pending
                .verify(&offer, move || {
                    check_publication(*cancel.borrow(), &connection)
                })
                .await?;
            // Hold the local cancellation guard through the publication commit.
            let cancelled = control.cancel.borrow();
            check_publication(*cancelled, &completed.link.0)?;
            let published = pending.publish();
            drop(cancelled);
            published?;
            Ok(completed.receipt)
        }
        .await;
        let receipt = match result {
            Ok(receipt) => receipt,
            Err(error) => {
                let progress = match error {
                    Error::ResumeExpired => DownloadProgress::RestartAvailable,
                    Error::Cancelled | Error::Refused(Refusal::Cancelled) => {
                        DownloadProgress::Cancelled
                    }
                    _ => DownloadProgress::Failed,
                };
                control.set(progress);
                let local_cancel = *control.cancel.borrow();
                if local_cancel
                    || matches!(error, Error::Io { .. } | Error::Integrity | Error::Protocol)
                {
                    let _ = self.cancel().await;
                } else if matches!(error, Error::Cancelled | Error::Refused(Refusal::Cancelled)) {
                    self.offer = None;
                    self.phase = Phase::Cancelled { reported: true };
                }
                return Err(error);
            }
        };
        self.offer = None;
        self.phase = Phase::Saved {
            size: offer.size,
            receipt: Some(receipt),
        };
        let saved = self.retry_receipt().await.unwrap_or(SavedFile {
            size: offer.size,
            receipt_acknowledged: false,
        });
        control.set(DownloadProgress::Saved(saved));
        Ok(saved)
    }

    /// Retry the in-memory receipt after a locally successful save.
    pub async fn retry_receipt(&mut self) -> Result<SavedFile> {
        let Phase::Saved { size, receipt } = self.phase else {
            return Err(Refusal::InvalidReceipt.into());
        };
        if let Some(receipt) = receipt {
            self.send_receipt(receipt).await?;
            self.phase = Phase::Saved {
                size,
                receipt: None,
            };
        }
        Ok(SavedFile {
            size,
            receipt_acknowledged: true,
        })
    }

    /// Cancel or decline this receiver's download. An unreachable sender can
    /// be notified by calling this again after the route recovers.
    pub async fn cancel(&mut self) -> Result<()> {
        match self.phase {
            Phase::Cancelled { reported: true } => return Ok(()),
            Phase::Saved { .. } => return Err(Refusal::AlreadySaved.into()),
            _ => self.phase = Phase::Cancelled { reported: false },
        }
        self.offer = None;
        match self.simple(Command::Cancel).await {
            Ok(
                Reply::Cancelled
                | Reply::Refused(Refusal::Cancelled | Refusal::Declined | Refusal::ApprovalRequired),
            )
            | Err(Error::Closed | Error::Cancelled) => {
                self.phase = Phase::Cancelled { reported: true };
                Ok(())
            }
            Ok(Reply::Refused(reason)) => Err(reason.into()),
            Ok(_) => Err(Error::Protocol),
            Err(error) => Err(error),
        }
    }

    pub async fn close(self) {
        self.endpoint.close().await;
    }

    pub fn network_change(&self) -> NetworkChange {
        NetworkChange(self.endpoint.clone())
    }

    async fn download(
        &self,
        target: &mut PendingDownload,
        offer: &FileOffer,
        control: &DownloadControl,
    ) -> Result<CompletedDownload> {
        let mut partial = Partial::default();
        loop {
            let command = Command::Start {
                offset: partial.offset,
                restart: !partial.started,
            };
            let error = match control
                .while_running(partial.retry_until, self.exchange(command, true))
                .await
            {
                Ok(mut exchange) => {
                    let result =
                        receive_file(&mut exchange, target, offer, control, &mut partial).await;
                    match result {
                        Ok(receipt) => {
                            return Ok(CompletedDownload {
                                link: exchange.link,
                                receipt,
                            });
                        }
                        Err(error) => transport::connection_error(&exchange.link.0, error),
                    }
                }
                Err(error) => error,
            };
            match error {
                Error::Network | Error::Refused(Refusal::Busy) => {
                    let deadline = *partial
                        .retry_until
                        .get_or_insert_with(|| now() + self.resume_window);
                    control.set(DownloadProgress::Reconnecting {
                        verified_bytes: partial.offset,
                        total_bytes: offer.size,
                        remaining_until_boot_millis: deadline.as_millis() as u64,
                    });
                    control
                        .while_running(Some(deadline), async {
                            time::sleep(Duration::from_millis(500)).await;
                            Ok(())
                        })
                        .await?;
                }
                Error::Refused(Refusal::ResumeExpired) => return Err(Error::ResumeExpired),
                error => return Err(error),
            }
        }
    }

    async fn exchange(&self, command: Command, keep_send: bool) -> Result<Exchange> {
        let connection = time::timeout(
            CONTROL_TIMEOUT,
            self.endpoint.connect(self.sender_addr.clone(), wire::ALPN),
        )
        .await
        .map_err(|_| Error::Network)?
        .map_err(|_| Error::Network)?;
        let link = Link(connection);
        let result = async {
            let (mut send, recv) = time::timeout(CONTROL_TIMEOUT, link.0.open_bi())
                .await
                .map_err(|_| Error::Network)?
                .map_err(|_| Error::Network)?;
            wire::write_frame(
                &mut send,
                &Request {
                    share: self.invite.share,
                    command,
                },
            )
            .await?;
            if !keep_send {
                wire::finish(&mut send)?;
            }
            Ok((send, recv))
        }
        .await;
        let (send, recv) = result.map_err(|error| transport::connection_error(&link.0, error))?;
        Ok(Exchange { link, send, recv })
    }

    async fn simple(&self, command: Command) -> Result<Reply> {
        let mut exchange = self.exchange(command, false).await?;
        let result = async {
            let reply = wire::read_frame(&mut exchange.recv, CONTROL_TIMEOUT).await?;
            wire::expect_eof(&mut exchange.recv).await?;
            Ok(reply)
        }
        .await;
        result.map_err(|error| transport::connection_error(&exchange.link.0, error))
    }

    async fn send_receipt(&self, receipt: Secret) -> Result<()> {
        let mut exchange = self.exchange(Command::Saved(receipt), true).await?;
        let result = async {
            match wire::read_frame(&mut exchange.recv, CONTROL_TIMEOUT).await? {
                Reply::Saved => {}
                Reply::Refused(reason) => return Err(reason.into()),
                _ => return Err(Error::Protocol),
            }
            wire::write_payload(&mut exchange.send, &[1], CONTROL_TIMEOUT).await?;
            wire::finish(&mut exchange.send)?;
            if !matches!(
                wire::read_frame(&mut exchange.recv, CONTROL_TIMEOUT).await?,
                Reply::Saved
            ) {
                return Err(Error::Protocol);
            }
            wire::expect_eof(&mut exchange.recv).await?;
            transport::confirm_receipt(&exchange.link.0);
            Ok(())
        }
        .await;
        result.map_err(|error| transport::connection_error(&exchange.link.0, error))
    }
}

fn check_publication(cancelled: bool, connection: &Connection) -> Result<()> {
    if cancelled {
        return Err(Error::Cancelled);
    }
    match transport::connection_error(connection, Error::Network) {
        Error::Network => Ok(()),
        error => Err(error),
    }
}

async fn receive_file(
    exchange: &mut Exchange,
    target: &mut PendingDownload,
    offer: &FileOffer,
    control: &DownloadControl,
    partial: &mut Partial,
) -> Result<Secret> {
    let (mut data, hashes) = control
        .while_running(partial.retry_until, async {
            match wire::read_frame(&mut exchange.recv, CONTROL_TIMEOUT).await? {
                Reply::Transfer {
                    offer: announced,
                    offset,
                } if announced == *offer && offset == partial.offset => {}
                Reply::Refused(reason) => return Err(reason.into()),
                _ => return Err(Error::Protocol),
            }
            partial.started = true;
            let mut data = time::timeout(CONTROL_TIMEOUT, exchange.link.0.accept_uni())
                .await
                .map_err(|_| Error::Network)?
                .map_err(|_| Error::Network)?;
            let mut version = [0];
            wire::read_payload(&mut data, &mut version).await?;
            if version != [DATA_VERSION] {
                return Err(Error::Protocol);
            }
            let mut hashes = vec![0; chunk_count(offer.size) * 32];
            wire::read_payload(&mut data, &mut hashes).await?;
            Ok((data, hashes))
        })
        .await?;
    control.set(DownloadProgress::Receiving {
        verified_bytes: partial.offset,
        total_bytes: offer.size,
    });

    let mut buffer = vec![0; CHUNK_BYTES];
    let mut in_batch = 0;
    while partial.offset < offer.size {
        let len = chunk_length(offer.size, partial.offset);
        let bytes = &mut buffer[..len];
        control
            .while_running(partial.retry_until, wire::read_payload(&mut data, bytes))
            .await?;
        let index = (partial.offset / CHUNK_BYTES as u64) as usize * 32;
        let digest: &DigestBytes = hashes[index..index + 32]
            .try_into()
            .map_err(|_| Error::Protocol)?;
        if !has_digest(bytes, digest) {
            return Err(Error::Integrity);
        }
        buffer = target.write(partial.offset, buffer, len).await?;
        if *control.cancel.borrow() {
            return Err(Error::Cancelled);
        }
        if partial.retry_until.is_some_and(|until| now() >= until) {
            return Err(Error::ResumeExpired);
        }
        partial.offset += len as u64;
        partial.retry_until = None;
        control.set(DownloadProgress::Receiving {
            verified_bytes: partial.offset,
            total_bytes: offer.size,
        });
        in_batch += 1;
        if in_batch == ACK_CHUNKS || partial.offset == offer.size {
            control
                .while_running(None, wire::write_frame(&mut exchange.send, &partial.offset))
                .await?;
            in_batch = 0;
        }
    }
    wire::finish(&mut exchange.send)?;
    control
        .while_running(partial.retry_until, async {
            wire::expect_eof(&mut data).await?;
            let receipt = wire::read_frame(&mut exchange.recv, CONTROL_TIMEOUT).await?;
            wire::expect_eof(&mut exchange.recv).await?;
            Ok(receipt)
        })
        .await
}

#[cfg(test)]
mod tests;
