use std::{fs::File, sync::Arc, time::Duration};

use iroh::{
    Endpoint, EndpointId,
    endpoint::{Connection, Incoming, RecvStream, SendStream},
};
use tokio::{
    sync::{Mutex, mpsc, oneshot, watch},
    task::{JoinHandle, JoinSet},
    time,
};

use crate::{
    CHUNK_BYTES, CloseReason, Error, FileOffer, Invite, Network, NetworkChange, RESUME_WINDOW,
    RecipientStage, Result, ShareSnapshot,
    codes::{self, Registration},
    now,
    room::{Decision, Room},
    source::Source,
    transport,
    wire::{self, ACK_CHUNKS, CONTROL_TIMEOUT, Command, DATA_IDLE, DATA_VERSION, Reply, Request},
};

const MAX_CONNECTIONS: usize = 32;
const STATE_QUEUE: usize = 64;

/// The live sender. Dropping it closes the share and releases its source.
pub struct Share {
    room: RoomHandle,
    updates: watch::Receiver<ShareSnapshot>,
    endpoint: Endpoint,
    network: Network,
    invite_updates: Mutex<()>,
    task: JoinHandle<()>,
    _owner: oneshot::Sender<()>,
}

impl Share {
    /// Index the original before going online. The engine owns this file handle
    /// for the running share. The input should be opened read-only.
    pub async fn open(file: File, name: String, limit: u8, network: Network) -> Result<Self> {
        if !(1..=5).contains(&limit) {
            return Err(Error::InvalidLimit);
        }
        let source = tokio::task::spawn_blocking(move || Source::index(file, name))
            .await
            .map_err(|_| Error::Worker)??;
        let endpoint = transport::bind(network, true).await?;
        transport::route(&endpoint, network).await?;
        Self::start(source, endpoint, network, limit)
    }

    pub(crate) fn start(
        source: Source,
        endpoint: Endpoint,
        network: Network,
        limit: u8,
    ) -> Result<Self> {
        let room = Room::new(limit, source.offer.clone(), now())?;
        let (updates, watch) = watch::channel(room.snapshot(now()));
        let (actions, queue) = mpsc::channel(STATE_QUEUE);
        let (owner, dropped) = oneshot::channel();
        let handle = RoomHandle(actions);
        let task = tokio::spawn(run(
            room,
            endpoint.clone(),
            source,
            queue,
            handle.clone(),
            updates,
            dropped,
        ));
        Ok(Self {
            room: handle,
            updates: watch,
            endpoint,
            network,
            invite_updates: Mutex::new(()),
            task,
            _owner: owner,
        })
    }

    pub async fn file(&self) -> Result<FileOffer> {
        self.room.call(|room| room.file()).await
    }

    pub fn snapshot(&self) -> ShareSnapshot {
        self.updates.borrow().clone()
    }

    pub fn subscribe(&self) -> watch::Receiver<ShareSnapshot> {
        self.updates.clone()
    }

    pub fn network_change(&self) -> NetworkChange {
        NetworkChange(self.endpoint.clone())
    }

    pub async fn invite(&self) -> Result<Invite> {
        let route = transport::route(&self.endpoint, self.network).await?;
        let (share, secret) = self.room.call(|room| room.invite(now())).await??;
        Ok(Invite {
            share,
            secret,
            sender_id: self.endpoint.id(),
            route,
        })
    }

    pub async fn refresh_invite(&self) -> Result<Invite> {
        let _updates = self.invite_updates.lock().await;
        let route = transport::route(&self.endpoint, self.network).await?;
        let ((share, secret), old_code) = self
            .room
            .call(|room| {
                let invite = room.refresh(now())?;
                Ok::<_, Error>((invite, room.code_registration.take()))
            })
            .await??;
        if let Some(registration) = old_code {
            codes::remove(&self.endpoint, registration).await;
        }
        Ok(Invite {
            share,
            secret,
            sender_id: self.endpoint.id(),
            route,
        })
    }

    /// Publish the current invite and retain the registration until refresh or close.
    pub async fn publish_join_code(&self, directory: &str, token: &str) -> Result<String> {
        let directory: EndpointId = directory.parse().map_err(|_| Error::DirectoryUnavailable)?;
        let invite: Invite = token.parse()?;
        let _updates = self.invite_updates.lock().await;
        let (share, secret) = self.room.call(|room| room.invite(now())).await??;
        if invite.sender_id != self.endpoint.id()
            || invite.share != share
            || invite.secret != secret
        {
            return Err(Error::InvalidInvite);
        }
        let code = codes::register(&self.endpoint, directory, token.to_owned()).await?;
        let registration = Registration {
            directory,
            code: code.clone(),
        };
        let updated = registration.clone();
        match self
            .room
            .call(move |room| {
                room.invite(now())?;
                Ok::<_, Error>(room.code_registration.replace(updated))
            })
            .await
            .and_then(|result| result)
        {
            Ok(previous) => {
                if let Some(previous) = previous.filter(|old| old.directory != directory) {
                    codes::remove(&self.endpoint, previous).await;
                }
                Ok(code)
            }
            Err(error) => {
                codes::remove(&self.endpoint, registration).await;
                Err(error)
            }
        }
    }

    pub async fn approve(&self, code: u32) -> Result<()> {
        self.room
            .call(move |room| room.approve(code, now()))
            .await?
    }

    pub async fn decline(&self, code: u32) -> Result<()> {
        self.room.call(move |room| room.decline(code)).await?
    }

    pub async fn cancel(&self) -> Result<ShareSnapshot> {
        if self.snapshot().closed.is_none() {
            match self
                .room
                .call(|room| room.close = Some(CloseReason::Cancelled))
                .await
            {
                Ok(()) | Err(Error::Closed) => {}
                Err(error) => return Err(error),
            }
        }
        self.wait_closed().await
    }

    pub async fn finish(&self) -> Result<ShareSnapshot> {
        self.room.call(|room| room.finish(now())).await??;
        self.wait_closed().await
    }

    pub async fn wait_closed(&self) -> Result<ShareSnapshot> {
        let mut updates = self.subscribe();
        let closing = updates
            .wait_for(|status| status.closed.is_some())
            .await
            .map_err(|_| Error::Worker)?;
        Ok(closing.clone())
    }

    /// Close the share if needed, stop the endpoint, and wait for the source to be released.
    pub async fn shutdown(self) -> Result<ShareSnapshot> {
        let snapshot = self.cancel().await?;
        self.task.await.map_err(|_| Error::Worker)?;
        Ok(snapshot)
    }
}

struct SharedSource {
    original: Source,
    // Field drop order releases the file before waking the share's shutdown task.
    _released: oneshot::Sender<()>,
}

type Action = Box<dyn FnOnce(&mut Room, &watch::Sender<ShareSnapshot>) + Send>;

#[derive(Clone)]
struct RoomHandle(mpsc::Sender<Action>);

impl RoomHandle {
    async fn call<T: Send + 'static>(
        &self,
        action: impl FnOnce(&mut Room) -> T + Send + 'static,
    ) -> Result<T> {
        let (reply, response) = oneshot::channel();
        self.0
            .send(Box::new(move |room, updates| {
                let answer = action(room);
                publish(room, updates);
                let _ = reply.send(answer);
            }))
            .await
            .map_err(|_| Error::Closed)?;
        response.await.map_err(|_| Error::Closed)
    }
}

async fn run(
    mut room: Room,
    endpoint: Endpoint,
    source: Source,
    mut actions: mpsc::Receiver<Action>,
    handle: RoomHandle,
    updates: watch::Sender<ShareSnapshot>,
    dropped: oneshot::Receiver<()>,
) {
    let (release, released) = oneshot::channel();
    let source = Arc::new(SharedSource {
        original: source,
        _released: release,
    });
    let mut jobs = JoinSet::new();
    let mut clock = time::interval(Duration::from_millis(250));
    clock.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    tokio::pin!(dropped);
    while room.close.is_none() {
        tokio::select! {
            _ = &mut dropped => room.close = Some(CloseReason::Cancelled),
            _ = clock.tick() => {
                room.tick(now());
                publish(&room, &updates);
            }
            action = actions.recv() => {
                if let Some(action) = action {
                    action(&mut room, &updates);
                }
            }
            incoming = endpoint.accept() => {
                match incoming {
                    Some(incoming) if jobs.len() < MAX_CONNECTIONS => {
                        jobs.spawn(serve(incoming, handle.clone(), source.clone(), updates.subscribe()));
                    }
                    Some(incoming) => incoming.refuse(),
                    None => room.close = Some(CloseReason::Cancelled),
                }
            }
            _ = jobs.join_next(), if !jobs.is_empty() => {}
        }
    }
    publish(&room, &updates);
    drop(actions);
    let registration = room.code_registration.take();
    drop(room);
    drop(source);
    // Give connected workers a chance to report the reason before shutting down.
    let drain = time::timeout(Duration::from_secs(1), async {
        while jobs.join_next().await.is_some() {}
    });
    let retire_code = async {
        if let Some(registration) = registration {
            codes::remove(&endpoint, registration).await;
        }
    };
    let _ = tokio::join!(drain, retire_code);
    jobs.shutdown().await;
    endpoint.close().await;
    let _ = released.await;
}

fn publish(room: &Room, updates: &watch::Sender<ShareSnapshot>) {
    let snapshot = room.snapshot(now());
    updates.send_if_modified(|previous| {
        if *previous == snapshot {
            return false;
        }
        *previous = snapshot;
        true
    });
}

async fn serve(
    incoming: Incoming,
    room: RoomHandle,
    source: Arc<SharedSource>,
    mut updates: watch::Receiver<ShareSnapshot>,
) {
    let Ok(Ok(connection)) = time::timeout(CONTROL_TIMEOUT, async { incoming.await }).await else {
        return;
    };
    let worker_updates = updates.clone();
    let closing = async {
        let status = updates.wait_for(|state| state.closed.is_some()).await;
        if let Some(reason) = status.ok().and_then(|status| status.closed) {
            transport::close(&connection, reason);
        }
    };
    tokio::select! {
        biased;
        _ = closing => {}
        _ = serve_command(&connection, room, source, worker_updates) => {}
    }
}

async fn serve_command(
    connection: &Connection,
    room: RoomHandle,
    source: Arc<SharedSource>,
    mut updates: watch::Receiver<ShareSnapshot>,
) -> Result<()> {
    let peer = connection.remote_id();
    let (mut send, mut recv) = time::timeout(CONTROL_TIMEOUT, connection.accept_bi())
        .await
        .map_err(|_| Error::Network)?
        .map_err(|_| Error::Network)?;
    let request: Request = wire::read_frame(&mut recv, CONTROL_TIMEOUT).await?;
    if !matches!(request.command, Command::Start { .. } | Command::Saved(_)) {
        wire::expect_eof(&mut recv).await?;
    }
    let decision = room
        .call(move |room| room.decide(peer, request, now()))
        .await??;
    match decision {
        Decision::Reply(reply) => {
            wire::write_frame(&mut send, &reply).await?;
            wire::finish(&mut send)?;
            let _ = time::timeout(CONTROL_TIMEOUT, send.stopped()).await;
        }
        Decision::Saved => {
            wire::write_frame(&mut send, &Reply::Saved).await?;
            let mut seen = [0];
            time::timeout(CONTROL_TIMEOUT, wire::read_payload(&mut recv, &mut seen))
                .await
                .map_err(|_| Error::Network)??;
            if seen != [1] {
                return Err(Error::Protocol);
            }
            wire::expect_eof(&mut recv).await?;
            wire::write_frame(&mut send, &Reply::Saved).await?;
            wire::finish(&mut send)?;
            // A QUIC acknowledgement alone can precede the application's read.
            transport::wait_for_receipt_confirmation(connection).await?;
            room.call(move |room| room.confirm_saved(peer)).await?;
        }
        Decision::Transfer { code, offset } => {
            let Ok(Ok(mut data)) = time::timeout(CONTROL_TIMEOUT, connection.open_uni()).await
            else {
                room.call(move |room| room.disconnect(peer, now())).await?;
                return Err(Error::Network);
            };
            let channels = (&mut send, &mut recv, &mut data);
            let result = tokio::select! {
                _ = updates.wait_for(|state| state.recipients.iter().any(|row| {
                    row.request.code == code && row.stage == RecipientStage::Cancelled
                })) => Err(Error::Cancelled),
                result = send_file(connection, &room, source, offset, channels) => result,
            };
            if let Err(Error::SourceChanged | Error::SourceUnreadable | Error::InvalidSource) =
                &result
            {
                let reason = if matches!(result, Err(Error::SourceChanged)) {
                    CloseReason::SourceChanged
                } else {
                    CloseReason::SourceUnreadable
                };
                transport::close(connection, reason);
                room.call(move |room| room.close = Some(reason)).await?;
            } else {
                match &result {
                    Err(Error::Cancelled) => transport::cancel_recipient(connection),
                    Err(Error::Network) => connection.close(0u32.into(), b""),
                    _ => {}
                }
                room.call(move |room| room.disconnect(peer, now())).await?;
            }
            return result;
        }
    }
    Ok(())
}

async fn send_file(
    connection: &Connection,
    room: &RoomHandle,
    source: Arc<SharedSource>,
    start: u64,
    (send, recv, data): (&mut SendStream, &mut RecvStream, &mut SendStream),
) -> Result<()> {
    let peer = connection.remote_id();
    let size = source.original.offer.size;
    wire::write_frame(
        send,
        &Reply::Transfer {
            offer: source.original.offer.clone(),
            offset: start,
        },
    )
    .await?;
    let mut index = Vec::with_capacity(1 + source.original.hashes.len() * 32);
    index.push(DATA_VERSION);
    for digest in &source.original.hashes {
        index.extend_from_slice(digest);
    }
    wire::write_payload(data, &index, DATA_IDLE).await?;
    drop(index);

    let mut offset = start;
    let mut buffer = vec![0; CHUNK_BYTES];
    let mut in_batch = 0;
    let mut pending_ack = None;
    while offset < size {
        let source = source.clone();
        let (next_buffer, len) = tokio::task::spawn_blocking(move || {
            let len = source.original.read_chunk(offset, &mut buffer)?;
            Ok::<_, Error>((buffer, len))
        })
        .await
        .map_err(|_| Error::Worker)??;
        buffer = next_buffer;
        offset += len as u64;
        room.call(move |room| room.issued(peer, offset)).await??;
        wire::write_payload(data, &buffer[..len], DATA_IDLE).await?;
        in_batch += 1;
        if in_batch == ACK_CHUNKS || offset == size {
            // Send at most two batches before reading the oldest acknowledgement.
            if let Some(expected) = pending_ack.replace(offset) {
                confirm_batch(room, recv, peer, expected).await?;
            }
            in_batch = 0;
        }
    }
    if let Some(expected) = pending_ack {
        confirm_batch(room, recv, peer, expected).await?;
    }
    tokio::task::spawn_blocking(move || source.original.check())
        .await
        .map_err(|_| Error::Worker)??;
    let receipt = room.call(move |room| room.receipt(peer)).await??;
    wire::finish(data)?;
    wire::write_frame(send, &receipt).await?;
    wire::finish(send)?;
    // Keep the cancellation channel open while the receiver verifies and publishes.
    let _ = time::timeout(RESUME_WINDOW, connection.closed()).await;
    Ok(())
}

async fn confirm_batch(
    room: &RoomHandle,
    recv: &mut RecvStream,
    peer: EndpointId,
    expected: u64,
) -> Result<()> {
    let confirmed: u64 = wire::read_frame(recv, DATA_IDLE).await?;
    if confirmed != expected {
        return Err(Error::Protocol);
    }
    room.call(move |room| room.verified(peer, confirmed))
        .await?
}
