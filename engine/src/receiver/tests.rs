use std::{fs, path::Path};

use iroh::{RelayMode, Watcher, test_utils::run_relay_server_with};
use iroh_relay::tls::CaTlsConfig;
use sha2::{Digest, Sha256};

use super::*;
use crate::{CloseReason, MAX_FILE_BYTES, Share, source::Source};

const LIMIT: Duration = Duration::from_secs(30);

fn fixture(size: usize) -> Vec<u8> {
    (0..size)
        .map(|index| ((index ^ (index >> 5)) % 251) as u8)
        .collect()
}

async fn make_share(path: &Path, bytes: &[u8], limit: u8) -> Share {
    fs::write(path, bytes).unwrap();
    Share::open(
        fs::File::open(path).unwrap(),
        "original.bin".to_owned(),
        limit,
        Network::Direct,
    )
    .await
    .unwrap()
}

async fn join(share: &Share, receiver: &mut Receiver) -> u32 {
    let pending = receiver.request_join("Receiver").await.unwrap();
    let JoinStatus::Pending { code } = pending else {
        panic!("expected pending")
    };
    assert_eq!(
        share
            .snapshot()
            .pending
            .iter()
            .filter(|row| row.code == code)
            .count(),
        1
    );
    code
}

async fn approve(share: &Share, receiver: &mut Receiver) {
    let code = join(share, receiver).await;
    share.approve(code).await.unwrap();
    assert!(matches!(
        receiver.status().await.unwrap(),
        JoinStatus::Approved(_)
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn five_approved_recipients_can_save_with_one_stalled() {
    time::timeout(LIMIT, async {
        let dir = tempfile::tempdir().unwrap();
        let bytes = fixture(CHUNK_BYTES + 287);
        let share = make_share(&dir.path().join("source"), &bytes, 5).await;
        let invite: Invite = share
            .invite()
            .await
            .unwrap()
            .encode()
            .unwrap()
            .parse()
            .unwrap();
        let mut receivers = Vec::new();
        let mut codes = Vec::new();
        for _ in 0..6 {
            let mut receiver = Receiver::new(invite.clone(), Network::Direct)
                .await
                .unwrap();
            codes.push(join(&share, &mut receiver).await);
            receivers.push(receiver);
        }
        assert!(matches!(
            receivers[0]
                .simple(Command::Start {
                    offset: 0,
                    restart: true
                })
                .await
                .unwrap(),
            Reply::Refused(Refusal::ApprovalRequired)
        ));
        for code in &codes[..4] {
            share.approve(*code).await.unwrap();
        }
        let (first, second) = tokio::join!(share.approve(codes[4]), share.approve(codes[5]));
        assert_ne!(first.is_ok(), second.is_ok());
        let mut extra = receivers.remove(if first.is_ok() { 5 } else { 4 });
        assert!(matches!(
            extra.status().await,
            Err(Error::Refused(Refusal::Full))
        ));
        let mut stalled = receivers.remove(0);
        assert!(matches!(
            stalled.status().await.unwrap(),
            JoinStatus::Approved(_)
        ));
        let mut parked = stalled
            .exchange(
                Command::Start {
                    offset: 0,
                    restart: true,
                },
                true,
            )
            .await
            .unwrap();
        assert!(matches!(
            wire::read_frame(&mut parked.recv, CONTROL_TIMEOUT)
                .await
                .unwrap(),
            Reply::Transfer { .. }
        ));

        let mut workers = tokio::task::JoinSet::new();
        for (index, mut receiver) in receivers.into_iter().enumerate() {
            let path = dir.path().join(format!("saved-{index}"));
            workers.spawn(async move {
                assert!(matches!(
                    receiver.status().await.unwrap(),
                    JoinStatus::Approved(_)
                ));
                let target = PendingDownload::at_path(&path).unwrap();
                let saved = receiver
                    .accept(target, &DownloadControl::default())
                    .await
                    .unwrap();
                receiver.close().await;
                assert!(saved.receipt_acknowledged);
                path
            });
        }
        while let Some(worker) = workers.join_next().await {
            assert_eq!(fs::read(worker.unwrap()).unwrap(), bytes);
        }
        assert_eq!(share.snapshot().delivered, 4);
        assert!(share.snapshot().closed.is_none());
        drop(parked);
        let output = dir.path().join("last");
        stalled
            .accept(
                PendingDownload::at_path(&output).unwrap(),
                &DownloadControl::default(),
            )
            .await
            .unwrap();
        assert_eq!(fs::read(output).unwrap(), bytes);
        let closed = share.wait_closed().await.unwrap();
        assert_eq!(closed.closed, Some(CloseReason::Completed));
        assert_eq!(closed.delivered, 5);
        share.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn relayed_payload_survives_a_change_of_home_relay() {
    time::timeout(LIMIT, async {
        let dir = tempfile::tempdir().unwrap();
        let bytes = fixture(CHUNK_BYTES + 17);
        let original = dir.path().join("original");
        fs::write(&original, &bytes).unwrap();
        let (first_map, first_url, first_server) = run_relay_server_with(false).await.unwrap();
        let (next_map, next_url, next_server) = run_relay_server_with(false).await.unwrap();
        let next_config = next_map.get(&next_url).unwrap();
        let trusted =
            RelayMap::from_iter([first_map.get(&first_url).unwrap(), next_config.clone()]);
        let bind = |sender, relays| {
            transport::builder(sender)
                .unwrap()
                .relay_mode(RelayMode::Custom(relays))
                .clear_ip_transports()
                .ca_tls_config(CaTlsConfig::insecure_skip_verify())
                .bind()
        };
        let sender = bind(true, first_map).await.unwrap();
        let source =
            Source::index(fs::File::open(original).unwrap(), "original".to_owned()).unwrap();
        let share = Share::start(source, sender.clone(), Network::PublicRelays, 1).unwrap();
        let original_invite = share.invite().await.unwrap();
        assert!(matches!(&original_invite.route, Route::Relay(url) if *url == first_url));

        sender.insert_relay(next_url.clone(), next_config).await;
        assert!(sender.remove_relay(&first_url).await.is_some());
        drop(first_server);
        let mut status = sender.home_relay_status();
        while !status
            .get()
            .iter()
            .any(|relay| *relay.url() == next_url && relay.is_connected())
        {
            status.updated().await.unwrap();
        }
        let current = share.invite().await.unwrap();
        assert!(matches!(&current.route, Route::Relay(url) if *url == next_url));
        assert_eq!(current.sender_id, original_invite.sender_id);

        let endpoint = bind(false, trusted.clone()).await.unwrap();
        let mut receiver = Receiver::on_endpoint(original_invite, endpoint, &trusted);
        join(&share, &mut receiver).await;

        let refreshed = share.refresh_invite().await.unwrap();
        assert!(matches!(&refreshed.route, Route::Relay(url) if *url == next_url));
        assert_eq!(refreshed.sender_id, current.sender_id);
        let mut receiver = Receiver::on_endpoint(refreshed, receiver.endpoint, &trusted);
        approve(&share, &mut receiver).await;
        let output = dir.path().join("saved");
        let result = receiver
            .accept(
                PendingDownload::at_path(&output).unwrap(),
                &DownloadControl::default(),
            )
            .await
            .unwrap();
        assert!(result.receipt_acknowledged);
        assert_eq!(fs::read(output).unwrap(), bytes);
        assert_eq!(share.wait_closed().await.unwrap().delivered, 1);
        receiver.close().await;
        share.shutdown().await.unwrap();
        drop(next_server);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn empty_file_saves_and_a_mutated_source_closes_the_share() {
    time::timeout(LIMIT, async {
        let dir = tempfile::tempdir().unwrap();
        let original = dir.path().join("source");
        let share = make_share(&original, &[], 1).await;
        let mut receiver = Receiver::new(share.invite().await.unwrap(), Network::Direct)
            .await
            .unwrap();
        approve(&share, &mut receiver).await;
        let output = dir.path().join("empty");
        let saved = receiver
            .accept(
                PendingDownload::at_path(&output).unwrap(),
                &DownloadControl::default(),
            )
            .await
            .unwrap();
        assert_eq!(saved.size, 0);
        assert!(saved.receipt_acknowledged);
        assert_eq!(output.metadata().unwrap().len(), 0);
        assert_eq!(share.wait_closed().await.unwrap().delivered, 1);
        receiver.close().await;
        share.shutdown().await.unwrap();

        let share = make_share(&original, &fixture(CHUNK_BYTES + 1), 1).await;
        let mut receiver = Receiver::new(share.invite().await.unwrap(), Network::Direct)
            .await
            .unwrap();
        approve(&share, &mut receiver).await;
        fs::write(&original, b"changed").unwrap();
        let output = dir.path().join("changed");
        let result = receiver
            .accept(
                PendingDownload::at_path(&output).unwrap(),
                &DownloadControl::default(),
            )
            .await;
        assert!(matches!(result, Err(Error::SourceChanged)), "{result:?}");
        assert!(!output.exists());
        assert_eq!(
            share.wait_closed().await.unwrap().closed,
            Some(CloseReason::SourceChanged)
        );
        assert_no_partials(dir.path());
        receiver.close().await;
        share.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}

#[test]
fn oversized_source_and_concurrent_destination_creation_are_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let oversized = tempfile::tempfile().unwrap();
    oversized.set_len(MAX_FILE_BYTES + 1).unwrap();
    assert!(matches!(
        Source::index(oversized, "large".to_owned()),
        Err(Error::FileTooLarge)
    ));
    let output = dir.path().join("occupied");
    let pending = PendingDownload::at_path(&output).unwrap();
    fs::write(&output, b"other file").unwrap();
    assert!(pending.publish().is_err());
    assert_eq!(fs::read(output).unwrap(), b"other file");
    assert_no_partials(dir.path());
}

struct SimulatedSender {
    endpoint: Endpoint,
    invite: Invite,
    offer: FileOffer,
    manifest: Vec<u8>,
    bytes: Vec<u8>,
}

impl SimulatedSender {
    async fn new() -> Self {
        let endpoint = transport::bind(Network::Direct, true).await.unwrap();
        let route = transport::route(&endpoint, Network::Direct).await.unwrap();
        let invite = Invite {
            share: [10; 16],
            secret: [20; 32],
            sender_id: endpoint.id(),
            route,
        };
        let bytes = fixture(CHUNK_BYTES * 2 + 17);
        let offer = FileOffer {
            name: "original.bin".to_owned(),
            size: bytes.len() as u64,
            sha256: Sha256::digest(&bytes).into(),
        };
        let mut manifest = vec![DATA_VERSION];
        for chunk in bytes.chunks(CHUNK_BYTES) {
            manifest.extend_from_slice(&Sha256::digest(chunk));
        }
        Self {
            endpoint,
            invite,
            offer,
            manifest,
            bytes,
        }
    }

    async fn command(&self) -> (Exchange, Command) {
        let incoming = self.endpoint.accept().await.unwrap();
        let link = Link(incoming.await.unwrap());
        let (send, mut recv) = link.0.accept_bi().await.unwrap();
        let request: Request = wire::read_frame(&mut recv, CONTROL_TIMEOUT).await.unwrap();
        assert_eq!(request.share, self.invite.share);
        (Exchange { link, send, recv }, request.command)
    }

    async fn join(&self) {
        let (mut call, command) = self.command().await;
        assert!(matches!(command, Command::Join { .. }));
        wire::write_frame(&mut call.send, &Reply::Approved(self.offer.clone()))
            .await
            .unwrap();
        wire::finish(&mut call.send).unwrap();
        let _ = call.send.stopped().await;
        call.link.0.closed().await;
    }

    async fn payload(&self, offset: u64, restart: bool) -> (Exchange, SendStream) {
        let (mut call, command) = self.command().await;
        assert!(
            matches!(command, Command::Start { offset: got, restart: flag }
            if got == offset && flag == restart)
        );
        wire::write_frame(
            &mut call.send,
            &Reply::Transfer {
                offer: self.offer.clone(),
                offset,
            },
        )
        .await
        .unwrap();
        let mut data = call.link.0.open_uni().await.unwrap();
        wire::write_payload(&mut data, &self.manifest, CONTROL_TIMEOUT)
            .await
            .unwrap();
        (call, data)
    }

    async fn send_remaining_bytes(
        &self,
        call: &mut Exchange,
        data: &mut SendStream,
        offset: usize,
    ) {
        if offset == self.bytes.len() {
            wire::expect_eof(&mut call.recv).await.unwrap();
            return;
        }
        wire::write_payload(data, &self.bytes[offset..], CONTROL_TIMEOUT)
            .await
            .unwrap();
        let ack: u64 = wire::read_frame(&mut call.recv, CONTROL_TIMEOUT)
            .await
            .unwrap();
        assert_eq!(ack, self.offer.size);
    }

    async fn finish_payload(&self, mut call: Exchange, mut data: SendStream, offset: usize) {
        self.send_remaining_bytes(&mut call, &mut data, offset)
            .await;
        wire::finish(&mut data).unwrap();
        wire::write_frame(&mut call.send, &[42u8; 32])
            .await
            .unwrap();
        wire::finish(&mut call.send).unwrap();
        call.link.0.closed().await;
    }

    async fn receipt(&self, drop_final_reply: bool) {
        let (mut call, command) = self.command().await;
        assert!(matches!(command, Command::Saved(token) if token == [42; 32]));
        wire::write_frame(&mut call.send, &Reply::Saved)
            .await
            .unwrap();
        let mut seen = [0];
        wire::read_payload(&mut call.recv, &mut seen).await.unwrap();
        assert_eq!(seen, [1]);
        wire::expect_eof(&mut call.recv).await.unwrap();
        if drop_final_reply {
            call.link.0.close(27u32.into(), b"");
            return;
        }
        wire::write_frame(&mut call.send, &Reply::Saved)
            .await
            .unwrap();
        wire::finish(&mut call.send).unwrap();
        call.link.0.closed().await;
    }

    async fn interrupt_inside_chunk(&self, mut progress: watch::Receiver<DownloadProgress>) {
        let (call, mut data) = self.payload(0, true).await;
        wire::write_payload(&mut data, &self.bytes[..CHUNK_BYTES + 111], CONTROL_TIMEOUT)
            .await
            .unwrap();
        progress
            .wait_for(|status| {
                matches!(status, DownloadProgress::Receiving { verified_bytes, .. }
            if *verified_bytes == CHUNK_BYTES as u64)
            })
            .await
            .unwrap();
        call.link.0.close(27u32.into(), b"");
    }

    async fn expect_cancellation(&self) {
        let (mut call, command) = self.command().await;
        assert!(matches!(command, Command::Cancel));
        wire::write_frame(&mut call.send, &Reply::Cancelled)
            .await
            .unwrap();
        wire::finish(&mut call.send).unwrap();
        call.link.0.closed().await;
    }
}

fn assert_no_partials(dir: &Path) {
    assert!(fs::read_dir(dir).unwrap().all(|entry| {
        !entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .ends_with(".part")
    }));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mid_chunk_drop_resumes_and_lost_final_receipt_reply_replays() {
    time::timeout(LIMIT, async {
        let dir = tempfile::tempdir().unwrap();
        let server = SimulatedSender::new().await;
        let expected = server.bytes.clone();
        let mut receiver = Receiver::new(server.invite.clone(), Network::Direct)
            .await
            .unwrap();
        let control = DownloadControl::default();
        let progress = control.subscribe();
        let worker = tokio::spawn(async move {
            server.join().await;
            server.interrupt_inside_chunk(progress).await;
            let (mut call, mut data) = server.payload(CHUNK_BYTES as u64, false).await;
            server
                .send_remaining_bytes(&mut call, &mut data, CHUNK_BYTES)
                .await;
            call.link.0.close(27u32.into(), b"");
            let (call, data) = server.payload(server.offer.size, false).await;
            server.finish_payload(call, data, server.bytes.len()).await;
            server.receipt(true).await;
            server.receipt(false).await;
        });
        receiver.request_join("Receiver").await.unwrap();
        let output = dir.path().join("saved");
        let saved = receiver
            .accept(PendingDownload::at_path(&output).unwrap(), &control)
            .await
            .unwrap();
        assert!(!saved.receipt_acknowledged);
        assert!(receiver.retry_receipt().await.unwrap().receipt_acknowledged);
        assert_eq!(fs::read(output).unwrap(), expected);
        assert_no_partials(dir.path());
        worker.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_receipt_can_be_retried_before_the_sender_closes_the_share() {
    time::timeout(LIMIT, async {
        let dir = tempfile::tempdir().unwrap();
        let bytes = fixture(17);
        let share = make_share(&dir.path().join("source"), &bytes, 1).await;
        let mut receiver = Receiver::new(share.invite().await.unwrap(), Network::Direct)
            .await
            .unwrap();
        approve(&share, &mut receiver).await;
        let output = dir.path().join("saved");
        let offer = receiver.offer.clone().unwrap();
        let mut pending = PendingDownload::at_path(&output).unwrap();
        let completed = receiver
            .download(&mut pending, &offer, &DownloadControl::default())
            .await
            .unwrap();
        pending.verify(&offer, || Ok(())).await.unwrap();
        pending.publish().unwrap();
        drop(completed.link);

        let mut exchange = receiver
            .exchange(Command::Saved(completed.receipt), true)
            .await
            .unwrap();
        let reply: Reply = wire::read_frame(&mut exchange.recv, CONTROL_TIMEOUT)
            .await
            .unwrap();
        assert!(matches!(reply, Reply::Saved));
        wire::write_payload(&mut exchange.send, &[1], CONTROL_TIMEOUT)
            .await
            .unwrap();
        wire::finish(&mut exchange.send).unwrap();
        let reply: Reply = wire::read_frame(&mut exchange.recv, CONTROL_TIMEOUT)
            .await
            .unwrap();
        assert!(matches!(reply, Reply::Saved));
        wire::expect_eof(&mut exchange.recv).await.unwrap();
        // The connection goes away before the receiver confirms the final reply.
        drop(exchange);

        assert!(
            time::timeout(Duration::from_millis(600), share.wait_closed())
                .await
                .is_err()
        );
        assert_eq!(share.snapshot().delivered, 1);
        receiver.send_receipt(completed.receipt).await.unwrap();
        let closed = share.wait_closed().await.unwrap();
        assert_eq!(closed.closed, Some(CloseReason::Completed));
        assert_eq!(closed.delivered, 1);
        assert_eq!(fs::read(output).unwrap(), bytes);
        receiver.close().await;
        share.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reconnect_without_verified_progress_still_expires() {
    time::timeout(LIMIT, async {
        let dir = tempfile::tempdir().unwrap();
        let server = SimulatedSender::new().await;
        let mut receiver = Receiver::new(server.invite.clone(), Network::Direct)
            .await
            .unwrap();
        receiver.resume_window = Duration::from_secs(2);
        let control = DownloadControl::default();
        let mut progress = control.subscribe();
        let worker = tokio::spawn(async move {
            server.join().await;
            server.interrupt_inside_chunk(progress.clone()).await;
            let offset = CHUNK_BYTES as u64;
            let (call, _data) = server.payload(offset, false).await;
            progress
                .wait_for(|status| matches!(status, DownloadProgress::Receiving { verified_bytes, .. } if *verified_bytes == offset))
                .await
                .unwrap();
            call.link.0.close(27u32.into(), b"");
            let (call, _data) = server.payload(offset, false).await;
            call.link.0.closed().await;
        });
        receiver.request_join("Receiver").await.unwrap();
        let output = dir.path().join("saved");
        let result = time::timeout(
            Duration::from_secs(5),
            receiver.accept(PendingDownload::at_path(&output).unwrap(), &control),
        )
        .await
        .unwrap();
        assert!(matches!(result, Err(Error::ResumeExpired)));
        assert!(!output.exists());
        assert_no_partials(dir.path());
        worker.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancellation_before_publication_discards_the_pending_file() {
    time::timeout(LIMIT, async {
        let dir = tempfile::tempdir().unwrap();
        let server = SimulatedSender::new().await;
        let mut receiver = Receiver::new(server.invite.clone(), Network::Direct)
            .await
            .unwrap();
        let control = DownloadControl::default();
        let mut progress = control.subscribe();
        let worker = tokio::spawn(async move {
            server.join().await;
            let (call, data) = server.payload(0, true).await;
            server.finish_payload(call, data, 0).await;
            server.expect_cancellation().await;
        });
        receiver.request_join("Receiver").await.unwrap();
        let output = dir.path().join("saved");
        let cancel = async {
            progress
                .wait_for(|status| matches!(status, DownloadProgress::Verifying))
                .await
                .unwrap();
            control.cancel();
        };
        let ((), result) = tokio::join!(
            biased;
            cancel,
            receiver.accept(PendingDownload::at_path(&output).unwrap(), &control),
        );
        assert!(matches!(result, Err(Error::Cancelled)));
        assert!(!output.exists());
        assert_no_partials(dir.path());
        worker.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_expired_partial_is_removed_and_the_device_restarts_at_zero() {
    time::timeout(LIMIT, async {
        let dir = tempfile::tempdir().unwrap();
        let server = SimulatedSender::new().await;
        let expected = server.bytes.clone();
        let mut receiver = Receiver::new(server.invite.clone(), Network::Direct)
            .await
            .unwrap();
        receiver.resume_window = Duration::from_millis(100);
        let control = DownloadControl::default();
        let progress = control.subscribe();
        let worker = tokio::spawn(async move {
            server.join().await;
            server.interrupt_inside_chunk(progress).await;
            let (call, data) = server.payload(0, true).await;
            server.finish_payload(call, data, 0).await;
            server.receipt(false).await;
        });
        receiver.request_join("Receiver").await.unwrap();
        let output = dir.path().join("saved");
        assert!(matches!(
            receiver
                .accept(PendingDownload::at_path(&output).unwrap(), &control)
                .await,
            Err(Error::ResumeExpired)
        ));
        assert!(!output.exists());
        assert_no_partials(dir.path());
        receiver
            .accept(
                PendingDownload::at_path(&output).unwrap(),
                &DownloadControl::default(),
            )
            .await
            .unwrap();
        assert_eq!(fs::read(output).unwrap(), expected);
        assert_no_partials(dir.path());
        worker.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancellation_during_reconnect_removes_the_partial() {
    time::timeout(LIMIT, async {
        let dir = tempfile::tempdir().unwrap();
        let server = SimulatedSender::new().await;
        let mut receiver = Receiver::new(server.invite.clone(), Network::Direct)
            .await
            .unwrap();
        let control = DownloadControl::default();
        let progress = control.subscribe();
        let worker = tokio::spawn(async move {
            server.join().await;
            server.interrupt_inside_chunk(progress).await;
            server.expect_cancellation().await;
        });
        receiver.request_join("Receiver").await.unwrap();
        let output = dir.path().join("saved");
        let mut progress = control.subscribe();
        let cancel = async {
            progress
                .wait_for(|status| matches!(status, DownloadProgress::Reconnecting { .. }))
                .await
                .unwrap();
            control.cancel();
        };
        let (result, ()) = tokio::join!(
            receiver.accept(PendingDownload::at_path(&output).unwrap(), &control),
            cancel
        );
        assert!(matches!(result, Err(Error::Cancelled)));
        assert!(!output.exists());
        assert_no_partials(dir.path());
        worker.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_corrupt_chunk_never_becomes_a_saved_file() {
    time::timeout(LIMIT, async {
        let dir = tempfile::tempdir().unwrap();
        let server = SimulatedSender::new().await;
        let mut receiver = Receiver::new(server.invite.clone(), Network::Direct)
            .await
            .unwrap();
        let worker = tokio::spawn(async move {
            server.join().await;
            let (call, mut data) = server.payload(0, true).await;
            let mut corrupt = server.bytes[..CHUNK_BYTES].to_vec();
            corrupt[1] ^= 1;
            wire::write_payload(&mut data, &corrupt, CONTROL_TIMEOUT)
                .await
                .unwrap();
            call.link.0.closed().await;
            server.expect_cancellation().await;
        });
        receiver.request_join("Receiver").await.unwrap();
        let output = dir.path().join("saved");
        assert!(matches!(
            receiver
                .accept(
                    PendingDownload::at_path(&output).unwrap(),
                    &DownloadControl::default()
                )
                .await,
            Err(Error::Integrity)
        ));
        assert!(!output.exists());
        assert_no_partials(dir.path());
        worker.await.unwrap();
    })
    .await
    .unwrap();
}
