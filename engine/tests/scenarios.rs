//! Independent end-to-end scenarios written against the public `filetransfer_core`
//! API. These do not reuse the crate's inline unit tests or their helpers.

use std::{
    fs,
    path::Path,
    time::{Duration, Instant},
};

use filetransfer_core::{
    CloseReason, DownloadControl, Error, FileOffer, Invite, JoinStatus, Network, PendingDownload,
    Receiver, Refusal, Share,
};
use sha2::{Digest, Sha256};

fn fixture(size: usize) -> Vec<u8> {
    (0..size)
        .map(|index| ((index.wrapping_mul(31).wrapping_add(7)) % 251) as u8)
        .collect()
}

async fn share_for(path: &Path, bytes: &[u8], limit: u8) -> Share {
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

async fn invite(share: &Share) -> Invite {
    share.invite().await.unwrap().encode().unwrap().parse().unwrap()
}

async fn join(_share: &Share, receiver: &mut Receiver) -> u32 {
    match receiver.request_join("Receiver").await.unwrap() {
        JoinStatus::Pending { code } => code,
        other => panic!("expected a pending join, got {other:?}"),
    }
}

async fn approve(share: &Share, receiver: &mut Receiver) -> FileOffer {
    let code = join(share, receiver).await;
    share.approve(code).await.unwrap();
    match receiver.status().await.unwrap() {
        JoinStatus::Approved(offer) => offer,
        other => panic!("expected approval, got {other:?}"),
    }
}

fn no_partials(dir: &Path) -> bool {
    fs::read_dir(dir).unwrap().all(|entry| {
        !entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .ends_with(".part")
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_recipients_save_sequentially_and_the_share_completes() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let dir = tempfile::tempdir().unwrap();
        let bytes = fixture(2 * 1024 * 1024 + 37);
        let share = share_for(&dir.path().join("source"), &bytes, 2).await;
        let invite = invite(&share).await;

        for index in 0..2 {
            let mut receiver = Receiver::new(invite.clone(), Network::Direct).await.unwrap();
            let offer = approve(&share, &mut receiver).await;
            assert_eq!(offer.size, bytes.len() as u64);
            let output = dir.path().join(format!("saved-{index}"));
            let saved = receiver
                .accept(
                    PendingDownload::at_path(&output).unwrap(),
                    &DownloadControl::default(),
                )
                .await
                .unwrap();
            assert!(saved.receipt_acknowledged);
            assert_eq!(saved.size, bytes.len() as u64);
            assert_eq!(fs::read(&output).unwrap(), bytes);
            receiver.close().await;
        }

        let closed = share.wait_closed().await.unwrap();
        assert_eq!(closed.closed, Some(CloseReason::Completed));
        assert_eq!(closed.delivered, 2);
        share.shutdown().await.unwrap();
        assert!(no_partials(dir.path()));
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_recipients_transfer_at_the_same_time() {
    tokio::time::timeout(Duration::from_secs(90), async {
        let dir = tempfile::tempdir().unwrap();
        let bytes = fixture(1024 * 1024 + 211);
        let share = share_for(&dir.path().join("source"), &bytes, 2).await;
        let invite = invite(&share).await;

        let mut receivers = Vec::new();
        for _ in 0..2 {
            let mut receiver = Receiver::new(invite.clone(), Network::Direct).await.unwrap();
            approve(&share, &mut receiver).await;
            receivers.push(receiver);
        }

        let mut workers = tokio::task::JoinSet::new();
        for (index, mut receiver) in receivers.into_iter().enumerate() {
            let output = dir.path().join(format!("saved-{index}"));
            workers.spawn(async move {
                let saved = receiver
                    .accept(
                        PendingDownload::at_path(&output).unwrap(),
                        &DownloadControl::default(),
                    )
                    .await
                    .unwrap();
                receiver.close().await;
                assert!(saved.receipt_acknowledged);
                output
            });
        }

        let mut outputs = Vec::new();
        while let Some(result) = workers.join_next().await {
            outputs.push(result.unwrap());
        }
        for output in outputs {
            assert_eq!(fs::read(output).unwrap(), bytes);
        }

        let closed = share.wait_closed().await.unwrap();
        assert_eq!(closed.delivered, 2);
        assert_eq!(closed.closed, Some(CloseReason::Completed));
        share.shutdown().await.unwrap();
        assert!(no_partials(dir.path()));
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_declined_join_is_reported_and_does_not_use_a_slot() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let dir = tempfile::tempdir().unwrap();
        let bytes = fixture(64 * 1024 + 9);
        let share = share_for(&dir.path().join("source"), &bytes, 1).await;
        let invite = invite(&share).await;

        let mut declined = Receiver::new(invite.clone(), Network::Direct).await.unwrap();
        let code = join(&share, &mut declined).await;
        share.decline(code).await.unwrap();
        match declined.status().await {
            Err(Error::Refused(Refusal::Declined)) => {}
            other => panic!("expected a declined join, got {other:?}"),
        }

        // The single slot is still free because a declined request is not a recipient.
        let mut accepted = Receiver::new(invite.clone(), Network::Direct).await.unwrap();
        let offer = approve(&share, &mut accepted).await;
        assert_eq!(offer.size, bytes.len() as u64);
        let output = dir.path().join("saved");
        let saved = accepted
            .accept(
                PendingDownload::at_path(&output).unwrap(),
                &DownloadControl::default(),
            )
            .await
            .unwrap();
        assert!(saved.receipt_acknowledged);
        assert_eq!(fs::read(&output).unwrap(), bytes);
        accepted.close().await;
        declined.close().await;

        let closed = share.wait_closed().await.unwrap();
        assert_eq!(closed.delivered, 1);
        assert_eq!(closed.closed, Some(CloseReason::Completed));
        share.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn approving_an_unknown_code_is_rejected() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let dir = tempfile::tempdir().unwrap();
        let bytes = fixture(4096);
        let share = share_for(&dir.path().join("source"), &bytes, 1).await;
        let invite = invite(&share).await;
        let mut receiver = Receiver::new(invite, Network::Direct).await.unwrap();
        let code = join(&share, &mut receiver).await;

        let wrong = (code + 1) % 1_000_000;
        assert!(matches!(
            share.approve(wrong).await,
            Err(Error::UnknownRequest)
        ));
        share.approve(code).await.unwrap();
        assert!(matches!(
            receiver.status().await.unwrap(),
            JoinStatus::Approved(_)
        ));

        receiver.cancel().await.unwrap();
        receiver.close().await;
        share.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn display_name_validation_rejects_bad_names() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let dir = tempfile::tempdir().unwrap();
        let share = share_for(&dir.path().join("source"), b"abc", 1).await;
        let invite = invite(&share).await;
        let mut receiver = Receiver::new(invite, Network::Direct).await.unwrap();

        let long = "x".repeat(65);
        for bad in ["", "   ", long.as_str(), "bad\nname", "tab\tname"] {
            assert!(
                matches!(receiver.request_join(bad).await, Err(Error::InvalidDisplayName)),
                "name {bad:?} should be rejected"
            );
        }

        assert!(matches!(
            receiver.request_join("Good Name").await.unwrap(),
            JoinStatus::Pending { .. }
        ));
        receiver.cancel().await.unwrap();
        receiver.close().await;
        share.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn share_rejects_invalid_limits_and_file_names() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("source");
    fs::write(&path, b"abc").unwrap();

    for limit in [0u8, 6] {
        let error = Share::open(
            fs::File::open(&path).unwrap(),
            "ok.bin".to_owned(),
            limit,
            Network::Direct,
        )
        .await
        .err()
        .unwrap();
        assert!(
            matches!(error, Error::InvalidLimit),
            "limit {limit}: {error:?}"
        );
    }

    for name in ["", ".", "..", "a/b", "a\\b", "bad\nname"] {
        let error = Share::open(
            fs::File::open(&path).unwrap(),
            name.to_owned(),
            1,
            Network::Direct,
        )
        .await
        .err()
        .unwrap();
        assert!(
            matches!(error, Error::InvalidFileName),
            "name {name:?}: {error:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_file_offer_matches_the_source_digest() {
    let dir = tempfile::tempdir().unwrap();
    let bytes = fixture(123_457);
    let share = share_for(&dir.path().join("source"), &bytes, 1).await;

    let offer: FileOffer = share.file().await.unwrap();
    assert_eq!(offer.name, "original.bin");
    assert_eq!(offer.size, bytes.len() as u64);
    let expected: [u8; 32] = Sha256::digest(&bytes).into();
    assert_eq!(offer.sha256, expected);

    share.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_direct_invite_needs_the_direct_network() {
    let dir = tempfile::tempdir().unwrap();
    let share = share_for(&dir.path().join("source"), b"hello world", 1).await;
    let invite = share.invite().await.unwrap();

    assert!(matches!(
        Receiver::new(invite, Network::PublicRelays).await,
        Err(Error::InvalidInvite)
    ));
    share.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_existing_destination_is_never_overwritten() {
    let dir = tempfile::tempdir().unwrap();
    let output = dir.path().join("existing.bin");
    fs::write(&output, b"keep me").unwrap();

    assert!(PendingDownload::at_path(&output).is_err());
    assert_eq!(fs::read(&output).unwrap(), b"keep me");
    assert!(no_partials(dir.path()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_file_smaller_than_one_chunk_transfers() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let dir = tempfile::tempdir().unwrap();
        let bytes = fixture(17);
        let share = share_for(&dir.path().join("source"), &bytes, 1).await;
        let invite = invite(&share).await;
        let mut receiver = Receiver::new(invite, Network::Direct).await.unwrap();
        let offer = approve(&share, &mut receiver).await;
        assert_eq!(offer.size, 17);

        let output = dir.path().join("saved");
        let saved = receiver
            .accept(
                PendingDownload::at_path(&output).unwrap(),
                &DownloadControl::default(),
            )
            .await
            .unwrap();
        assert!(saved.receipt_acknowledged);
        assert_eq!(fs::read(&output).unwrap(), bytes);
        receiver.close().await;

        assert_eq!(share.wait_closed().await.unwrap().delivered, 1);
        share.shutdown().await.unwrap();
        assert!(no_partials(dir.path()));
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fifty_mebibyte_transfer_completes_and_reports_its_time() {
    tokio::time::timeout(Duration::from_secs(180), async {
        const SIZE: usize = 50 * 1024 * 1024;
        let dir = tempfile::tempdir().unwrap();
        let bytes = fixture(SIZE);
        let source = dir.path().join("source");
        fs::write(&source, &bytes).unwrap();

        let index_start = Instant::now();
        let share = Share::open(
            fs::File::open(&source).unwrap(),
            "fifty.bin".to_owned(),
            1,
            Network::Direct,
        )
        .await
        .unwrap();
        let index_time = index_start.elapsed();

        let invite = invite(&share).await;
        let mut receiver = Receiver::new(invite, Network::Direct).await.unwrap();
        let offer = approve(&share, &mut receiver).await;
        assert_eq!(offer.size, SIZE as u64);

        let output = dir.path().join("saved");
        let transfer_start = Instant::now();
        let saved = receiver
            .accept(
                PendingDownload::at_path(&output).unwrap(),
                &DownloadControl::default(),
            )
            .await
            .unwrap();
        let transfer_time = transfer_start.elapsed();

        assert!(saved.receipt_acknowledged);
        assert_eq!(saved.size, SIZE as u64);
        assert_eq!(fs::read(&output).unwrap(), bytes);
        receiver.close().await;

        let closed = share.wait_closed().await.unwrap();
        assert_eq!(closed.delivered, 1);
        assert_eq!(closed.closed, Some(CloseReason::Completed));
        share.shutdown().await.unwrap();
        assert!(no_partials(dir.path()));

        let mebibytes = SIZE as f64 / (1024.0 * 1024.0);
        let seconds = transfer_time.as_secs_f64();
        eprintln!("50 MiB indexing time: {index_time:?}");
        eprintln!(
            "50 MiB transfer time: {transfer_time:?} ({:.1} MiB/s)",
            mebibytes / seconds
        );
    })
    .await
    .unwrap();
}
