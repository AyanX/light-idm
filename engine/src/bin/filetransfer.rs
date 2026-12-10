use std::{
    ffi::OsString,
    fs::{self, File, OpenOptions},
    io::{self, BufRead, Write},
    path::{Path, PathBuf},
    process::ExitCode,
    time::Duration,
};

use filetransfer_core::{
    CodeDirectory, DownloadControl, DownloadProgress, Error, Invite, JoinStatus, Network,
    PendingDownload, Receiver, Share,
};
use tokio::{signal, sync::mpsc, time};

const USAGE: &str = "Usage: filetransfer send [--direct] FILE LIMIT
       filetransfer receive [--direct] OUTPUT
       filetransfer directory KEY_FILE";

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> ExitCode {
    #[cfg(target_os = "android")]
    configure_android_panic_hook();

    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(target_os = "android")]
fn configure_android_panic_hook() {
    let report = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let caught_probe = info.location().is_some_and(|location| {
            is_termux_context_probe(location.file(), info.payload_as_str())
        });
        if !caught_probe {
            report(info);
        }
    }));
}

#[cfg(any(target_os = "android", test))]
fn is_termux_context_probe(file: &str, message: Option<&str>) -> bool {
    // netdev and n0-dns-resolver catch this probe and use their fallbacks in Termux.
    message == Some("android context was not initialized")
        && std::path::Path::new(file).ends_with("ndk-context-0.1.1/src/lib.rs")
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args_os().skip(1);
    let command = args.next().ok_or(USAGE)?;
    let mut path = args.next().ok_or(USAGE)?;
    let network = if path == "--direct" {
        path = args.next().ok_or(USAGE)?;
        Network::Direct
    } else {
        Network::PublicRelays
    };
    let rest: Vec<_> = args.collect();
    let directory = std::env::var("ATRANSFER_CODE_DIRECTORY")
        .ok()
        .filter(|id| !id.is_empty() && network == Network::PublicRelays);
    match (command.to_str(), rest.as_slice()) {
        (Some("send"), [limit]) => {
            send(
                path.into(),
                read_limit(limit)?,
                network,
                directory.as_deref(),
                input(),
            )
            .await
        }
        (Some("receive"), []) => receive(path.into(), network, directory.as_deref(), input()).await,
        (Some("directory"), []) if network == Network::PublicRelays => {
            run_directory(&PathBuf::from(path)).await
        }
        _ => Err(USAGE.into()),
    }
}

async fn run_directory(path: &Path) -> Result<(), Box<dyn std::error::Error>> {
    let key = match fs::read(path) {
        Ok(bytes) => bytes
            .try_into()
            .map_err(|_| "The directory key file must contain 32 bytes.")?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            let mut key = [0; 32];
            getrandom::fill(&mut key).map_err(|_| Error::Entropy)?;
            let mut options = OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            let mut file = options.open(path)?;
            file.write_all(&key)?;
            file.sync_all()?;
            key
        }
        Err(error) => return Err(error.into()),
    };
    let directory = CodeDirectory::bind(key).await?;
    println!("Code directory {}", directory.id());
    tokio::select! {
        _ = directory.run() => {}
        result = signal::ctrl_c() => result?,
    }
    Ok(())
}

fn read_limit(limit: &OsString) -> Result<u8, Error> {
    limit
        .to_str()
        .and_then(|text| text.parse().ok())
        .filter(|&value| (1..=5).contains(&value))
        .ok_or(Error::InvalidLimit)
}

fn input() -> mpsc::Receiver<String> {
    let (send, receive) = mpsc::channel(8);
    // A pending terminal read must not delay shutdown after a completed share.
    std::thread::spawn(move || {
        for line in io::stdin().lock().lines() {
            let Ok(line) = line else { break };
            if send.blocking_send(line).is_err() {
                break;
            }
        }
    });
    receive
}

async fn ask(input: &mut mpsc::Receiver<String>, prompt: &str) -> Option<String> {
    println!("{prompt}");
    tokio::select! {
        line = input.recv() => line,
        _ = signal::ctrl_c() => None,
    }
}

async fn send(
    path: PathBuf,
    limit: u8,
    network: Network,
    directory: Option<&str>,
    mut input: mpsc::Receiver<String>,
) -> Result<(), Box<dyn std::error::Error>> {
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or(Error::InvalidFileName)?
        .to_owned();
    if !path.metadata()?.is_file() {
        return Err(Error::InvalidSource.into());
    }
    let share = Share::open(File::open(&path)?, name, limit, network).await?;
    print_invite(&share, directory, false).await?;
    println!("Enter approve CODE, decline CODE, refresh, status, or cancel.");
    let mut updates = share.subscribe();
    let mut shown = Vec::new();
    loop {
        tokio::select! {
            changed = updates.changed() => {
                changed?;
                let snapshot = updates.borrow_and_update().clone();
                if let Some(reason) = snapshot.closed {
                    share.shutdown().await?;
                    println!("Share closed ({reason:?}). Saved by {} receiver(s).", snapshot.delivered);
                    return Ok(());
                }
                for request in &snapshot.pending {
                    if !shown.contains(&request.code) {
                        println!("Join request {} {:06}", request.name, request.code);
                    }
                }
                shown = snapshot.pending.iter().map(|request| request.code).collect();
            }
            line = input.recv() => {
                if let Some(line) = line {
                    if !sender_command(&share, directory, &line).await {
                        break;
                    }
                } else {
                    break;
                }
            }
            _ = signal::ctrl_c() => break,
        }
    }
    let final_state = share.shutdown().await?;
    println!(
        "Share closed. Saved by {} receiver(s).",
        final_state.delivered
    );
    Ok(())
}

async fn print_invite(share: &Share, directory: Option<&str>, refresh: bool) -> Result<(), Error> {
    let invite = if refresh {
        share.refresh_invite().await?
    } else {
        share.invite().await?
    };
    let token = invite.encode()?;
    println!("Invite {token}");
    if let Some(directory) = directory {
        match share.publish_join_code(directory, &token).await {
            Ok(code) => println!("Join code {code}"),
            Err(_) => eprintln!("Join codes are unavailable. Use the full invite."),
        }
    }
    Ok(())
}

async fn sender_command(share: &Share, directory: Option<&str>, line: &str) -> bool {
    let words: Vec<_> = line.split_whitespace().collect();
    let result = match words.as_slice() {
        ["approve" | "decline", code]
            if code.len() == 6 && code.bytes().all(|ch| ch.is_ascii_digit()) =>
        {
            let code = code.parse().expect("six decimal digits fit in u32");
            if words[0] == "approve" {
                share.approve(code).await
            } else {
                share.decline(code).await
            }
        }
        ["refresh"] => print_invite(share, directory, true).await,
        ["status"] => {
            let snapshot = share.snapshot();
            println!(
                "{}/{} slots used, {} saved.",
                snapshot.recipients.len(),
                snapshot.limit,
                snapshot.delivered
            );
            for entry in &snapshot.recipients {
                println!(
                    "{:06} {:?} {} verified bytes",
                    entry.request.code, entry.stage, entry.verified_bytes
                );
            }
            Ok(())
        }
        ["cancel"] => return false,
        _ => {
            eprintln!("Use approve CODE, decline CODE, refresh, status, or cancel.");
            Ok(())
        }
    };
    if let Err(error) = result {
        eprintln!("{error}");
    }
    true
}

async fn receive(
    path: PathBuf,
    network: Network,
    directory: Option<&str>,
    mut input: mpsc::Receiver<String>,
) -> Result<(), Box<dyn std::error::Error>> {
    let prompt = if directory.is_some() {
        "Enter the invite token or 8-character join code."
    } else {
        "Paste the invite token."
    };
    let token = ask(&mut input, prompt).await.ok_or(Error::Cancelled)?;
    let input_code = directory.filter(|_| !token.trim_start().starts_with("ft1."));
    let invite = input_code
        .is_none()
        .then(|| token.trim().parse::<Invite>())
        .transpose()?;
    let name = ask(&mut input, "Enter your display name.")
        .await
        .ok_or(Error::Cancelled)?;
    let mut receiver = match (invite, input_code) {
        (Some(invite), _) => Receiver::new(invite, network).await?,
        (None, Some(directory)) => Receiver::from_join_code(&token, directory).await?,
        _ => return Err(Error::InvalidInvite.into()),
    };
    drop(token);
    let mut status = receiver.request_join(name.trim()).await?;
    if let JoinStatus::Pending { code } = status {
        println!("Matching code {code:06}");
    }
    let offer = loop {
        if let JoinStatus::Approved(offer) = status {
            break offer;
        }
        tokio::select! {
            result = async {
                time::sleep(Duration::from_millis(500)).await;
                receiver.status().await
            } => status = result?,
            _ = signal::ctrl_c() => {
                let _ = receiver.cancel().await;
                return Ok(());
            }
        }
    };
    println!("Approved. {} ({} bytes)", offer.name, offer.size);
    loop {
        let answer = ask(&mut input, "Accept the download? [y/N]").await;
        if !matches!(
            answer.as_deref().map(str::trim),
            Some("y" | "Y" | "yes" | "Yes")
        ) {
            receiver.cancel().await?;
            receiver.close().await;
            return Ok(());
        }
        let target = match PendingDownload::at_path(path.clone()) {
            Ok(target) => target,
            Err(error) => {
                let _ = receiver.cancel().await;
                return Err(error.into());
            }
        };
        match receive_once(&mut receiver, target).await {
            Ok(()) => {
                receiver.close().await;
                return Ok(());
            }
            Err(Error::ResumeExpired) => {
                println!("The partial expired and was removed. You can restart from zero.");
            }
            Err(error) => return Err(error.into()),
        }
    }
}

async fn receive_once(receiver: &mut Receiver, target: PendingDownload) -> Result<(), Error> {
    let control = DownloadControl::default();
    let mut updates = control.subscribe();
    let saved = {
        let transfer = receiver.accept(target, &control);
        tokio::pin!(transfer);
        let mut paused = false;
        let mut cancelled = false;
        loop {
            tokio::select! {
                saved = &mut transfer => break saved?,
                _ = signal::ctrl_c(), if !cancelled => {
                    control.cancel();
                    cancelled = true;
                }
                Ok(()) = updates.changed() => {
                    match *updates.borrow_and_update() {
                        DownloadProgress::Reconnecting { verified_bytes, .. } if !paused => {
                            println!("Reconnecting at {verified_bytes} verified bytes.");
                            paused = true;
                        }
                        DownloadProgress::Receiving { verified_bytes, .. } if paused => {
                            println!("Resumed at {verified_bytes} verified bytes.");
                            paused = false;
                        }
                        DownloadProgress::Verifying => println!("Verifying the saved bytes."),
                        _ => {}
                    }
                }
            }
        }
    };
    println!("Saved {} verified bytes.", saved.size);
    if !saved.receipt_acknowledged && receiver.retry_receipt().await.is_err() {
        eprintln!("The sender has yet to acknowledge the saved-file receipt.");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::is_termux_context_probe;

    #[test]
    fn filters_only_the_caught_ndk_context_probe() {
        let source = "/cargo/registry/src/ndk-context-0.1.1/src/lib.rs";
        let message = Some("android context was not initialized");

        assert!(is_termux_context_probe(source, message));
        assert!(!is_termux_context_probe("src/bin/filetransfer.rs", message));
        assert!(!is_termux_context_probe(
            source,
            Some("unexpected Android panic")
        ));
        assert!(!is_termux_context_probe(source, None));
    }
}
