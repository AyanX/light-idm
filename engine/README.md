# FileTransfer Rust engine

The library runs a live writer-to-receiver transfer over mutually authenticated iroh QUIC connections. It indexes the selected original, serves only approved endpoints, and publishes each receiver's single partial file after verifying the bytes on disk. Session state and receipts live in memory. Public development relays forward encrypted traffic.

## Run locally

With rustup installed, run these commands from this directory. The toolchain and dependency versions are pinned.

```sh
cargo test --locked
cargo build --locked --release
```

The project-specific Rust installation on this development host is under `~/.local/share/filetransfer-rust`. To use it in the current terminal, run the following before the Cargo commands.

```sh
export RUSTUP_HOME="$HOME/.local/share/filetransfer-rust/rustup"
export CARGO_HOME="$HOME/.local/share/filetransfer-rust/cargo"
export PATH="$CARGO_HOME/bin:$PATH"
```

In two terminals on the same host or LAN, run the sender and receiver.

```sh
./target/release/filetransfer send --direct /path/to/original.mp4 2
./target/release/filetransfer receive --direct /path/to/saved.mp4
```

Paste the sender's invite at the receiver prompt and enter a display name. Compare the six-digit code in both terminals. Enter `approve CODE` on the sender, then `y` on the receiver. The destination must be a new path. Use `status` to see verified receiver progress and `cancel` to close the share.

Omit `--direct` on both sides to use iroh's public relay network. New and refreshed invites use the sender's currently connected relay. A receiver can reach the same authenticated sender through another configured relay after the sender switches relays. Share the invite privately. Its token is printed for interactive use and should be treated as a secret.

## Short join codes

Run a code directory on a machine that can reach the iroh relays. On first start, the command creates a private identity file and prints the directory's public endpoint ID. Reuse the same key file to keep the ID stable across restarts.

```sh
./target/release/filetransfer directory /path/to/directory.key
```

While the directory runs, export its printed public ID in the shells used by the PC sender, receiver, or Android build.

```sh
export ATRANSFER_CODE_DIRECTORY=PASTE_PRINTED_ID_HERE
```

In Internet mode the sender prints a short code beside the full invite. The receiver accepts either form. The directory keeps live invite metadata in memory for up to 15 minutes. Refreshing or closing a room retires its code when the directory is reachable. The sender's existing approval and recipient limit apply to every join. File data uses the encrypted connection between sender and receiver.

The Light IDM Android build uses the HTTP downloader for direct file downloads. [Android installation and engine details](../README.md)

## Use the library

- `Share::open` takes an owned source file, display name, and recipient limit. Subscribe to its waiting-room and transfer state. Approved endpoints keep their slots across invite refreshes and connection drops.
- `Receiver::new` creates an in-memory receiver identity. Call `request_join` and `status` before asking the user to accept. Pass a private destination and a `DownloadControl` to `accept`.
- The receiver reconnects from its last verified offset for up to 30 minutes. An attempt that produces no new verified bytes keeps the original deadline. Verified progress gives the next interruption a fresh window. After expiry, start a new pending file on the same `Receiver`.
- `PendingDownload::at_path` supplies the host publication implementation. `PendingDownload::new` accepts an owned read-write file and a publication callback for a platform pending item. On Linux and Android the engine's deadlines use the suspend-aware boot clock.
- The sender counts a saved-file receipt once. The receiver retains the receipt for retry until it reads the final reply. A share with all slots used and all transfers finished closes after receivers confirm their final replies, or after up to 30 minutes for any missing confirmation. Earlier receivers can record a save and rely on that timeout for closure. The verified local file belongs to the receiver as soon as publication commits.

Verification checks for cancellation between chunks and before flushing. The receiver checks local cancellation and any reported sender cancellation or source failure immediately before publishing. A local cancel that arrives after publication begins leaves the committed file in place. The engine closes the pending writer before its publication or discard callback. Use `Share::shutdown` to wait for the endpoint to close and the source file to be released. A blocking storage operation already in progress can delay release until it returns.

The host CLI removes its temporary file on ordinary cancellation and handled errors. A forced process kill can leave a `.filetransfer-*.part` file beside the chosen destination. Resume and receipt replay require the original live process. Android storage reconciliation, background execution, and network consent belong to the later platform layer.
