# Test a complete FileTransfer transfer

Run the sender and receiver as separate CLI processes on the same machine. The test starts with one input file and passes when the receiver saves an identical file, the sender counts one delivery, and the temporary download file is gone.

## Build the CLI

From the Light IDM repository root, run the following commands.

```sh
cd engine
cargo build --locked --bin filetransfer
```

Open both test terminals in `engine`. Use `--direct` on both processes for a local test. If your shell cannot find Cargo, load the project's Rust installation first. [Local Rust setup](../README.md#run-locally)

## Run the Tkinter test window

From `engine`, run this command on Linux with Tkinter installed. Each window has **Send** and **Receive** tabs and uses the release CLI when available or the debug CLI built above. For two PC instances, run the command in two terminals.

```sh
python3 tests/transfer_gui.py
```

1. In the first window, open **Send**, choose an input file, and click **Start share**. Click **Copy** when the invite appears.
2. In the second window, open **Receive** and click **Paste**. Choose a new save path and click **Join share**.
3. Check that both windows show the same six-digit code. Click **Approve** in the first window and **Accept and save** in the second.

The panels show the verified byte count and the sender's delivery count. Use `cmp` with the input and saved paths to compare the files byte for byte.

Use **Internet** to share across networks. Both devices must be online for the transfer. For a local-only test, choose **Local Wi-Fi** in both windows or add `--direct` to the CLI on the other device.

## Test between a Linux PC and an Android phone

On the PC, run `python3 tests/transfer_gui.py` from `engine` and leave **Connection** set to **Internet**. The phone can use its mobile data or another Wi-Fi network. The Android CLI runs in Termux on a 64-bit ARM phone with Android 7 or later. [Termux from F-Droid](https://f-droid.org/packages/com.termux/)

Copy `engine/target/android-test/filetransfer-android-arm64-termux.zip` from the PC to the phone's Downloads folder. If Termux needs storage access, run `termux-setup-storage` and grant it. If `unzip` is missing, run `pkg install unzip`.

Android mounts shared Downloads with `noexec`. Install the executable in Termux's private `~/bin` directory. The extraction command also replaces a previous copy of the CLI.

```sh
mkdir -p "$HOME/bin" "$HOME/filetransfer-test"
unzip -o "$HOME/storage/downloads/filetransfer-android-arm64-termux.zip" filetransfer -d "$HOME/bin"
chmod +x "$HOME/bin/filetransfer"
"$HOME/bin/filetransfer" receive "$HOME/filetransfer-test/received.mp4"
```

Start a share in the PC window and send its invite to your phone privately. Paste it into Termux and enter a display name. Match the six-digit code, click **Approve** on the PC, then enter `y` in Termux. The download is saved in `~/filetransfer-test`. You can copy `received.mp4` to `~/storage/downloads/` to open it in Android's Files app.

To send from the phone, put a source file in Downloads and run the following command in Termux.

```sh
"$HOME/bin/filetransfer" send "$HOME/storage/downloads/original.mp4" 1
```

Paste the phone's invite into **Receive** on the PC and choose a new destination. After the codes match, enter `approve CODE` on the phone and click **Accept and save** on the PC.

## Send one file

### 1. Start the sender in terminal A

The fixture below contains two different 1 MiB blocks followed by 17 bytes. Its expected size is 2,097,169 bytes.

```sh
filetransfer_case=$(mktemp -d /tmp/filetransfer-test.XXXXXX)
python3 - "$filetransfer_case/input.bin" <<'PY'
from pathlib import Path
import sys

Path(sys.argv[1]).write_bytes(
    b"A" * 1_048_576 + b"B" * 1_048_576 + b"0123456789abcdef\n"
)
PY
sha256sum -- "$filetransfer_case/input.bin" > "$filetransfer_case/input.sha256"
printf 'Test directory %s\n' "$filetransfer_case"
./target/debug/filetransfer send --direct "$filetransfer_case/input.bin" 1
```

The sender prints `Invite` followed by a token. Copy the token and the printed test directory. The final argument `1` gives this share one recipient slot, so a single successful save completes it.

### 2. Start the receiver in terminal B

Replace the example directory with the path printed in terminal A.

```sh
filetransfer_case=/tmp/filetransfer-test.REPLACE_ME
./target/debug/filetransfer receive --direct "$filetransfer_case/saved.bin"
```

1. Paste the invite token at the receiver prompt and enter a display name.
2. Compare the receiver's `Matching code` with the code on the sender's `Join request` line.
3. In terminal A, enter `approve CODE` using the full six-digit code, including any leading zeros.
4. In terminal B, confirm that the offer says `input.bin (2097169 bytes)`. Enter `y` when asked to accept the download.

The receiver should print `Saved 2097169 verified bytes.` The sender should print `Share closed (Completed). Saved by 1 receiver(s).` Both processes should exit successfully.

### 3. Compare the files

After the receiver exits, run this in terminal B.

```sh
sha256sum --check "$filetransfer_case/input.sha256" &&
    cmp -- "$filetransfer_case/input.bin" "$filetransfer_case/saved.bin" &&
    test -z "$(find "$filetransfer_case" -maxdepth 1 -name '.filetransfer-*.part' -print -quit)" &&
    printf '%s\n' 'PASS. The input stayed unchanged, every byte matches, and the partial was removed.'
```

The checksum checks the input against its pre-transfer contents. `cmp` checks the saved copy against that input byte for byte. If the command chain stops before printing `PASS`, check the first command that failed and the sender and receiver output.

## Test a file of your own

Start with a fresh test directory. After creating it in step 1, use the command below in place of the Python fixture. Continue with the checksum and sender commands from that step.

```sh
cp -- '/path/to/your file.ext' "$filetransfer_case/input.bin"
wc -c < "$filetransfer_case/input.bin"
```

Use the byte count printed by `wc` as the expected size in the approval prompt and the saved message. Use a regular file up to 2,000,000,000 bytes.

## Add other complete tests

Start a fresh share and use a fresh directory for each case. Write down the input, the CLI actions, and the expected file and delivery count before running it.

| Case | Change to the walkthrough | Pass condition |
| --- | --- | --- |
| Empty input | Create an empty `input.bin` before recording its checksum. Approve and accept as usual. | The receiver saves a zero-byte file, `cmp` passes, and the sender counts one delivery. |
| Sender declines | Enter `decline CODE` after the join request appears. | The receiver reports that the sender declined. `saved.bin` is absent. Run `status` on the sender to see zero slots used and zero saves, then enter `cancel` to end the test. |
| Receiver declines | Approve the request and enter `n` at the receiver's acceptance prompt. | `saved.bin` is absent and the sender closes with zero deliveries. |
| Output already exists | Before starting the receiver, write known bytes to `saved.bin` and record its checksum. Approve and accept. | The receiver reports that the destination exists, the checksum of the existing file still matches, and the sender counts zero deliveries. |
| Input exceeds the limit | Create the fixture with `truncate -s 2000000001 "$filetransfer_case/input.bin"`. Run the sender command. | The sender rejects the file and exits with the size-limit error before issuing an invite. |
