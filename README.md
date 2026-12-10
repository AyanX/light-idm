# Light IDM

Light IDM is a custom build of **1DM+ 18.2 for Android** with a Rust engine for high-speed file downloads. On servers that support byte ranges, it can fetch several parts of a large video or archive at the same time and write them directly into one file.

The creator reports **up to 5× the previous download speed** with this version. Parallel requests help when one connection leaves bandwidth unused. The result for a particular file depends on the host, your connection, and any speed limit set in the app.

**[Download the signed Android APK](https://github.com/AyanX/light-idm/releases/download/v18.2-rust.1/light-idm-18.2-rust.apk)** · [Watch the 20-second narrated demo](brag.mp4)

[![Play the Light IDM demo showing a sample video moving through the download queue](brag-output/brag.jpg)](brag.mp4)

## How it downloads large files

- **Parallel requests.** The engine first asks the server for a single byte. If the response confirms range support and the file size, Rust schedules independent ranges across up to 32 workers. The app’s part setting and the size of the file determine how many workers are useful.
- **Direct writes.** Each worker buffers up to 256 KiB and writes at the correct offset in the destination file. This avoids a separate merge after the download.
- **Resume support.** Rust records progress for each range. Before resuming, it checks the saved state, the local file, and the server’s file identifier so bytes from different revisions stay separate.
- **Single-stream transfers.** When a host serves the whole file in one response, the engine can use HTTP/3 over QUIC if the HTTPS origin advertises it. HTTP/1.1 is available when QUIC cannot be used.

In the included Linux loopback test, the Rust engine downloaded a **48 MiB file at 8.32 MB/s across 12 sockets**. The test server paced each response at 1.1 MB/s, and the test compared the finished file byte for byte with the source. This measures parallel transfers on a local host. [Test fixture](engine/android-direct/tests/NativeDownloadCheck.java)

## Install

1. Download the APK on an ARM Android device and open it. If Android asks, allow the browser or file manager you used to install the package.
2. Open **1DM+**, add a fresh direct HTTP or HTTPS file link, and tap **Start**.

The APK declares Android 7.0 (API 24) as its minimum and includes ARM64 and ARMv7 libraries. Its package name is `idm.internet.download.manager.plus`. Android can update an existing installation in place when the signing keys match.

**APK SHA-256**

```text
8b9d7b3bb1313b9dec183419deb3567188a3052602638d28141e2bf5e906ac45
```

## Source

The Rust implementation handles range requests, file writes, checkpoints, and rate limits. [HTTP downloader](engine/src/http_download.rs) · [HTTP/3 negotiation](engine/src/web_quic.rs)

The Android bridge selects eligible downloads and reports progress to 1DM+. The packaging script applies the integration to a fingerprinted 1DM+ 18.2 base APK. [Android bridge](engine/android-direct/) · [APK packaging script](engine/android-direct/patch_apk.py)

To build the native library for a Linux development host, run the following from this repository with Rustup installed. Cargo uses the toolchain pinned in the workspace.

```sh
cd engine
RUSTFLAGS="--cfg reqwest_unstable" cargo build --locked --release -p direct-download-android --features http3
```

## Demo credits

The narrated demo uses an illustrated 128 MB download. The *Earthrise* photograph is by NASA astronaut William Anders. Music is an excerpt of *Happy Beats / Business Moves, Vol. 12* by Sascha Ende, mixed under the narration. [NASA image](https://images.nasa.gov/details/as08-14-2383) · [Sascha Ende](https://ende.app/en) · [Music license (CC BY 4.0)](https://creativecommons.org/licenses/by/4.0/)
