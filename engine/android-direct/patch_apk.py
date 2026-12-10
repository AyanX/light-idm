"""Patch the 1DM+ 18.2 downloader and remove the startup update prompt."""

import argparse
import copy
import hashlib
import zlib
from pathlib import Path
from zipfile import ZIP_STORED, ZipFile


ORIGINAL_SHA256 = "6d334697c976990e2ad208774a5768c5914a92d37bd7354f497c79ea14b37b47"
BRIDGE = "Lidm/internet/download/manager/engine/NativeDownload;"


def replace_once(source, anchor, replacement):
    if source.count(anchor) != 1:
        raise ValueError(f"Expected exactly one match for {anchor!r}")
    return source.replace(anchor, replacement, 1)


def patch_sources(decoded):
    worker = decoded / "smali/i/hi.smali"
    controller = decoded / "smali/i/qj.smali"
    worker_code = worker.read_text()
    controller_code = controller.read_text()

    worker_anchor = ".method public final ۦۖۛ(Z)V\n    .locals 33\n"
    worker_code = replace_once(
        worker_code,
        worker_anchor,
        worker_anchor
        + f"""
    invoke-static/range {{p0 .. p0}}, {BRIDGE}->run(Li/hi;)Z

    move-result v0

    if-eqz v0, :stock_transfer

    return-void

    :stock_transfer
""",
    )

    controller_code = replace_once(
        controller_code,
        "# instance fields\n",
        "# instance fields\n"
        ".field public volatile rustDownloadPlan:Lidm/internet/download/manager/engine/NativeDownload$Plan;\n\n",
    )
    scheduler = (
        ".method public final ۦۙ۬(JLjava/util/concurrent/atomic/AtomicBoolean;"
        "Ljava/util/List;Ljava/util/concurrent/atomic/AtomicInteger;Z)Ljava/util/List;\n"
        "    .locals 28\n"
    )
    controller_code = replace_once(
        controller_code,
        scheduler,
        scheduler
        + f"""
    invoke-static/range {{p0 .. p6}}, {BRIDGE}->prepare(Li/qj;JLjava/util/concurrent/atomic/AtomicBoolean;Ljava/util/List;Ljava/util/concurrent/atomic/AtomicInteger;Z)Ljava/util/List;

    move-result-object v0

    if-eqz v0, :stock_scheduler

    return-object v0

    :stock_scheduler
""",
    )

    worker.write_text(worker_code)
    controller.write_text(controller_code)


def is_signature(name):
    if name == "stamp-cert-sha256":
        return True
    directory, _, leaf = name.upper().rpartition("/")
    return directory == "META-INF" and (
        leaf == "MANIFEST.MF"
        or leaf.startswith("SIG-")
        or leaf.endswith((".SF", ".RSA", ".DSA", ".EC"))
    )


def remove_startup_update(dex):
    # These are the first two instructions of MainActivity.onCreate in the pinned APK.
    # invoke-static/range {p0}, Lcom/google/android/sheet/t;->p(Ljava/lang/Object;)V
    updater = bytes.fromhex("77 01 7e 0a 0b 00")
    # invoke-super {p0, p1}, MyAppCompatActivity->onCreate(Landroid/os/Bundle;)V
    on_create = bytes.fromhex("6f 20 66 00 cb 00")
    # Three DEX nops occupy the same space as the updater call, preserving code offsets.
    patched = bytearray(replace_once(dex, updater + on_create, bytes(len(updater)) + on_create))
    patched[12:32] = hashlib.sha1(patched[32:], usedforsecurity=False).digest()
    patched[8:12] = zlib.adler32(patched[12:]).to_bytes(4, "little")
    return patched


def package(args):
    with args.original.open("rb") as original:
        if hashlib.file_digest(original, "sha256").hexdigest() != ORIGINAL_SHA256:
            raise ValueError("This patch requires the original 1DM+ 18.2 APK.")
    libraries = {
        "lib/arm64-v8a/librust_download.so": args.arm64,
        "lib/armeabi-v7a/librust_download.so": args.armv7,
    }
    with ZipFile(args.original) as original, ZipFile(args.rebuilt) as rebuilt:
        new_entries = {"classes3.dex", *libraries}
        if new_entries.intersection(original.namelist()):
            raise ValueError("The supplied APK already contains the new entries.")
        new_dex = rebuilt.read("classes.dex")
        if original.read("classes.dex") == new_dex:
            raise ValueError("The rebuilt DEX must contain the direct downloader patch.")
        replacements = {
            "classes.dex": new_dex,
            "classes2.dex": remove_startup_update(original.read("classes2.dex")),
        }
        with ZipFile(args.output, "x") as output:
            for entry in original.infolist():
                if is_signature(entry.filename):
                    continue
                info = copy.copy(entry)
                info.extra = b""
                data = replacements[entry.filename] if entry.filename in replacements else original.read(entry)
                output.writestr(info, data)
            output.write(args.bridge, "classes3.dex", compress_type=ZIP_STORED)
            for name, library in libraries.items():
                output.write(library, name, compress_type=ZIP_STORED)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    patch = commands.add_parser("patch")
    patch.add_argument("decoded", type=Path)
    assemble = commands.add_parser("package")
    for name in ("original", "rebuilt", "bridge", "arm64", "armv7", "output"):
        assemble.add_argument(name, type=Path)
    args = parser.parse_args()
    if args.command == "patch":
        patch_sources(args.decoded)
    else:
        package(args)


if __name__ == "__main__":
    main()
