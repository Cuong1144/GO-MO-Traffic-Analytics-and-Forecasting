"""Freeze the stopped GO-MO disk and the working tree, then verify a separate restore."""
import gzip
import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
VHD = ROOT / "M00/runtime/wsl/ext4.vhdx"


def stopped():
    listing = subprocess.check_output(["wsl.exe", "-l", "-v"]).decode("utf-16-le")
    if not re.search(r"(?m)^\s*\*?\s*GO-MO\s+Stopped\s+2\s*$", listing):
        raise RuntimeError("Cold capture requires GO-MO already stopped. Never stop it here.")
    return listing.strip()


def freeze(folder):
    paths = subprocess.check_output(["git", "ls-files", "-co", "--exclude-standard", "-z"],
                                    cwd=ROOT).decode().split("\0")
    hashes = {}
    for name in sorted(set(paths)):
        if not re.match(r"^(M(0\d|1[0-7])|model_du_bao|tests)/|^(README.md|\.gitattributes)$", name):
            continue
        src = ROOT / name
        if src.is_symlink() or not src.is_file() or not src.resolve().is_relative_to(ROOT):
            raise ValueError(name)
        dst = folder / name
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(src, dst)
        hashes[name] = hashlib.sha256(dst.read_bytes()).hexdigest()
        if hashes[name] != hashlib.sha256(src.read_bytes()).hexdigest():
            raise RuntimeError("Source changed: " + name)
    for number in range(12, 18):
        if not any(n.startswith(f"M{number}/") for n in hashes):
            raise RuntimeError("Incomplete V1 tree")
    return hashes


def transfer(source, target):
    digest = hashlib.sha256()
    while chunk := source.read(4 * 1024**2):
        digest.update(chunk)
        target.write(chunk)
    return digest.hexdigest()


def capture(run):
    if not re.fullmatch("[a-z0-9_-]+", run):
        raise ValueError(run)
    listing = stopped()
    out = ROOT / "tests/runtime" / run
    out.mkdir()
    account = subprocess.check_output(["whoami"]).decode().strip()
    subprocess.run(["icacls", str(out), "/inheritance:r", "/grant:r",
                    account + ":(OI)(CI)F", "*S-1-5-18:(OI)(CI)F"], check=True)
    stat = VHD.stat()
    if shutil.disk_usage(out).free < 2 * stat.st_size + 8 * 1024**3:
        raise RuntimeError("Insufficient space")
    meta = dict(wsl=listing, source_mtime_ns=stat.st_mtime_ns, size=stat.st_size,
                commit=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT).decode().strip(),
                files=freeze(out / "v1"))
    (out / "source.json").write_text(json.dumps(meta, indent=2))
    restored = out / "clone/ext4.vhdx"
    restored.parent.mkdir()
    with VHD.open("rb") as source, restored.open("xb") as target:
        meta["sha256"] = transfer(source, target)
    stopped()
    if VHD.stat().st_mtime_ns != stat.st_mtime_ns or restored.stat().st_size != stat.st_size:
        raise RuntimeError("Origin changed")
    with restored.open("rb") as source, gzip.open(out / "cold.vhdx.gz", "xb", compresslevel=1) as target:
        if transfer(source, target) != meta["sha256"]:
            raise RuntimeError("Bad restore")
    with gzip.open(out / "cold.vhdx.gz", "rb") as source:
        if hashlib.file_digest(source, "sha256").hexdigest() != meta["sha256"]:
            raise RuntimeError("Bad backup")
    (out / "cold.json").write_text(json.dumps(meta, indent=2))
    print(len(meta["files"]), meta["sha256"])


if __name__ == "__main__":
    capture(sys.argv[1])
