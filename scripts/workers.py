"""Bundle released or locally built Lina workers and verify the resulting Mule plugin JAR."""

import argparse
import hashlib
import io
import json
import os
from pathlib import Path
import platform
import shutil
import struct
import subprocess
import tarfile
import tempfile
import tomllib
import zipfile


ROOT = Path(__file__).resolve().parents[1]
PREFIX = "META-INF/lina-native/"
SOURCES = ("Cargo.toml", "Cargo.lock", "rust-toolchain.toml", "crates", "xtask",
           "tree-sitter-lina", "packaging", "about.toml", "LICENSE", "NOTICE")
TARGETS = {
    "macos-aarch64": "aarch64-apple-darwin",
    "macos-x86_64": "x86_64-apple-darwin",
    "linux-aarch64": "aarch64-unknown-linux-musl",
    "linux-x86_64": "x86_64-unknown-linux-musl",
    "windows-x86_64": "x86_64-pc-windows-gnu",
}
NOTICES = {
    "LICENSE", "NOTICE", "THIRD-PARTY-LICENSES.html", "COPYRIGHT-library.html",
    "LLVM-exception.txt", "MUSL-COPYRIGHT.txt", "COPYING.MinGW-w64-runtime.txt",
    "GPL-3.0-or-later.txt", "GCC-exception-3.1.txt",
}


def worker_path(name):
    return name + ("/lina.exe" if name.startswith("windows") else "/lina")


def require(ok, message):
    if not ok:
        raise SystemExit(message)


def source_pin(manifest):
    revision = manifest.get("revision")
    snapshot_digest = manifest.get("sourceSha256")
    pin = revision or snapshot_digest
    require(bool(revision) != bool(snapshot_digest) and isinstance(pin, str) and
            len(pin) == (40 if revision else 64) and all(c in "0123456789abcdef" for c in pin),
            "Missing or invalid source pin")
    return pin


def install(stage, version, pin):
    identity = source_pin(pin)
    digests = {}
    for name in TARGETS:
        path = worker_path(name)
        digests[path] = hashlib.sha256((stage / path).read_bytes()).hexdigest()
    for filename in NOTICES:
        file = stage / filename
        require(file.is_file() and file.stat().st_size, f"Missing {filename}")
    manifest = {"version": version, **pin, "sha256": digests}
    (stage / "workers.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    shutil.copytree(stage, ROOT / "src/main/resources" / PREFIX, dirs_exist_ok=True)
    print("Bundled Lina", version, identity)


def release_files(path, digest, wanted):
    archive = path.read_bytes()
    require(hashlib.sha256(archive).hexdigest() == digest, f"Corrupt {path.name}")
    if path.suffix == ".zip":
        with zipfile.ZipFile(io.BytesIO(archive)) as files:
            return {Path(p).name: files.read(p) for p in files.namelist() if Path(p).name in wanted}
    with tarfile.open(fileobj=io.BytesIO(archive)) as files:
        return {Path(p.name).name: files.extractfile(p).read() for p in files
                if p.isfile() and Path(p.name).name in wanted}


def release(source):
    """Use the exact CLI binaries and notices from Lina's reviewed download archives."""
    manifest = json.loads((source / "website/src/generated/downloads.json").read_text(encoding="utf-8"))
    downloads = {item["target"]: item for item in manifest["downloads"]}
    with tempfile.TemporaryDirectory() as tmp:
        stage = Path(tmp)
        for name, target in TARGETS.items():
            require(target in downloads, f"Missing release archive for {target}")
            item = downloads[target]
            path = source / "target/downloads" / item["file"]
            dest = stage / worker_path(name)
            parts = release_files(path, item["sha256"], NOTICES | {dest.name})
            worker = parts.pop(dest.name, None)
            require(worker and hashlib.sha256(worker).hexdigest() == item["binaries"][dest.name],
                    f"Unexpected Lina binary for {target}")
            dest.parent.mkdir()
            dest.write_bytes(worker)
            for filename, data in parts.items():
                notice = stage / filename
                require(not notice.exists() or notice.read_bytes() == data, f"Conflicting {filename}")
                notice.write_bytes(data)
        install(stage, manifest["version"], {"revision": manifest["revision"]})


def snapshot(source, directory):
    """Include new source files and pin the exact bytes handed to Cargo."""
    paths = subprocess.check_output(
        ["git", "ls-files", "-co", "--exclude-standard", "-z", "--", *SOURCES], cwd=source)
    digest = hashlib.sha256()
    for path in sorted(set(paths.split(b"\0")) - {b""}):
        relative = Path(os.fsdecode(path))
        original = source / relative
        if not original.exists():  # Deleted in the working tree.
            continue
        require(original.is_file() and not original.is_symlink(), f"Invalid source: {relative}")
        data = original.read_bytes()
        digest.update(path + b"\0" + hashlib.sha256(data).digest())
        dest = directory / relative
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(data)
    return digest.hexdigest()


def bundle(source, local):
    source = source.resolve()
    if local:
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp).resolve()
            digest = snapshot(source, directory)
            build(directory, {"revision": None, "sourceSha256": digest})
    else:
        changes = subprocess.check_output(["git", "status", "--porcelain", "--", *SOURCES], cwd=source)
        require(not changes, "The Lina build sources have changes. Use --snapshot for a local build.")
        revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=source, text=True).strip()
        build(source, {"revision": revision})


def build(source, pin):
    with (source / "Cargo.toml").open("rb") as cargo:
        version = tomllib.load(cargo)["workspace"]["package"]["version"]
    env = dict(os.environ, LINA_GIT_COMMIT=pin["revision"] or "",
               CARGO_TARGET_DIR=str(source / "target"),
               CARGO_TARGET_X86_64_PC_WINDOWS_GNU_LINKER="x86_64-w64-mingw32-gcc")
    if not pin["revision"]:
        env["GIT_CEILING_DIRECTORIES"] = str(source.parent)
    flags = subprocess.check_output(["python3", "packaging/native.py", "--rustflags"],
                                    cwd=source, text=True).strip()
    for linux in (False, True):
        targets = [target for target in TARGETS.values() if ("linux" in target) == linux]
        env["RUSTFLAGS"] = flags + (" -C target-feature=+crt-static" if linux else "")
        command = ["cargo", "auditable", "zigbuild" if linux else "build",
                   "--locked", "--profile", "dist", "-p", "lina-cli"]
        for target in targets:
            command += ["--target", target]
        subprocess.run(command, cwd=source, env=env, check=True)

    with tempfile.TemporaryDirectory() as tmp:
        stage = Path(tmp)
        for name, target in TARGETS.items():
            dest = stage / worker_path(name)
            binary = source / "target" / target / "dist" / dest.name
            subprocess.run(["python3", "packaging/native.py", binary], cwd=source, check=True)
            dest.parent.mkdir()
            shutil.copyfile(binary, dest)
        for filename in ("LICENSE", "NOTICE"):
            shutil.copyfile(source / filename, stage / filename)
        for target in ("x86_64-unknown-linux-musl", "x86_64-pc-windows-gnu"):
            subprocess.run(["python3", "packaging/native.py", "--notices", target, stage],
                           cwd=source, check=True)
        subprocess.run(["cargo", "about", "generate", "--locked", "-c", "about.toml",
                        "-m", "crates/lina-cli/Cargo.toml", "-o", stage / "THIRD-PARTY-LICENSES.html",
                        "packaging/about.hbs"], cwd=source, check=True)
        install(stage, version, pin)


def frame(body):
    return struct.pack(">I", len(body)) + body


def request(i, method, **params):
    return frame(json.dumps({"jsonrpc": "2.0", "id": i, "method": method, "params": params}).encode())


def read_frame(stream):
    header = stream.read(4)
    require(len(header) == 4, "Missing frame header")
    size, = struct.unpack(">I", header)
    require(size <= 512, f"Worker exceeded the configured frame limit ({size} bytes)")
    body = stream.read(size)
    require(len(body) == size, "Truncated frame")
    return body


def reply(stream, i):
    response = json.loads(read_frame(stream))
    require(response.get("id") == i and "result" in response, f"Invalid reply {response}")
    return response["result"]


def check_transform(stream, i, expected):
    result = bytearray()
    while chunk := read_frame(stream):
        result.extend(chunk)
    require(json.loads(result) == expected, "Incorrect transformation")
    require(reply(stream, i)["streamed"] is True, "Worker buffered a streaming plan")


def smoke(command, manifest):
    version = subprocess.check_output([*command, "--version"], text=True, timeout=30)
    expected = "lina " + manifest["version"]
    if revision := manifest["revision"]:
        expected += f" (commit {revision[:12]})"
    require(version.strip() == expected, f"Expected {expected}, got {version.strip()}")
    source = ("%lina 0.1\ninput payload application/json streaming=true\n"
              "output application/json indent=false\n---\npayload map ($ * 2)")
    with subprocess.Popen([*command, "serve", "--max-message-bytes", "512"],
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
        try:
            proc.stdin.write(request(1, "version") + request(2, "compile", source=source))
            proc.stdin.flush()
            info = reply(proc.stdout, 1)
            require(info["lina"] == manifest["version"], f"Wrong Lina version {info}")
            require(info["protocol"] == 2 and info["max_chunk_bytes"] == 512, f"Wrong protocol {info}")
            require(info.get("max_inline_bytes") == 512, "Worker lacks bounded inline requests")
            script = reply(proc.stdout, 2)
            require(script["requests_streaming"] is True, "Missing stream directive")
            handle = script["handle"]
            data = json.dumps(list(range(1024))).encode()
            wire = request(3, "run_stream", handle=handle, payload_mime="application/json", inline=True)
            wire += frame(b"[2,3,5]") + frame(b"")
            wire += request(4, "run_stream", handle=handle, payload_mime="application/json")
            wire += b"".join(frame(data[i:i + 512]) for i in range(0, len(data), 512))
            wire += frame(b"") + request(5, "release", handle=handle) + request(6, "shutdown")
            output, _ = proc.communicate(input=wire, timeout=30)
        except BaseException:
            proc.kill()
            raise
    require(proc.returncode == 0, f"Worker exited with {proc.returncode}")
    stream = io.BytesIO(output)
    check_transform(stream, 3, [4, 6, 10])
    check_transform(stream, 4, list(range(0, 2048, 2)))
    require(reply(stream, 5)["released"] is True, "Worker did not release its script")
    require(reply(stream, 6) is None and not stream.read(), "Invalid shutdown response")
    print(version.strip(), "passed the protocol 2 inline and chunked stream tests")


def host():
    os_name = {"Darwin": "macos", "Windows": "windows", "Linux": "linux"}[platform.system()]
    cpu = platform.machine().lower()
    return os_name + "-" + {"amd64": "x86_64", "arm64": "aarch64"}.get(cpu, cpu)


def verify(jar, name):
    with zipfile.ZipFile(jar) as archive, tempfile.TemporaryDirectory() as tmp:
        entries = archive.namelist()
        require(not any(f.endswith(".wasm") or "/wasm/" in f for f in entries), "Stale WASM backend")
        require(entries.count(PREFIX + "workers.json") == 1, "Missing or duplicate worker manifest")
        manifest = json.loads(archive.read(PREFIX + "workers.json"))
        source_pin(manifest)
        expected = {worker_path(key) for key in TARGETS}
        require(set(manifest["sha256"]) == expected, "Incomplete worker manifest")
        for filename in NOTICES:
            require(archive.getinfo(PREFIX + filename).file_size > 0, f"Missing {filename}")
        for key in TARGETS:
            path = worker_path(key)
            require(entries.count(PREFIX + path) == 1, f"Missing or duplicate {path}")
            data = archive.read(PREFIX + path)
            require(hashlib.sha256(data).hexdigest() == manifest["sha256"][path], f"Corrupt {path}")
            require(b".dep-v0" in data, f"Missing dependency inventory in {path}")
            if key == name:
                worker = Path(tmp) / Path(path).name
                worker.write_bytes(data)
                worker.chmod(0o700)
        require(name in TARGETS, f"No worker for {name}")
        print(f"Verified five workers in {jar.name}. Running {name}.", flush=True)
        smoke([worker], manifest)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    package = sub.add_parser("bundle")
    package.add_argument("source", type=Path)
    mode = package.add_mutually_exclusive_group()
    mode.add_argument("--release", action="store_true", help="Use verified release archives in target/downloads")
    mode.add_argument("--snapshot", action="store_true", help="Build and fingerprint unpublished local sources")
    check = sub.add_parser("verify")
    check.add_argument("jar", type=Path)
    check.add_argument("--platform", choices=TARGETS)
    args = parser.parse_args()
    if args.action == "bundle":
        if args.release:
            release(args.source)
        else:
            bundle(args.source, args.snapshot)
    else:
        verify(args.jar, args.platform or host())
