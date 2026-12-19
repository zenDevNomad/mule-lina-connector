"""Build the bundled Lina workers, or verify them directly from a Mule plugin JAR."""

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
import tempfile
import zipfile


ROOT = Path(__file__).resolve().parents[1]
PREFIX = "META-INF/lina-native/"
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


def bundle(source):
    source = source.resolve()
    destination = ROOT / "src/main/resources" / PREFIX
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=source, text=True).strip()
    subprocess.run(["git", "diff", "--quiet", "HEAD", "--", "crates", "Cargo.toml", "Cargo.lock"],
                   cwd=source, check=True)
    env = dict(os.environ, LINA_GIT_COMMIT=revision,
               CARGO_TARGET_X86_64_PC_WINDOWS_GNU_LINKER="x86_64-w64-mingw32-gcc")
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
        digests = {}
        for name, target in TARGETS.items():
            dest = stage / worker_path(name)
            binary = source / "target" / target / "dist" / dest.name
            subprocess.run(["python3", "packaging/native.py", binary], cwd=source, check=True)
            dest.parent.mkdir()
            shutil.copyfile(binary, dest)
            digests[worker_path(name)] = hashlib.sha256(dest.read_bytes()).hexdigest()
        for filename in ("LICENSE", "NOTICE"):
            shutil.copyfile(source / filename, stage / filename)
        for target in ("x86_64-unknown-linux-musl", "x86_64-pc-windows-gnu"):
            subprocess.run(["python3", "packaging/native.py", "--notices", target, stage],
                           cwd=source, check=True)
        subprocess.run(["cargo", "about", "generate", "--locked", "-c", "about.toml",
                        "-m", "crates/lina-cli/Cargo.toml", "-o", stage / "THIRD-PARTY-LICENSES.html",
                        "packaging/about.hbs"], cwd=source, check=True)
        manifest = {"revision": revision, "sha256": digests}
        (stage / "workers.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        shutil.copytree(stage, destination, dirs_exist_ok=True)
    print("Bundled Lina", revision)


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


def smoke(command, revision):
    version = subprocess.check_output([*command, "--version"], text=True, timeout=30)
    require(revision[:12] in version, f"Worker was built from a different revision: {version}")
    source = ("%lina 0.1\ninput payload application/json streaming=true\n"
              "output application/json indent=false\n---\npayload map ($ * 2)")
    with subprocess.Popen([*command, "serve", "--max-message-bytes", "512"],
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
        try:
            proc.stdin.write(request(1, "version") + request(2, "compile", source=source))
            proc.stdin.flush()
            info = reply(proc.stdout, 1)
            require(info["protocol"] == 2 and info["max_chunk_bytes"] == 512, f"Wrong protocol {info}")
            script = reply(proc.stdout, 2)
            require(script["requests_streaming"] is True, "Missing stream directive")
            handle = script["handle"]
            data = json.dumps(list(range(1024))).encode()
            wire = request(3, "run_stream", handle=handle, payload_mime="application/json")
            wire += b"".join(frame(data[i:i + 512]) for i in range(0, len(data), 512))
            wire += frame(b"") + request(4, "release", handle=handle) + request(5, "shutdown")
            output, _ = proc.communicate(input=wire, timeout=30)
        except BaseException:
            proc.kill()
            raise
    require(proc.returncode == 0, f"Worker exited with {proc.returncode}")
    stream = io.BytesIO(output)
    result = bytearray()
    while chunk := read_frame(stream):
        result.extend(chunk)
    require(json.loads(result) == list(range(0, 2048, 2)), "Incorrect transformation")
    require(reply(stream, 3)["streamed"] is True, "Worker buffered a streaming plan")
    require(reply(stream, 4)["released"] is True, "Worker did not release its script")
    require(reply(stream, 5) is None and not stream.read(), "Invalid shutdown response")
    print(version.strip(), "passed the protocol 2 stream test")


def host():
    os_name = {"Darwin": "macos", "Windows": "windows", "Linux": "linux"}[platform.system()]
    cpu = platform.machine().lower()
    return os_name + "-" + {"amd64": "x86_64", "arm64": "aarch64"}.get(cpu, cpu)


def verify(jar, name):
    with zipfile.ZipFile(jar) as archive, tempfile.TemporaryDirectory() as tmp:
        entries = archive.namelist()
        require(not any(f.endswith(".wasm") or "/wasm/" in f for f in entries), "Stale WASM backend")
        manifest = json.loads(archive.read(PREFIX + "workers.json"))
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
        smoke([worker], manifest["revision"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    sub.add_parser("bundle").add_argument("source", type=Path)
    check = sub.add_parser("verify")
    check.add_argument("jar", type=Path)
    check.add_argument("--platform", choices=TARGETS)
    args = parser.parse_args()
    if args.action == "bundle":
        bundle(args.source)
    else:
        verify(args.jar, args.platform or host())
