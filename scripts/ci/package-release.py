#!/usr/bin/env python3
"""Package a pi-mcp release archive (.tar.gz or .zip) and smoke-test it."""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

INCLUDED_DOCS = ("LICENSE", "README.md")


def smoke_test_binary(exe: Path, version: str) -> None:
    env = {k: v for k, v in os.environ.items() if k != "PI_MCP_DAEMON"}

    actual = subprocess.check_output(
        [str(exe), "--version"],
        text=True,
        encoding="utf-8",
        timeout=30,
        env=env,
    ).strip()
    expected = f"pi-mcp {version}"
    if actual != expected:
        raise SystemExit(f"expected {expected!r}, got {actual!r}")

    init_req = json.dumps(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-11-25",
                "capabilities": {},
                "clientInfo": {"name": "release-smoke", "version": "0"},
            },
        }
    )
    initialized = json.dumps(
        {
            "jsonrpc": "2.0",
            "method": "notifications/initialized",
        }
    )
    proc = subprocess.run(
        [str(exe)],
        input=f"{init_req}\n{initialized}\n",
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=30,
        env=env,
    )
    if proc.returncode != 0:
        raise SystemExit(
            f"stdio smoke test exited {proc.returncode}: {proc.stderr.strip()}"
        )
    responses = []
    for line in proc.stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            responses.append(json.loads(line))
        except json.JSONDecodeError as err:
            raise SystemExit(f"invalid JSON-RPC line from pi-mcp: {err}: {line!r}")

    init_reply = next((msg for msg in responses if msg.get("id") == 1), None)
    if not init_reply or "result" not in init_reply:
        raise SystemExit(f"missing initialize result in stdio reply: {proc.stdout!r}")
    server_info = init_reply["result"].get("serverInfo") or {}
    if server_info.get("name") != "pi-mcp" or server_info.get("version") != version:
        raise SystemExit(
            f"unexpected serverInfo in initialize reply: {server_info!r}"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", help="path to the built pi-mcp binary")
    parser.add_argument("version", help="package version (without leading v)")
    parser.add_argument(
        "platform",
        help="target platform slug (e.g. linux-amd64, macos-arm64, windows-amd64)",
    )
    parser.add_argument(
        "--output-dir",
        default="dist",
        help="output directory for packaged archives (default: dist)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="validate inputs and print planned archive details without writing files",
    )
    parser.add_argument(
        "--skip-smoke-test",
        action="store_true",
        help="skip executing the extracted binary after packaging",
    )
    args = parser.parse_args()

    binary = Path(args.binary)
    name = f"pi-mcp-{args.version}-{args.platform}"
    fmt = "zip" if args.platform.startswith("windows-") else "gztar"
    ext = "zip" if fmt == "zip" else "tar.gz"
    dist = Path(args.output_dir).resolve()
    archive_path = dist / f"{name}.{ext}"

    for doc in INCLUDED_DOCS:
        if not Path(doc).is_file():
            raise SystemExit(f"missing required repository file: {doc}")

    if args.dry_run:
        print(f"archive: {archive_path}")
        print(f"format: {fmt}")
        print(
            f"entries: {name}/{binary.name}, "
            + ", ".join(f"{name}/{doc}" for doc in INCLUDED_DOCS)
        )
        print(f"smoke_test: {'skip' if args.skip_smoke_test else 'run'}")
        return

    if not binary.is_file():
        raise SystemExit(f"binary not found: {binary}")

    dist.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory(prefix="pi-mcp-release-") as work:
        root = Path(work)
        package = root / name
        package.mkdir()
        shutil.copy2(binary, package / binary.name)
        for doc in INCLUDED_DOCS:
            shutil.copy2(doc, package / doc)

        archive = shutil.make_archive(
            str(dist / name),
            fmt,
            root_dir=root,
            base_dir=name,
        )
        extracted = root / "extracted"
        shutil.unpack_archive(archive, extracted)

        for doc in INCLUDED_DOCS:
            if not (extracted / name / doc).is_file():
                raise SystemExit(f"missing {doc} in extracted archive")
        exe = extracted / name / binary.name
        if not exe.is_file():
            raise SystemExit(f"missing {exe.name} in extracted archive")

        if not args.skip_smoke_test:
            smoke_test_binary(exe, args.version)

    print(f"packaged: {archive}")


if __name__ == "__main__":
    main()
