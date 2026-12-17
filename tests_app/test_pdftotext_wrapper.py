"""Exercise the local P0 adapter without requiring Docker in CI."""
import os
import subprocess
from pathlib import Path

WRAPPER = Path(__file__).resolve().parents[1] / "scripts/pdftotext-22.02/pdftotext"


def test_version_and_single_file_mount(tmp_path):
    docker = tmp_path / "docker"
    docker.write_text('#!/bin/sh\nprintf "%s\\n" "$@"\n')
    docker.chmod(0o755)
    env = {**os.environ, "PATH": f"{tmp_path}:{os.environ['PATH']}",
           "DASK_PDFTOTEXT_IMAGE": "local:test"}

    def run(*args):
        return subprocess.check_output([WRAPPER, *args], env=env, text=True).splitlines()

    version = run("-v")
    assert version[-2:] == ["local:test", "-v"]
    assert "-v" not in version[:-1]
    directory = tmp_path / "실제 경로"
    directory.mkdir()
    pdf = directory / "한 글.pdf"
    pdf.write_bytes(b"fixture")
    alias = tmp_path / "alias"
    alias.symlink_to(directory, target_is_directory=True)
    link = tmp_path / "linked.pdf"
    link.symlink_to(pdf)
    for path in (alias / pdf.name, link):
        args = run("-layout", path, "-")
        assert args[args.index("--network") + 1] == "none"
        assert "--read-only" in args
        assert args[args.index("-v") + 1] == f"{pdf.resolve()}:/input-1.pdf:ro"
        assert args[-4:] == ["local:test", "-layout", "/input-1.pdf", "-"]
