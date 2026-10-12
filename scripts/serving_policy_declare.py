#!/usr/bin/env python3
"""Write (or check) a corpus package's `serving-policy.json` from its `index-exclusions.jsonl`.

    index-exclusions.jsonl (F)  →  serving-policy.json (D)   ADR-011 §3.3

    python scripts/serving_policy_declare.py <package-dir>              # create D
    python scripts/serving_policy_declare.py <package-dir> --overwrite  # replace an existing D
    python scripts/serving_policy_declare.py <package-dir> --check      # judge the existing D, write nothing

D is never computed by hand: it names F and carries F's SHA-256 (over the stored
bytes, no normalisation) and F's physical line count. Both numbers come from
`dask.composition_root.serving_policy.resolve_serving_policy`, the resolver the
service, preflight and corpus_check use; this tool hashes and counts nothing itself.
It judges with the settings of a service that requires the policy (`required=True`,
no pin) and re-implements no ADR-011 rule.

What a run does, under one lock:

1. the package is validated (M-series and raw integrity, as `load_corpus` does);
2. F is read once and judged in a scratch directory: a probe declaration makes the
   resolver report F's hash and line count, D is built from them and the resolver
   must answer APPLY for it, otherwise nothing is written. "Read once" means the
   bytes hashed are the bytes judged; the real files are read again, on purpose, by
   the change checks and the final verdict below;
3. an existing D (`--overwrite`) is backed up first by a hard link to its inode;
4. D is written as a temp file (fsync) and published: an exclusive `link` to create,
   a `rename` to replace;
5. the real package is judged by the resolver, with F and D checked (identity and
   bytes) before and after the verdict; if the resolver refuses it, this run's change
   is taken back.

Concurrency. Every mode takes an exclusive advisory `flock` on the package
directory itself (no lock file exists to be replaced or left behind). Cooperating
runs of this tool are serialised; the lock is held until just before returning, and
`--lock-timeout` bounds the wait (exit 6). A writer that does not take the lock
cannot be excluded. The tool compares the identity (device, inode) and bytes of F and
D before the backup, before publishing, before the final verdict and after it, never
deletes or overwrites a file this run did not write, and stops with exit 7 when it
sees one change. Not closed: the few system calls between the last check and the
`rename` that replaces D (a non-cooperating writer landing there is overwritten, and
its bytes are kept nowhere), and the time after the last check. `flock` is advisory
and assumed to be a local file system. Success means F and D agreed at those checks
with the resolver's verdict; it does not mean they cannot change afterwards. The
service re-verifies at every start.

Backup and rollback. The backup is a hard link, so the original inode is never copied
or rewritten. Taking a change back means: rename whatever is at D aside, check that it
is the inode and bytes this run published, and only then discard it and `link` the
backup back (exclusive, so it cannot land on a file that appeared meanwhile). The
original's bytes, mode, owner, ACL, xattrs, mtime and other hard links are then
the original's own (its ctime changes). Anything at D that is not this run's is
linked back untouched. D is absent for those instants; a service starting then
refuses (P3). If no hard link can be made, `--overwrite` refuses and changes
nothing. After a successful replacement the backup is removed; the new D is a new
file (mode 0644, owned by the invoking user, no ACL or xattrs). A backup is never
deleted after a failed restore, an interrupt, or a change by another process; the
message names every path that holds a file. Leftover `.serving-policy.json.*` names
in the package are only ever this run's temp, backup or rollback files.

Durability. The temp file is fsynced before it is published, and a failure aborts.
Publishing is atomic (readers see the old or the new D, never a partial one). That
is visibility, not crash durability: the directory fsync that makes the new name
survive a crash comes after publishing, and if it fails the file is kept and the run
prints `durability=unconfirmed` and a warning (exit 0). A temp or backup name that
cannot be removed after a successful publish is a warning that names it; it never
turns a published declaration into "nothing changed".

Exit codes: 0 done (see stderr for `[WARN]` lines); 1 F or the package is refused
(or `--check` found D invalid); 2 usage; 3 D exists and is protected; 4 file-system
error (the message says whether anything was published; an unexpected one says to
inspect the package); 5 verification failed and this run's change was
taken back; 6 the lock is held by another run; 7 another process changed F or D,
everything was left as found; 8 verification failed and the change could not be
taken back (the message says what is where).
"""

from __future__ import annotations

import argparse
import contextlib
import fcntl
import json
import os
import secrets
import stat
import sys
import tempfile
import time
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from dask.composition_root.corpus_package import (
    ManifestRecords,
    read_manifest,
    validate_records,
)
from dask.composition_root.serving_policy import (
    DECLARATION_NAME,
    DECLARATION_SCHEMA,
    EXCLUSIONS_NAME,
    PolicyOutcome,
    ServingPolicyResolution,
    resolve_serving_policy,
)

(
    EXIT_OK,
    EXIT_REFUSED,
    EXIT_USAGE,
    EXIT_EXISTS,
    EXIT_IO,
    EXIT_ROLLED_BACK,
    EXIT_BUSY,
    EXIT_CHANGED,
    EXIT_RESTORE_FAILED,
) = range(9)

_FILE_MODE = 0o644
_LOCK_POLL_SECONDS = 0.05
_PROBE_SHA256 = "0" * 64  # never the hash of a file; only used to make the resolver report F's


class _Stop(Exception):
    """A failure with its exit code and the lines to print."""

    def __init__(self, code: int, *lines: str) -> None:
        self.code = code
        self.lines = lines
        super().__init__("; ".join(lines))


Identity = tuple[int, int]  # (st_dev, st_ino)


# ------------------------------------------------------------------ the declaration


def declaration_bytes(sha256: str, entries: int) -> bytes:
    """D's exact bytes: fixed key order, 2-space indent, final newline."""
    document = {
        "schema": DECLARATION_SCHEMA,
        "index_exclusions": {"file": EXCLUSIONS_NAME, "sha256": sha256, "entries": entries},
    }
    return (json.dumps(document, indent=2, ensure_ascii=True) + "\n").encode("ascii")


def judge(package: Path, records: ManifestRecords) -> ServingPolicyResolution:
    """The service's own verdict for a service that requires the policy and pins nothing."""
    return resolve_serving_policy(package, records, required=True, pin=None)


def judge_bytes(
    exclusions: bytes, declaration: bytes, records: ManifestRecords
) -> ServingPolicyResolution:
    """The same verdict for these two byte strings, in a scratch directory."""
    try:
        scratch = tempfile.TemporaryDirectory(prefix="dask-declare-", ignore_cleanup_errors=True)
    except OSError as exc:
        raise _Stop(EXIT_IO, f"[FAIL] no scratch directory ({type(exc).__name__}: {exc})") from exc
    with scratch:
        try:
            root = Path(scratch.name)
            (root / EXCLUSIONS_NAME).write_bytes(exclusions)
            (root / DECLARATION_NAME).write_bytes(declaration)
        except OSError as exc:
            raise _Stop(EXIT_IO, f"[FAIL] scratch copy failed ({type(exc).__name__}: {exc})") from exc
        return judge(root, records)


def measure(exclusions: bytes, records: ManifestRecords) -> tuple[str, int]:
    """F's SHA-256 and physical line count exactly as the resolver computes them.

    A probe declaration whose hash cannot match makes the resolver refuse (P7) and
    still report what it read; the numbers are the resolver's, not a second count.
    """
    probe = judge_bytes(exclusions, declaration_bytes(_PROBE_SHA256, 1), records)
    if probe.exclusions_sha256 is None or probe.entries is None:
        raise _Stop(EXIT_REFUSED, "[FAIL] the resolver did not report the policy file's hash")
    return probe.exclusions_sha256, probe.entries


def plan(exclusions: bytes, records: ManifestRecords) -> bytes:
    """D for F, or the refusal the resolver gives for F (or for D, when F is empty)."""
    declaration = declaration_bytes(*measure(exclusions, records))
    verdict = judge_bytes(exclusions, declaration, records)
    if verdict.outcome is not PolicyOutcome.APPLY:
        stop = _refusal(verdict, f"[FAIL] {EXCLUSIONS_NAME} is refused; nothing was written")
        if not exclusions:
            # The verdict above is the resolver's: D cannot declare 0 entries (D4). Say why.
            stop.lines += (
                f"hint: {EXCLUSIONS_NAME} is empty; an empty file cannot be told from a "
                "truncated one (ADR-011 X7). To serve everything, have no policy at all.",
            )
        raise stop
    return declaration


def _refusal(resolution: ServingPolicyResolution, head: str) -> _Stop:
    return _Stop(
        EXIT_REFUSED, head, *(f"[FAIL] serving policy: {item}" for item in resolution.violations)
    )


# ------------------------------------------------------------------------- inputs


def _package(path: str) -> Path:
    package = Path(path)
    if package.is_symlink() or not package.is_dir():
        raise _Stop(EXIT_IO, f"[FAIL] package: {path} is not a directory")
    return package


def _records(package: Path) -> ManifestRecords:
    try:
        records, errors = read_manifest(package)
        errors = errors or validate_records(package, records)
    except UnicodeDecodeError as exc:
        raise _Stop(
            EXIT_REFUSED, f"[FAIL] corpus package is invalid: a file is not UTF-8 ({exc.reason})"
        ) from exc
    except OSError as exc:
        raise _Stop(
            EXIT_IO, f"[FAIL] the package could not be read ({type(exc).__name__}: {exc})"
        ) from exc
    if errors:
        raise _Stop(
            EXIT_REFUSED,
            f"[FAIL] corpus package is invalid ({len(errors)} error(s)); nothing was written",
            *(f"  {error}" for error in errors),
        )
    return records


def _read_regular(path: Path) -> tuple[bytes, Identity]:
    """A regular file's bytes with the identity of the inode they were read from."""
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise OSError(f"{path} is not a regular file")
        with os.fdopen(fd, "rb", closefd=False) as stream:
            return stream.read(), (info.st_dev, info.st_ino)
    finally:
        os.close(fd)


def _read_exclusions(package: Path) -> bytes:
    """F's bytes. CLI-only path checks: the scratch copy the resolver judges has no path,
    so a symlink out of the package or a directory is refused here; the resolver's own
    X1 rules are applied to the real path by the final verdict."""
    path = package / EXCLUSIONS_NAME
    if not os.path.lexists(path):
        raise _Stop(EXIT_REFUSED, f"[FAIL] {EXCLUSIONS_NAME} does not exist in {package}")
    try:
        resolved = path.resolve(strict=True)
    except (OSError, RuntimeError):
        raise _Stop(EXIT_REFUSED, f"[FAIL] {EXCLUSIONS_NAME} cannot be resolved (dangling symlink?)")
    if not resolved.is_relative_to(package.resolve()):
        raise _Stop(EXIT_REFUSED, f"[FAIL] {EXCLUSIONS_NAME} resolves outside the package")
    if not resolved.is_file():
        raise _Stop(EXIT_REFUSED, f"[FAIL] {EXCLUSIONS_NAME} is not a regular file")
    try:
        return _read_regular(resolved)[0]
    except OSError as exc:
        raise _Stop(EXIT_IO, f"[FAIL] {EXCLUSIONS_NAME} cannot be read ({type(exc).__name__})") from exc


@dataclass(frozen=True, slots=True)
class _Existing:
    identity: Identity
    data: bytes


def _existing_declaration(package: Path, *, overwrite: bool) -> _Existing | None:
    """The protected existing D, or None; refuses unless `overwrite` allows replacing it."""
    destination = package / DECLARATION_NAME
    if not os.path.lexists(destination):
        return None
    if destination.is_symlink() or not destination.is_file():
        raise _Stop(
            EXIT_EXISTS,
            f"[FAIL] {DECLARATION_NAME} exists and is not a regular file; it is never replaced",
        )
    if not overwrite:
        raise _Stop(
            EXIT_EXISTS,
            f"[FAIL] {DECLARATION_NAME} already exists; it was not changed "
            "(--check judges it, --overwrite replaces it)",
        )
    try:
        data, identity = _read_regular(destination)
    except OSError as exc:
        raise _Stop(EXIT_IO, f"[FAIL] {DECLARATION_NAME} cannot be read ({type(exc).__name__})") from exc
    return _Existing(identity, data)


# ------------------------------------------------------------------------- the lock


@contextlib.contextmanager
def _locked(package: Path, timeout: float):
    """Exclusive advisory lock on the package directory, released when the run ends."""
    try:
        fd = os.open(package, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
    except OSError as exc:
        raise _Stop(EXIT_IO, f"[FAIL] {package} cannot be opened ({type(exc).__name__})") from exc
    try:
        deadline = time.monotonic() + timeout
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise _Stop(
                        EXIT_BUSY,
                        f"[FAIL] another run holds the lock on {package}; nothing was changed "
                        f"(waited {timeout:g}s, see --lock-timeout)",
                    ) from None
                time.sleep(_LOCK_POLL_SECONDS)
            except OSError as exc:
                raise _Stop(
                    EXIT_IO, f"[FAIL] the package cannot be locked ({type(exc).__name__}: {exc})"
                ) from exc
        yield
    finally:
        os.close(fd)


# ------------------------------------------------------------------------- output


def _unlink(path: Path) -> str | None:
    """Remove `path`; the reason it is still there if that failed (absent is fine)."""
    try:
        path.unlink()
    except FileNotFoundError:
        return None
    except OSError as exc:
        return f"{type(exc).__name__}: {exc}"
    return None


def _write_temp(package: Path, data: bytes) -> tuple[Path, Identity]:
    """`data` as a finished, fsynced temp file next to D, with its inode."""
    fd, name = tempfile.mkstemp(dir=package, prefix=f".{DECLARATION_NAME}.", suffix=".tmp")
    temp = Path(name)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
            info = os.fstat(stream.fileno())
        os.chmod(temp, _FILE_MODE)
    except BaseException:
        _unlink(temp)
        raise
    return temp, (info.st_dev, info.st_ino)


def _publish(temp: Path, destination: Path, *, exclusive: bool) -> None:
    """Make `temp` appear as `destination` in one step.

    `exclusive` links it, which fails with FileExistsError if anything is there;
    otherwise the rename replaces what is there. Neither can leave a partial file.
    """
    if exclusive:
        os.link(temp, destination)
    else:
        os.replace(temp, destination)


def _sync_directory(directory: Path) -> None:
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _make_backup(destination: Path, old: _Existing) -> Path:
    """A hard link to D's current inode, checked to be the inode and bytes read earlier."""
    backup = destination.with_name(f".{DECLARATION_NAME}.bak-{os.getpid()}-{secrets.token_hex(4)}")
    try:
        os.link(destination, backup)
    except OSError as exc:
        raise _Stop(
            EXIT_IO,
            f"[FAIL] no backup of {DECLARATION_NAME} could be made ({type(exc).__name__}: {exc}); "
            "it was not replaced",
        ) from exc
    try:
        data, identity = _read_regular(backup)
    except OSError:
        data, identity = b"", (0, 0)
    if (identity, data) != (old.identity, old.data):
        left = _unlink(backup)  # our own new name for whatever inode it was: harmless to remove
        raise _Stop(
            EXIT_CHANGED,
            f"[FAIL] {DECLARATION_NAME} changed after it was read; it was not replaced",
            *( [f"[WARN] the backup link {backup} could not be removed ({left})"] if left else []),
        )
    return backup


# --------------------------------------------------------------------------- modes


class _Generation:
    """One create/overwrite run, under the lock. Holds what the run itself wrote."""

    def __init__(self, package: Path, records: ManifestRecords) -> None:
        self.package = package
        self.records = records
        self.destination = package / DECLARATION_NAME
        self.warnings: list[str] = []
        self.durability_unconfirmed: str | None = None
        self.final: ServingPolicyResolution

    # -- what this run wrote ------------------------------------------------------

    def _is_ours(self, identity: Identity, declaration: bytes) -> bool:
        try:
            data, found = _read_regular(self.destination)
        except OSError:
            return False
        return found == identity and data == declaration

    def _exclusions_unchanged(self, exclusions: bytes) -> bool:
        try:
            return _read_exclusions(self.package) == exclusions
        except _Stop:
            return False

    def _old_unchanged(self, old: _Existing | None) -> bool:
        try:
            if old is None:
                return not os.path.lexists(self.destination)
            data, identity = _read_regular(self.destination)
        except OSError:
            return False
        return (identity, data) == (old.identity, old.data)

    # -- the run -------------------------------------------------------------------

    def run(self, *, overwrite: bool) -> list[str]:
        old = _existing_declaration(self.package, overwrite=overwrite)
        if not os.access(self.package, os.W_OK | os.X_OK):
            raise _Stop(EXIT_IO, f"[FAIL] {self.package} is not writable; nothing was written")
        exclusions = _read_exclusions(self.package)
        declaration = plan(exclusions, self.records)

        backup = _make_backup(self.destination, old) if old is not None else None
        temp: Path | None = None
        try:
            temp, identity = self._stage(declaration, exclusions, old, backup)
            self._publish(temp, old is None, backup)
        except _Stop as stop:
            self._discard(temp, backup, stop)
            raise
        except BaseException:
            # Not a refusal (an interrupt, say): D may or may not have been published, so the
            # backup of the original is kept. Only the temp file is this run's to remove.
            self._discard(temp, None, None)
            if backup is not None:
                print(f"[WARN] the original {DECLARATION_NAME} is kept at {backup}", file=sys.stderr)
            raise
        # D is published. From here the state is described, never denied.
        self._remove_temp(temp)
        self._sync(self.package)
        self._verify(exclusions, declaration, identity, old, backup)
        self._remove_backup(backup)
        return self._report(old)

    def _stage(self, declaration, exclusions, old, backup) -> tuple[Path, Identity]:
        try:
            temp, identity = _write_temp(self.package, declaration)
        except OSError as exc:
            raise _Stop(
                EXIT_IO,
                f"[FAIL] {DECLARATION_NAME} could not be written ({type(exc).__name__}: {exc}); "
                "nothing was published",
            ) from exc
        if not (self._exclusions_unchanged(exclusions) and self._old_unchanged(old)):
            _unlink(temp)
            raise _Stop(
                EXIT_CHANGED,
                f"[FAIL] {EXCLUSIONS_NAME} or {DECLARATION_NAME} was changed by another process "
                "before publishing; nothing was published",
            )
        return temp, identity

    def _publish(self, temp: Path, creating: bool, backup: Path | None) -> None:
        try:
            _publish(temp, self.destination, exclusive=creating)
        except FileExistsError as exc:
            raise _Stop(
                EXIT_EXISTS, f"[FAIL] {DECLARATION_NAME} appeared while writing; it was not changed"
            ) from exc
        except OSError as exc:
            raise _Stop(
                EXIT_IO,
                f"[FAIL] {DECLARATION_NAME} could not be published ({type(exc).__name__}: {exc}); "
                f"{'the existing one is unchanged' if backup else 'none was created'}",
            ) from exc

    def _discard(self, temp: Path | None, backup: Path | None, stop: _Stop | None) -> None:
        """Nothing was published: remove what this run made. A leftover is reported."""
        leftovers = []
        for path in (temp, backup):
            if path is not None and (reason := _unlink(path)):
                leftovers.append(f"[WARN] {path} could not be removed ({reason})")
        if stop is not None:
            stop.lines += tuple(leftovers)
        else:
            for line in leftovers:
                print(line, file=sys.stderr)

    def _remove_temp(self, temp: Path) -> None:
        if reason := _unlink(temp):
            self.warnings.append(
                f"[WARN] {DECLARATION_NAME} was published, but the temporary name {temp} "
                f"could not be removed ({reason}); it is a second link to the same file"
            )

    def _sync(self, directory: Path) -> None:
        try:
            _sync_directory(directory)
        except OSError as exc:
            self.durability_unconfirmed = f"{type(exc).__name__}: {exc}"
            self.warnings.append(
                f"[WARN] durability=unconfirmed: the directory could not be fsynced ({exc}); "
                f"{DECLARATION_NAME} is visible but may not survive a crash"
            )

    def _remove_backup(self, backup: Path | None) -> None:
        if backup is not None and (reason := _unlink(backup)):
            self.warnings.append(
                f"[WARN] the previous declaration's backup link {backup} could not be removed "
                f"({reason}); the package is valid, delete it when convenient"
            )

    # -- verification and rollback --------------------------------------------------

    def _verify(self, exclusions, declaration, identity, old, backup) -> None:
        """The real package, judged by the resolver, with F and D checked around the verdict."""
        if not self._is_ours(identity, declaration):
            raise self._changed("D", backup, "before the final verification")
        final = judge(self.package, self.records)
        d_ours = self._is_ours(identity, declaration)
        f_same = self._exclusions_unchanged(exclusions)
        if not d_ours:
            raise self._changed("D", backup, "during the final verification")
        if final.outcome is not PolicyOutcome.APPLY:
            raise self._roll_back(identity, declaration, backup, final)
        if not f_same:
            raise self._changed("F", backup, "during the final verification")
        self.final = final

    def _changed(
        self, which: str, backup: Path | None, when: str, *, aside: Path | None = None
    ) -> _Stop:
        """Another process changed F or D: nothing is restored or deleted."""
        name = DECLARATION_NAME if which == "D" else EXCLUSIONS_NAME
        present = os.path.lexists(self.destination)
        if which == "F":
            holds = "the file this run wrote"
        else:
            holds = "not the file this run wrote (left untouched)" if present else "absent"
        lines = [
            f"[FAIL] {name} was changed by another process {when}; everything was left as found",
            f"state: {DECLARATION_NAME} is {holds}",
        ]
        if aside is not None:
            lines.append(f"state: this run's unverified declaration is kept at {aside}")
        if backup is not None:
            lines.append(f"state: the original {DECLARATION_NAME} is kept at {backup}")
        lines.append("inspect the package before using it; this run's verdict is void")
        return _Stop(EXIT_CHANGED, *lines)

    def _roll_back(self, identity, declaration, backup, final) -> _Stop:
        """Take this run's change back without ever deleting or overwriting another file.

        Whatever is at D is renamed aside first (atomic) and only removed if it is the
        inode and bytes this run published; anything else is linked back untouched. The
        original is returned by an exclusive `link` of the backup, so it can never land
        on top of a file that appeared meanwhile. D is absent for the instants between
        the rename and the link: a service starting then refuses (P3), never serves wrong.
        """
        violations = tuple(f"[FAIL] serving policy: {item}" for item in final.violations)
        aside = self.destination.with_name(
            f".{DECLARATION_NAME}.rollback-{os.getpid()}-{secrets.token_hex(4)}"
        )
        try:
            os.rename(self.destination, aside)
        except FileNotFoundError:  # D is gone: not this run's doing, and nothing to take back
            return self._changed("D", backup, "while it was being taken back")
        except OSError as exc:
            return self._not_restored(exc, aside=None, backup=backup, violations=violations)
        try:
            data, found = _read_regular(aside)
        except OSError:
            data, found = None, None
        if (found, data) != (identity, declaration):
            return self._put_back(aside, backup)
        try:
            if backup is not None:
                os.link(backup, self.destination)  # exclusive: never over a file that appeared
        except FileExistsError:
            return self._changed("D", backup, "while it was being taken back", aside=aside)
        except OSError as exc:
            return self._not_restored(exc, aside=aside, backup=backup, violations=violations)
        notes = []
        for path in (aside, backup):
            if path is not None and (reason := _unlink(path)):
                notes.append(f"[WARN] {path} could not be removed ({reason})")
        try:
            _sync_directory(self.package)
        except OSError as exc:
            notes.append(f"[WARN] durability=unconfirmed after the restore ({exc})")
        return _Stop(
            EXIT_ROLLED_BACK,
            f"[FAIL] the written {DECLARATION_NAME} did not verify; this run's change was taken back"
            + (
                " (the original file, same inode, is back)"
                if backup is not None
                else " (the declaration it created was removed)"
            ),
            *violations,
            *notes,
        )

    def _put_back(self, aside: Path, backup: Path | None) -> _Stop:
        """What was at D is not what this run wrote: give it back exactly as it was."""
        try:
            os.link(aside, self.destination)
        except OSError as exc:
            code = EXIT_CHANGED if isinstance(exc, FileExistsError) else EXIT_RESTORE_FAILED
            return _Stop(
                code,
                f"[FAIL] {DECLARATION_NAME} was changed by another process and could not be "
                f"put back ({type(exc).__name__}: {exc})",
                f"state: the other process's file is kept at {aside}; {self.destination} is "
                + ("another file" if os.path.lexists(self.destination) else "absent"),
                *([f"state: the original {DECLARATION_NAME} is kept at {backup}"] if backup else []),
                "inspect the package before using it",
            )
        stop = self._changed("D", backup, "while it was being taken back")
        if reason := _unlink(aside):
            stop.lines += (f"[WARN] {aside} could not be removed ({reason})",)
        return stop

    def _not_restored(self, exc, *, aside, backup, violations) -> _Stop:
        where = f"this run's unverified declaration is at {aside}" if aside else (
            f"{self.destination} still holds the declaration this run wrote, unverified"
        )
        return _Stop(
            EXIT_RESTORE_FAILED,
            f"[FAIL] the written {DECLARATION_NAME} did not verify and could not be taken back "
            f"({type(exc).__name__}: {exc})",
            f"state: {where}",
            *([f"state: the original {DECLARATION_NAME} is kept at {backup}"] if backup else []),
            "restore it by hand before using the package",
            *violations,
        )

    def _report(self, old: _Existing | None) -> list[str]:
        for line in self.warnings:
            print(line, file=sys.stderr)
        return [
            f"[OK] wrote {self.destination}" + (" (replaced)" if old is not None else ""),
            f"declaration_sha256={self.final.declaration_sha256}",
            f"exclusions_file={EXCLUSIONS_NAME} exclusions_sha256={self.final.exclusions_sha256} "
            f"entries={self.final.entries}",
            "verified: serving policy APPLY (required, no pin) at the time of this run; "
            "the service re-verifies at every start",
            "durability=" + ("unconfirmed" if self.durability_unconfirmed else "fsynced"),
            "the pin is the declaration_sha256 above (DASK_CORPUS_SERVING_POLICY_SHA256)",
        ]


def generate(package: Path, *, overwrite: bool, lock_timeout: float) -> list[str]:
    with _locked(package, lock_timeout):
        return _Generation(package, _records(package)).run(overwrite=overwrite)


def check(package: Path, *, lock_timeout: float) -> list[str]:
    with _locked(package, lock_timeout):
        records = _records(package)
        resolution = judge(package, records)
        if resolution.outcome is not PolicyOutcome.APPLY:
            raise _refusal(resolution, f"[FAIL] {DECLARATION_NAME} is not valid for this package")
        try:
            written = _read_regular(package / DECLARATION_NAME)[0]
        except OSError as exc:
            raise _Stop(
                EXIT_IO, f"[FAIL] the package files could not be read again ({type(exc).__name__}: {exc})"
            ) from exc
        sha256, entries = resolution.exclusions_sha256, resolution.entries
        canonical = written == declaration_bytes(sha256, entries)
        return [
            f"[OK] {DECLARATION_NAME} is valid: serving policy APPLY (required, no pin)",
            f"declaration_sha256={resolution.declaration_sha256}",
            f"exclusions_file={EXCLUSIONS_NAME} exclusions_sha256={sha256} entries={entries}",
            "declaration bytes: "
            + ("as this tool writes them" if canonical else "valid, written otherwise"),
        ]


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("package", help="the corpus package directory (contains manifest.jsonl)")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--overwrite", action="store_true", help=f"replace an existing {DECLARATION_NAME}"
    )
    mode.add_argument(
        "--check", action="store_true", help=f"judge the existing {DECLARATION_NAME}; write nothing"
    )
    parser.add_argument(
        "--lock-timeout",
        type=float,
        default=5.0,
        metavar="SECONDS",
        help="how long to wait for another run on the same package (default 5; 0 = do not wait)",
    )
    args = parser.parse_args(argv)
    if args.lock_timeout < 0:
        parser.error("--lock-timeout must not be negative")
    try:
        package = _package(args.package)
        if args.check:
            lines = check(package, lock_timeout=args.lock_timeout)
        else:
            lines = generate(package, overwrite=args.overwrite, lock_timeout=args.lock_timeout)
    except _Stop as stop:
        for line in stop.lines:
            print(line, file=sys.stderr)
        return stop.code
    except OSError as exc:  # a file-system failure no step above expected
        print(
            f"[FAIL] unexpected file-system error ({type(exc).__name__}: {exc}); "
            "the package may have been changed: inspect it",
            file=sys.stderr,
        )
        return EXIT_IO
    for line in lines:
        print(line)
    return EXIT_OK


if __name__ == "__main__":
    raise SystemExit(main())
