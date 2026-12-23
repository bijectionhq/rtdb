"""Read each Rust source of the census once, and keep what was read between runs.

`Sources` answers a file's record: whatever `read(text)` makes of its text alone. A record is
kept under the git blob id of the content, so an edit reads the edited files again and a
checkout of another commit reads what it changed. New records are read by a pool of processes.
`Results` keeps whole answers, each under the identity of every input it was made from.

Both live in `.cache/census-v1` of the repository, which git ignores, and their file names hold
the digest of the engine: the bytes of the scripts beside this one and of the scope file. A
changed rule or a new Python therefore finds nothing. Deleting the directory loses only time,
and a file that cannot be read counts as absent. The files are pickles this tool wrote:
never copy one in from elsewhere.
"""

from __future__ import annotations

import hashlib
import multiprocessing
import os
import pickle
import subprocess
import sys
import tempfile
from concurrent.futures import Future, ProcessPoolExecutor
from pathlib import Path

DIRECTORY = ".cache/census-v1"
# Below this many bytes of new source a pool costs more than it saves.
POOL_BYTES = 1_000_000
BATCH_BYTES = 400_000
KEPT_RESULTS = 4


def engine_digest(*paths: Path) -> str:
    """The identity of the code and the settings that every kept value depends on."""
    digest = hashlib.sha256(repr((sys.version_info[:3], sys.implementation.name)).encode())
    for path in paths:
        data = path.read_bytes()
        digest.update(f"{path.name} {len(data)}\n".encode())
        digest.update(data)
    return digest.hexdigest()[:24]


def blob_id(data: bytes) -> str:
    """Git's id of a file with this content."""
    return hashlib.sha1(b"blob %d\0" % len(data) + data, usedforsecurity=False).hexdigest()


def git(root: Path, *arguments: str) -> list[str]:
    out = subprocess.run(["git", *arguments], cwd=root, capture_output=True, check=True).stdout
    return [entry for entry in out.decode("utf-8", "surrogateescape").split("\0") if entry]


def identities(root: Path, *patterns: str) -> dict[str, str]:
    """The blob id of every file under `patterns` that git tracks or would add.

    Git compares each file with its index, so only a file that may differ from it is read
    here. A file marked skip-worktree or assume-unchanged is read too: git does not look at it.
    """
    found: dict[str, str] = {}
    read = set(git(root, "diff-files", "-z", "--name-only", "--", *patterns))
    read.update(git(root, "ls-files", "-z", "--others", "--exclude-standard", "--", *patterns))
    for entry in git(root, "ls-files", "-z", "-v", "-s", "--", *patterns):
        about, path = entry.split("\t", 1)
        tag, _, blob, stage = about.split(" ")
        if tag != "H" or stage != "0" or len(blob) != 40:
            read.add(path)
        else:
            found[path] = blob
    for path in read:
        found.pop(path, None)
        if (file := root / path).is_file():
            found[path] = blob_id(file.read_bytes())
    return found


def load(path: Path):
    """A kept value, or None when there is none that can be read."""
    try:
        with path.open("rb") as file:
            return pickle.load(file)
    except Exception:  # noqa: BLE001  a damaged cache is an empty one
        return None


def save(path: Path, value) -> None:
    """Keep `value` under `path`, whole or not at all. A tree that cannot be written keeps nothing."""
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        handle, name = tempfile.mkstemp(dir=path.parent, prefix=".new-")
        try:
            with os.fdopen(handle, "wb") as file:
                pickle.dump(value, file, protocol=5)
            os.replace(name, path)
        except BaseException:
            os.unlink(name)
            raise
    except OSError:
        pass


def prune(directory: Path, pattern: str, keep: int) -> None:
    """Drop all but the `keep` newest files of one kind."""
    aged = []
    for path in directory.glob(pattern):
        try:
            aged.append((path.stat().st_mtime, path))
        except OSError:
            continue
    for _, path in sorted(aged, reverse=True)[keep:]:
        path.unlink(missing_ok=True)


def read_batch(read, root: str, paths: list[str]) -> list[tuple[str, tuple[bytes, ...]]]:
    """The id and the record of each file, both of the bytes that were read here."""
    out = []
    for path in paths:
        data = (Path(root) / path).read_bytes()
        text = data.decode("utf-8", "replace").replace("\r\n", "\n").replace("\r", "\n")
        out.append((blob_id(data), read(text)))
    return out


class Sources:
    """The records of a repository's Rust files. `read` is a module-level function from a file's
    text to a tuple of pickles, one for each part that is loaded by itself."""

    def __init__(self, root: Path, read, engine: str | None = None):
        """Without an `engine` nothing is kept: a tree that git does not track, or `--no-cache`."""
        self.root, self.read = root, read
        self.kept = root / DIRECTORY / f"files-{engine}.pickle" if engine else None
        self.blobs: dict[str, str] = {}
        self.records: dict[str, tuple[bytes, ...]] = {}

    def prepare(self, paths: list[str]) -> None:
        """Have a record for each of `paths`."""
        if self.kept:
            tracked = identities(self.root, "*.rs")
            self.records = load(self.kept) or {}
        else:
            tracked = {}
        self.blobs = {path: tracked.get(path) or blob_id((self.root / path).read_bytes()) for path in paths}
        missing: dict[str, str] = {}
        for path in paths:
            if self.blobs[path] not in self.records:
                missing.setdefault(self.blobs[path], path)
        if not missing:
            return
        read = dict(zip(missing, self.fresh(list(missing.values()))))
        self.records.update(read.values())
        # A file that was edited in between has the id of what was read of it.
        self.blobs = {path: read[blob][0] if blob in read else blob for path, blob in self.blobs.items()}
        if self.kept:
            live = {*tracked.values(), *self.blobs.values()}
            save(self.kept, {blob: record for blob, record in self.records.items() if blob in live})
            prune(self.kept.parent, "files-*.pickle", 2)

    def fresh(self, paths: list[str]) -> list[tuple[str, tuple[bytes, ...]]]:
        """The ids and records of `paths`, in their order."""
        sizes = {path: (self.root / path).stat().st_size for path in paths}
        workers = min(os.cpu_count() or 1, sum(sizes.values()) // POOL_BYTES + 1)
        if workers < 2 or "fork" not in multiprocessing.get_all_start_methods():
            return read_batch(self.read, str(self.root), paths)
        batches, size = [[]], 0
        for path in sorted(paths, key=lambda p: -sizes[p]):
            if size > BATCH_BYTES:
                batches.append([])
                size = 0
            batches[-1].append(path)
            size += sizes[path]
        done: dict[str, tuple[str, tuple[bytes, ...]]] = {}
        with ProcessPoolExecutor(workers, multiprocessing.get_context("fork")) as pool:
            running = [pool.submit(read_batch, self.read, str(self.root), batch) for batch in batches]
            for batch, answer in zip(batches, running):
                done.update(zip(batch, answer.result()))
        return [done[path] for path in paths]

    def part(self, path: str, number: int):
        """One part of a file's record, a new object at each call."""
        return pickle.loads(self.records[self.blobs[path]][number])


_shared = None


def _call(function, argument):
    return function(_shared, argument)


class Aside:
    """Processes that work on this one's memory as it is at the first `submit`.

    A function is called with `shared` and one argument; only the argument and the answer are
    sent. No other thread may run when the first one is submitted, so close one `Aside` before
    the next."""

    def __init__(self, workers: int, shared):
        self.workers, self.shared, self.pool = workers, shared, None

    def __enter__(self):
        global _shared
        _shared = self.shared
        if "fork" in multiprocessing.get_all_start_methods():
            self.pool = ProcessPoolExecutor(self.workers, multiprocessing.get_context("fork"))
        return self

    def submit(self, function, argument) -> Future:
        if self.pool:
            return self.pool.submit(_call, function, argument)
        done = Future()
        done.set_result(function(self.shared, argument))
        return done

    def __exit__(self, *failure):
        global _shared
        _shared = None
        if self.pool:
            self.pool.shutdown(cancel_futures=bool(failure[0]))


class Results:
    """Whole answers, each under the identity of all its inputs."""

    def __init__(self, root: Path, engine: str | None):
        self.directory, self.engine = root / DIRECTORY, engine

    def of(self, name: str, inputs, compute):
        """The answer of `compute()`, or the kept one that was made from equal inputs. `inputs()` is
        asked again afterwards: an answer made while a file was edited is not kept."""
        if not self.engine:
            return compute()
        before = inputs()
        key = hashlib.sha256(repr((self.engine, name, before)).encode("utf-8", "surrogateescape")).hexdigest()[:24]
        path = self.directory / f"{name}-{key}.pickle"
        if (kept := load(path)) is not None:
            os.utime(path)
            return kept[0]
        answer = compute()
        if inputs() == before:
            save(path, (answer,))
            prune(self.directory, f"{name}-*.pickle", KEPT_RESULTS)
        return answer
