"""Sync manager for tracking downloaded and ingested STDF files."""

import json
from datetime import datetime
from pathlib import Path
from typing import Optional

from .atomic import atomic_write_json

# fetch downloads a broken file this many times, then leaves it alone
MAX_CORRUPT_ATTEMPTS = 5


class SyncManager:
    """Manages sync history for FTP downloads."""

    def __init__(self, history_file: Path):
        """
        Initialize sync manager.

        Args:
            history_file: Path to JSON history file
        """
        self.history_file = history_file
        self._history: dict = {"files": {}, "corrupt": {}}
        self._load()

    def _load(self) -> None:
        """Load history from file."""
        if self.history_file.exists():
            try:
                with open(self.history_file, "r", encoding="utf-8") as f:
                    self._history = json.load(f)
            except (json.JSONDecodeError, IOError):
                self._history = {"files": {}, "corrupt": {}}
        # "corrupt" was added later; histories written before then lack it.
        self._history.setdefault("files", {})
        self._history.setdefault("corrupt", {})

    def _save(self) -> None:
        """Save history atomically."""
        atomic_write_json(self.history_file, self._history)

    def is_downloaded(self, remote_path: str) -> bool:
        """
        Check if a file has already been downloaded.

        Args:
            remote_path: Remote file path

        Returns:
            True if file has been downloaded
        """
        return remote_path in self._history["files"]

    def save(self) -> None:
        """Persist the in-memory history (call after batched save=False marks)."""
        self._save()

    def mark_downloaded(
        self,
        remote_path: str,
        local_path: Path,
        product: str,
        test_type: str,
        file_size: Optional[int] = None,
        save: bool = True,
    ) -> None:
        """
        Mark a file as downloaded.

        Args:
            remote_path: Remote file path
            local_path: Local file path
            product: Product name
            test_type: Test type (CP/FT)
            file_size: File size in bytes; stat()ed from local_path when omitted
            save: False to defer the (whole-file) JSON write — batch callers
                pass False in the loop and call save() once at the end, instead
                of rewriting the entire history per file (O(N^2)).
        """
        if file_size is None and local_path.exists():
            try:
                file_size = local_path.stat().st_size
            except OSError:
                file_size = None
        self._history["files"][remote_path] = {
            "product": product,
            "test_type": test_type,
            "local_path": str(local_path),
            "downloaded_at": datetime.now().isoformat(),
            "file_size": file_size,
            "ingested": False,
        }
        if save:
            self._save()

    def mark_ingested(self, remote_path: str, save: bool = True) -> None:
        """
        Mark a file as ingested.

        Args:
            remote_path: Remote file path
            save: False to defer the JSON write (see mark_downloaded)
        """
        if remote_path in self._history["files"]:
            self._history["files"][remote_path]["ingested"] = True
            self._history["files"][remote_path]["ingested_at"] = datetime.now().isoformat()
            self._history["corrupt"].pop(remote_path, None)  # fixed at the source
            if save:
                self._save()

    def get_pending_ingest(self) -> list[tuple[str, Path, str, str]]:
        """
        Get files that have been downloaded but not ingested.

        Returns:
            List of tuples (remote_path, local_path, product, test_type)
        """
        pending = []
        for remote_path, entry in self._history["files"].items():
            if not entry.get("ingested", False):
                pending.append((
                    remote_path,
                    Path(entry["local_path"]),
                    entry["product"],
                    entry["test_type"],
                ))
        return pending

    def get_downloaded_count(self) -> int:
        """Get count of downloaded files."""
        return len(self._history["files"])

    # ── corrupt files ─────────────────────────────────────────────────────
    #
    # Broken at the source (bad gzip stream, empty, truncated STDF): reading the
    # local copy again cannot help, but the source may re-export the file under
    # the same name. So it is taken out of "files" and downloaded again by later
    # runs, up to MAX_CORRUPT_ATTEMPTS; after that fetch skips it silently.

    def is_corrupt(self, remote_path: str) -> bool:
        """Check if a file is recorded as broken."""
        return remote_path in self._history["corrupt"]

    def is_abandoned(self, remote_path: str) -> bool:
        """Check if a broken file has used up its attempts."""
        entry = self._history["corrupt"].get(remote_path)
        return entry is not None and entry.get("attempts", 1) >= MAX_CORRUPT_ATTEMPTS

    def mark_corrupt(
        self,
        remote_path: str,
        product: str,
        test_type: str,
        error: str,
    ) -> int:
        """Record one failed attempt at a broken file. Returns the attempt count.

        Cleared by a successful ingest (mark_ingested) or `clear_corrupt()`.
        """
        now = datetime.now().isoformat()
        old = self._history["corrupt"].get(remote_path)
        attempts = old.get("attempts", 1) + 1 if old else 1
        self._history["corrupt"][remote_path] = {
            "product": product,
            "test_type": test_type,
            "error": error,
            "attempts": attempts,
            "first_detected_at": old.get("first_detected_at", old["detected_at"]) if old else now,
            "detected_at": now,
        }
        entry = self._history["files"].get(remote_path)
        if entry is not None and not entry.get("ingested", False):
            del self._history["files"][remote_path]  # download it again next time
        self._save()
        return attempts

    def get_corrupt(self) -> list[dict]:
        """List broken files, each entry including its remote_path."""
        return [
            {"remote_path": remote_path, **entry}
            for remote_path, entry in self._history["corrupt"].items()
        ]

    def get_abandoned(self) -> list[dict]:
        """Broken files fetch no longer tries."""
        return [e for e in self.get_corrupt()
                if self.is_abandoned(e["remote_path"]) and not self.is_downloaded(e["remote_path"])]

    def clear_corrupt(self, remote_path: Optional[str] = None) -> int:
        """Forget broken files so they are retried. Returns the count cleared."""
        if remote_path is None:
            cleared = len(self._history["corrupt"])
            self._history["corrupt"] = {}
        else:
            cleared = 1 if self._history["corrupt"].pop(remote_path, None) else 0
        if cleared:
            self._save()
        return cleared
