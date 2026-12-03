"""FTP client for downloading STDF files."""

import ftplib
import gzip
import shutil
import fnmatch
import zlib
from pathlib import Path
from typing import Generator

from .config import FTPConfig


class CorruptDownloadError(Exception):
    """A downloaded file is unusable (could not be decompressed, or empty).

    Carries the remote path so the caller can delete the file and record it
    in the sync history instead of aborting the whole run.
    """

    def __init__(self, remote_path: str, reason: str, compressed_path: Path | None = None):
        super().__init__(f"{Path(remote_path).name}: {reason}")
        self.remote_path = remote_path
        self.reason = reason
        self.compressed_path = compressed_path


class FTPClient:
    """FTP client for STDF file retrieval."""

    def __init__(self, config: FTPConfig):
        self.config = config
        self._ftp: ftplib.FTP | None = None

    def connect(self) -> None:
        """Connect to FTP server."""
        self._ftp = ftplib.FTP()
        self._ftp.connect(self.config.host, self.config.port)
        self._ftp.login(self.config.username, self.config.password)

    def disconnect(self) -> None:
        """Disconnect from FTP server."""
        if self._ftp:
            try:
                self._ftp.quit()
            except Exception:
                pass
            self._ftp = None

    def __enter__(self):
        self.connect()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.disconnect()
        return False

    def list_directories(self, path: str = "/") -> list[str]:
        """List directories in the given path."""
        if self._ftp is None:
            raise RuntimeError("Not connected to FTP server")

        dirs = []
        try:
            self._ftp.cwd(path)
            items = []
            self._ftp.retrlines("LIST", items.append)

            for item in items:
                # Parse FTP LIST output
                parts = item.split()
                if len(parts) >= 9 and item.startswith("d"):
                    # Directory
                    name = " ".join(parts[8:])
                    dirs.append(name)
        except ftplib.error_perm:
            pass

        return dirs

    def list_stdf_files(
        self,
        path: str | None = None,
        products: list[str] | None = None,
        test_types: list[str] | None = None,
    ) -> Generator[tuple[str, str, str, str], None, None]:
        """
        List STDF files matching filters.

        Args:
            path: Base path to search
            products: List of product names to filter (None = all)
            test_types: List of test types (CP, FT) to filter

        Yields:
            Tuple of (full_path, product, test_type, filename)
        """
        if self._ftp is None:
            raise RuntimeError("Not connected to FTP server")

        base_path = path or self.config.base_path

        # Get product directories
        product_dirs = self.list_directories(base_path)

        for product in product_dirs:
            # Filter by product if specified
            if products and product not in products:
                continue

            product_path = f"{base_path}/{product}".replace("//", "/")

            # Get test type directories (CP, FT, etc.)
            test_type_dirs = self.list_directories(product_path)

            for test_type_dir in test_type_dirs:
                # Filter by test type prefix if specified (CP matches CP, CP1, CP2, etc.)
                if test_types:
                    matched = False
                    for tt in test_types:
                        if test_type_dir.upper().startswith(tt.upper()):
                            matched = True
                            break
                    if not matched:
                        continue

                test_type_path = f"{product_path}/{test_type_dir}"

                # Get lot directories
                lot_dirs = self.list_directories(test_type_path)

                for lot in lot_dirs:
                    lot_path = f"{test_type_path}/{lot}"

                    # List files in lot directory
                    try:
                        files = self._ftp.nlst(lot_path)
                    except ftplib.error_perm:
                        continue

                    for file_path in files:
                        filename = Path(file_path).name
                        for pattern in self.config.patterns:
                            if fnmatch.fnmatch(filename.lower(), pattern.lower()):
                                # Return actual test_type_dir (CP1, CP2) not the filter (CP)
                                yield file_path, product, test_type_dir, filename
                                break

    def download_file(
        self,
        remote_path: str,
        local_dir: Path,
        decompress: bool = True,
    ) -> Path:
        """
        Download a file from FTP server.

        Args:
            remote_path: Path on FTP server
            local_dir: Local directory to save to
            decompress: Whether to decompress .gz files

        Returns:
            Path to downloaded file
        """
        if self._ftp is None:
            raise RuntimeError("Not connected to FTP server")

        local_dir.mkdir(parents=True, exist_ok=True)

        filename = Path(remote_path).name
        local_path = local_dir / filename

        # Download file. A transfer that dies mid-RETR leaves a partial file;
        # for a non-gz .stdf nothing downstream would notice, and `ingest-all`
        # would silently ingest the truncated data. Remove it on any failure.
        try:
            with open(local_path, "wb") as f:
                self._ftp.retrbinary(f"RETR {remote_path}", f.write)
        except Exception:
            local_path.unlink(missing_ok=True)
            raise

        # Decompress if needed
        if decompress and filename.endswith(".gz"):
            decompressed_path = local_dir / filename[:-3]

            try:
                with gzip.open(local_path, "rb") as f_in:
                    with open(decompressed_path, "wb") as f_out:
                        shutil.copyfileobj(f_in, f_out)
            except (gzip.BadGzipFile, EOFError, zlib.error) as e:
                # Never leave the half-written .stdf behind: it looks like a
                # complete file to `ingest-all` and would be ingested silently.
                decompressed_path.unlink(missing_ok=True)
                raise CorruptDownloadError(
                    remote_path, f"{type(e).__name__}: {e}", compressed_path=local_path
                ) from e

            # gzip accepts a 0-byte input without error
            if decompressed_path.stat().st_size == 0:
                decompressed_path.unlink()
                raise CorruptDownloadError(
                    remote_path, "empty file (0 bytes)", compressed_path=local_path)

            # Remove compressed file
            local_path.unlink()
            return decompressed_path

        if local_path.stat().st_size == 0:
            raise CorruptDownloadError(
                remote_path, "empty file (0 bytes)", compressed_path=local_path)
        return local_path


