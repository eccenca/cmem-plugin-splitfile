"""Split grouped prefix"""

import logging
import ntpath
import time
from collections.abc import Callable
from pathlib import Path
from typing import IO, Any

log = logging.getLogger(__name__)

DEFAULT_CHUNK_SIZE = 1_000_000  # 1 MB
SPLIT_DELIMITER = "_"
ZERO_FILL = 4
MIN_ZERO_FILL = 1
MAX_ZERO_FILL = 10


class ZeroFillOutOfRangeError(Exception):
    """Zero-fill out of range exception"""


class GroupTooLargeError(ValueError):
    """A group of lines with the same prefix does not fit into one file"""

    def __init__(self, prefix: bytes) -> None:
        super().__init__(
            f'Group with prefix "{prefix.decode(errors="ignore")}" exceeds max file size.'
        )


class SplitGroupedPrefix:
    """Split ordered file and group lines with the same prefix (first word)"""

    def __init__(self, inputfile: str, outputdir: str) -> None:
        if not Path(inputfile).exists():
            raise FileNotFoundError(f'Given input file path "{inputfile}" does not exist.')
        if not Path(outputdir).is_dir():
            raise NotADirectoryError(
                f'Given output directory path "{outputdir}" is not a valid directory.'
            )
        self._terminate = False
        self._inputfile = inputfile
        self._outputdir = outputdir
        self._splitdelimiter = SPLIT_DELIMITER
        self._splitzerofill = ZERO_FILL
        self._starttime = time.time()

        # State of a running split
        self._splitnum = 0
        self._outfile: IO[bytes] | None = None
        self._outfile_path: Path | None = None
        self._current_size = 0
        self._callback: Callable[[str, int], Any] | None = None

    @property
    def terminate(self) -> bool:
        """Terminate flag"""
        return self._terminate

    @terminate.setter
    def terminate(self, value: bool) -> None:
        self._terminate = value

    @property
    def inputfile(self) -> str:
        """Return input file path"""
        return self._inputfile

    @property
    def outputdir(self) -> str:
        """Return output directory path"""
        return self._outputdir

    @property
    def splitdelimiter(self) -> str:
        """Return delimiter"""
        return self._splitdelimiter

    @splitdelimiter.setter
    def splitdelimiter(self, value: str) -> None:
        self._splitdelimiter = value

    @property
    def splitzerofill(self) -> int:
        """Return zero fill"""
        return self._splitzerofill

    @splitzerofill.setter
    def splitzerofill(self, value: int) -> None:
        if not MIN_ZERO_FILL <= value <= MAX_ZERO_FILL:
            raise ZeroFillOutOfRangeError(
                f"Zero fill must be between {MIN_ZERO_FILL} and {MAX_ZERO_FILL}."
            )
        self._splitzerofill = value

    def _getnextsplit(self, splitnum: int) -> str:
        filename = ntpath.split(self.inputfile)[1]
        fname, ext = ntpath.splitext(filename)
        zsplitnum = format(splitnum, "0" + str(self.splitzerofill))
        return f"{fname}{self.splitdelimiter}{zsplitnum}{ext}"

    def _endprocess(self) -> None:
        endtime = time.time()
        runtime = int((endtime - self._starttime) / 60)
        log.info(f"Process completed in {runtime} min(s)")

    def _open_outfile(self) -> IO[bytes]:
        """Open the next split file"""
        self._outfile_path = Path(self.outputdir) / self._getnextsplit(self._splitnum)
        self._outfile = self._outfile_path.open("wb")
        self._current_size = 0
        return self._outfile

    def _close_outfile(self, truncate_to: int | None = None) -> None:
        """Close the current split file, optionally cut back to a size, and report it"""
        if self._outfile is None or self._outfile_path is None:
            return
        if truncate_to is not None:
            self._outfile.truncate(truncate_to)
        self._outfile.close()
        self._outfile = None
        if self._callback:
            self._callback(str(self._outfile_path), self._outfile_path.stat().st_size)
        self._splitnum += 1

    def _discard_outfile(self) -> None:
        """Close the current split file without reporting it"""
        if self._outfile is not None:
            self._outfile.close()
            self._outfile = None

    def bygroupedprefix(
        self, maxsize: int, splitnum: int = 1, callback: Callable[[str, int], Any] | None = None
    ) -> None:
        """Streaming split, keeping groups intact, packing multiple groups per file if possible

        Lines are written to the current file as they are read. When a group turns out
        not to fit into the rest of the current file, the file is cut back to where the
        group started, and the group is read again from the input into a new file. This
        keeps every group in one file without holding a group in memory.
        """
        self._splitnum = splitnum
        self._callback = callback
        self._current_size = 0
        try:
            with Path(self.inputfile).open("rb") as infile:
                self._split_stream(infile, maxsize)
        except BaseException:
            self._discard_outfile()
            raise
        self._close_outfile()
        self._endprocess()

    def _split_stream(self, infile: IO[bytes], maxsize: int) -> None:
        """Write the lines of the input to split files, moving groups that do not fit"""
        current_prefix: bytes | None = None
        group_start_in = 0  # offset of the first line of the current group in the input
        group_start_out = 0  # size of the current file before the current group
        group_size = 0
        while not self.terminate:
            position = infile.tell()
            line = infile.readline()
            if not line:
                return
            if not line.strip():
                continue

            prefix = line.split(None, 1)[0]
            if prefix != current_prefix:
                current_prefix = prefix
                group_start_in = position
                group_start_out = self._current_size
                group_size = 0

            group_size += len(line)
            if group_size > maxsize:
                raise GroupTooLargeError(prefix)

            outfile = self._outfile or self._open_outfile()
            if self._current_size + len(line) > maxsize:
                # The group does not fit into the rest of this file. Since the group
                # alone fits into maxsize, it started after other groups in this file
                # (group_start_out > 0): cut it off here and write it to a new file.
                self._close_outfile(truncate_to=group_start_out)
                self._open_outfile()
                infile.seek(group_start_in)
                group_start_out = 0
                group_size = 0
                continue

            outfile.write(line)
            self._current_size += len(line)
        log.info("Terminate flag set. Stopping split.")
