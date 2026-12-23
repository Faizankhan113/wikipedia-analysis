"""Read immutable CSV parts published by Spark's append-only file sink."""

import csv
import io
import json
import math
import re
from bisect import bisect_left, insort
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import Lock
from urllib.parse import unquote, urlsplit


HEADER = ["start_time", "end_time", "total", "bot%", "human%"]
WINDOW = timedelta(seconds=10)


def timestamp(value):
    date = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if date.tzinfo is None:  # Dashboard date/time inputs are explicitly UTC.
        return date.replace(tzinfo=timezone.utc)
    return date.astimezone(timezone.utc)


@dataclass(frozen=True)
class Window:
    start: datetime
    end: datetime
    total: int
    bot: float
    human: float


def parse_part(data):
    if not data.strip():
        return []
    reader = csv.reader(io.StringIO(data.decode("utf-8-sig")), strict=True)
    if next(reader, None) != HEADER:
        raise ValueError("Unexpected Spark CSV header")

    windows = []
    for start, end, total, bot, human in reader:
        row = Window(timestamp(start), timestamp(end), int(total), float(bot), float(human))
        if (row.end - row.start != WINDOW or row.start.second % 10 or row.start.microsecond
                or not 0 <= row.total < 2**63
                or not 0 <= row.bot <= 100 or not 0 <= row.human <= 100
                or not math.isclose(row.bot + row.human, 100 if row.total else 0, abs_tol=0.11)):
            raise ValueError("Invalid Spark window")
        windows.append(row)
    return windows


def manifest_parts(path):
    # A compact log repeats earlier adds. Parse the whole manifest before using any.
    lines = path.read_text(encoding="utf-8").splitlines()
    if not lines or lines[0] != "v1":
        raise ValueError("Invalid Spark manifest")
    parts = {}
    for line in lines[1:]:
        entry = json.loads(line)
        if entry["action"] != "add" or entry.get("isDir"):
            continue
        # Spark runs in Docker. Only resolve flat part filenames under the host mount.
        uri = unquote(urlsplit(entry["path"]).path)
        parent, _, name = uri.rpartition("/")
        if (parent.endswith("/output_csv") and re.fullmatch(r"part-[\w.-]+\.csv", name)
                and isinstance(entry["size"], int) and entry["size"] >= 0):
            parts[name] = entry["size"]
    return parts


class SparkCache:
    def __init__(self, directory):
        self.directory = Path(directory)
        self.lock = Lock()
        self.logs = set()
        self.pending = {}
        self.processed = set()
        self.invalid = {}
        self.starts = []
        self.windows = {}
        self.refresh()

    def _discover(self):
        try:
            logs = [p for p in (self.directory / "_spark_metadata").iterdir()
                    if re.fullmatch(r"\d+(?:\.compact)?", p.name) and p.name not in self.logs]
        except OSError:
            return

        for log in sorted(logs, key=lambda p: int(p.stem), reverse=True):
            try:
                parts = manifest_parts(log)
            except (OSError, ValueError, KeyError, TypeError, AttributeError):
                continue  # Retry an unreadable or incomplete manifest on the next poll.
            self.logs.add(log.name)
            for name, size in parts.items():
                if name not in self.processed:
                    self.pending[name] = size
            if log.suffix == ".compact":
                # This snapshot includes all earlier batches in this append-only sink.
                self.logs.update(p.name for p in logs if int(p.stem) < int(log.stem))
                break

    def refresh(self):
        with self.lock:
            self._discover()
            for name, size in list(self.pending.items()):
                path = self.directory / name
                try:
                    stat = path.stat()
                    if stat.st_size != size or self.invalid.get(name) == stat.st_mtime_ns:
                        continue
                    data = path.read_bytes()
                    if len(data) != size:
                        continue
                    rows = parse_part(data)
                except OSError:
                    continue  # The host mount may lag behind the commit log.
                except (ValueError, OverflowError, csv.Error):
                    self.invalid[name] = stat.st_mtime_ns
                    continue

                for row in rows:
                    # Spark groups solely by window, so keep the first valid copy seen.
                    if row.start not in self.windows:
                        insort(self.starts, row.start)
                        self.windows[row.start] = row
                self.processed.add(name)
                del self.pending[name]
                self.invalid.pop(name, None)

    def snapshot(self, start=None, end=None, limit=None):
        self.refresh()
        with self.lock:
            first = bisect_left(self.starts, start) if start else 0
            last = bisect_left(self.starts, end) if end else len(self.starts)
            if limit:
                first = max(first, last - limit)
            rows = [self.windows[t] for t in self.starts[first:last]]
            latest = self.windows[self.starts[-1]].end if self.starts else None
            return rows, latest, len(self.starts)
