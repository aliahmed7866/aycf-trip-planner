"""Small in-process cache for read-only Manchester status polls.

Retain small plans, Home shortcuts and the most recent direct fare list.
A POST always rereads the authoritative stores. Never cache HTML or credentials.
"""
from collections import OrderedDict
from datetime import datetime, timedelta
import json
from pathlib import Path
from threading import Lock

from feeder_trips import _hours_setting, KIWI_SOURCE, KIWI_TTL
from route_history import history_db_path
from short_trips import BOOKING_CLOSES, BOOKING_OPENS, OBSERVATION_MAX_AGE, UK_ZONE


def _version(path):
    # Include uncheckpointed WAL commits, as in feeder_ranking._history_evidence.
    result = []
    for file in (Path(path), Path(str(path) + '-wal')):
        try:
            stat = file.stat()
        except FileNotFoundError:
            continue
        if stat.st_size:
            result.append((stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns))
    return tuple(result)


def _expiry(report, fares, now):
    # Also bound the age of advisory rankings and arrival windows.
    expiry = now + timedelta(minutes=5)
    wizz_age = timedelta(hours=_hours_setting('AYCF_FEEDER_WIZZ_MAX_AGE_HOURS', 24))
    cash_age = timedelta(hours=_hours_setting('AYCF_FEEDER_FARE_MAX_AGE_HOURS', 6))
    minimum = timedelta(minutes=report['min_transfer_minutes'])

    def before(point):
        nonlocal expiry
        if now <= point < expiry:
            expiry = point

    seen = set()
    for journey in report['opportunities']:
        for leg in journey['legs']:
            if id(leg) in seen:
                continue
            seen.add(id(leg))
            depart = datetime.fromisoformat(leg['departure'])
            checked = datetime.fromisoformat(leg['fetched_at'])
            before(depart - BOOKING_OPENS)
            before(depart - BOOKING_CLOSES)
            before(depart - minimum)
            before(depart - minimum - timedelta(hours=1))
            before(checked + min(wizz_age, OBSERVATION_MAX_AGE))
            before(checked + wizz_age)
    for item in fares:
        for fare in (item, item.get('alternative')):
            if fare:
                before(datetime.fromisoformat(fare['departure']))
                ttl = min(cash_age, KIWI_TTL) if fare['source'] == KIWI_SOURCE else cash_age
                before(datetime.fromisoformat(fare['observed_at']) + ttl)
    return expiry


class ManchesterStatus:
    def __init__(self, db, store):
        self.paths = (getattr(db, 'path', None), store.path)
        self.entries = OrderedDict()
        self.last_fares = None
        self.lock = Lock()

    def version(self, run, now):
        if not run or not all(self.paths):
            return None
        try:
            return (run, now.date(), now.astimezone(UK_ZONE).date(),
                    *(_version(path) for path in (*self.paths, history_db_path())))
        except OSError:
            return None

    @staticmethod
    def key(ctx, values):
        return (json.dumps(ctx['scope'], sort_keys=True, default=str), tuple(sorted(values.items())))

    def get(self, key, version, now):
        with self.lock:
            entry = self.entries.get(key)
            if entry and version == entry['version'] and entry['start'] <= now < entry['expiry']:
                return entry
        return None

    def preview(self, run, now):
        version = self.version(run.get('run_id'), now)
        with self.lock:
            for entry in reversed(self.entries.values()):
                if (entry['preview'] and entry['version'] == version
                        and entry['start'] <= now < entry['expiry']):
                    return entry['preview']
        return None

    def fare_board(self, plan):
        with self.lock:
            if self.last_fares and self.last_fares[0] is plan:
                return self.last_fares[1]
        return None

    def remember(self, key, version, now, report, fares, plan, days, google, kiwi, preview, board):
        if not version or self.version(version[0], now) != version:
            return  # concurrent update, recompute on the next read
        entry = dict(start=now, expiry=_expiry(report, fares, now), version=version,
                     plan=plan, days=days, google=google, kiwi=kiwi, preview=preview)
        with self.lock:
            # One bounded list avoids rebuilding journeys on every filter edit.
            if board is not None and sum(len(day['rows']) for day in board) <= 600:
                self.last_fares = plan, board
            self.entries[key] = entry
            self.entries.move_to_end(key)
            while len(self.entries) > 12:
                self.entries.popitem(last=False)
