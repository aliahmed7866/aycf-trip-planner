"""Durable airport/date observations, reused only on their UTC verification day."""
from collections import Counter
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from itertools import groupby
import json
import threading

from requests import RequestException

from airport_catalog import airport_code
from scanner import Flight, WizzAvailabilityUnknown
from scan_service_errors import pending_route_error


def _observation_today(value, now):
    try:
        observed = datetime.fromisoformat(value)
        if observed.tzinfo is None:
            observed = observed.replace(tzinfo=timezone.utc)
        observed = observed.astimezone(timezone.utc)
        if observed <= now and observed.date() == now.date():
            return observed
    except (TypeError, ValueError, OverflowError):
        pass
    return None


def verified_today(value):
    return _observation_today(value, datetime.now(timezone.utc)) is not None


class DailyVerification:
    def __init__(self, db):
        self.db = db
        self._guard = threading.Lock()
        self._locks = {}
        self._snapshot = None
        self.deferred = {}
        self.retry_pairs = set()
        with db.connect() as conn:
            conn.execute('''CREATE TABLE IF NOT EXISTS daily_airport_checks (
                origin TEXT, destination TEXT, travel_date TEXT,
                checked_at TEXT NOT NULL, flights_json TEXT NOT NULL,
                PRIMARY KEY(origin,destination,travel_date))''')
        self._import_verified_groups()

    @staticmethod
    def key(a, b, day):
        return (airport_code(a) or a, airport_code(b) or b, day.isoformat())

    @classmethod
    def flight_timestamp(cls, conn, flight, day):
        """Read the original airport observation inside the group write transaction."""
        row = conn.execute('''SELECT checked_at FROM daily_airport_checks
            WHERE origin=? AND destination=? AND travel_date=?''',
            cls.key(flight.origin, flight.destination, day)).fetchone()
        return row['checked_at'] if row else None

    def preload(self, jobs):
        """Read just this scan's airport observations before starting workers.

        Only the scan-lock owner opts in. Writes go to SQLite first and then
        refresh the in-memory entry under the same per-airport lock as check().
        """
        snapshot = {self.key(a, b, job[3]): None for job in jobs for a, b in job[6]}
        if snapshot:
            days = {key[2] for key in snapshot}
            with self.db.connect() as conn:
                for row in conn.execute("""SELECT * FROM daily_airport_checks
                        WHERE travel_date BETWEEN ? AND ?""", (min(days), max(days))):
                    key = row['origin'], row['destination'], row['travel_date']
                    if key in snapshot:
                        snapshot[key] = self._decode(row)
        self._snapshot = snapshot

    def missing_keys(self, jobs):
        return {self.key(a, b, job[3]) for job in jobs for a, b in job[6]
                if self.get(a, b, job[3]) is None}

    def get(self, a, b, day):
        key = self.key(a, b, day)
        if self._snapshot is not None and key in self._snapshot:
            hit = self._snapshot[key]
            return hit if hit and verified_today(hit[0]) else None
        with self.db.connect() as conn:
            row = conn.execute('SELECT * FROM daily_airport_checks WHERE origin=? AND destination=? AND travel_date=?', key).fetchone()
        return self._decode(row)

    @staticmethod
    def _decode(row):
        if row is None or not verified_today(row['checked_at']):
            return None
        try:
            flights = []
            items = json.loads(row['flights_json'])
            if not isinstance(items, list):
                return None
            for item in items:
                item['departure'] = datetime.fromisoformat(item['departure'])
                item['arrival'] = datetime.fromisoformat(item['arrival'])
                flights.append(Flight(**item))
            return row['checked_at'], flights
        except (TypeError, ValueError, KeyError):
            return None

    def save(self, a, b, day, flights, observed=None, *, only_if_missing=False):
        flights = list(flights)
        data = []
        for flight in flights:
            item = asdict(flight)
            item.update(departure=flight.departure.isoformat(), arrival=flight.arrival.isoformat())
            data.append(item)
        with self.db.connect() as conn:
            if only_if_missing:
                old = conn.execute('SELECT checked_at FROM daily_airport_checks WHERE origin=? AND destination=? AND travel_date=?', self.key(a,b,day)).fetchone()
                if old and verified_today(old['checked_at']):
                    return
            key = self.key(a, b, day)
            stamp = observed or datetime.now(timezone.utc).isoformat()
            conn.execute('INSERT OR REPLACE INTO daily_airport_checks VALUES (?,?,?,?,?)',
                         (*key, stamp, json.dumps(data)))
        if self._snapshot is not None:
            self._snapshot[key] = (stamp, flights)

    def check(self, client, a, b, day, *, on_live_success=None):
        # Overlapping city groups can contain the same concrete airport pair.
        key = self.key(a, b, day)
        with self._guard:
            lock = self._locks.setdefault(key, threading.Lock())
        with lock:
            retained = self.get(a,b,day)
            if retained is not None:
                return retained[1]
            # A failed physical check may occur in multiple logical groups.
            # Never store failures as empty results or repeat an exhausted
            # request until the next pass. Only scan-scoped instances opt in.
            if key in self.deferred:
                raise WizzAvailabilityUnknown(self.deferred[key])
            try:
                flights = client.check(a, b, day)
            except RequestException as exc:
                error = pending_route_error(exc, a, b, day)
                if self._snapshot is not None and error is not None:
                    self.deferred[key] = str(error)
                raise
            except WizzAvailabilityUnknown:
                if self._snapshot is not None:
                    self.deferred[key] = f'Availability still pending for {a} -> {b} on {day}.'
                raise
            if on_live_success is not None:
                on_live_success()
            self.save(a,b,day,flights)
            return flights

    def group(self, pairs, day):
        observations = [self.get(a,b,day) for a,b in pairs]
        if not observations or any(row is None for row in observations):
            return None
        flights = {(f.flight_code,f.departure,f.arrival,f.origin,f.destination):f
                   for _,rows in observations for f in rows}
        return min(row[0] for row in observations), list(flights.values())

    def order_retry_jobs(self, run_id, jobs):
        """Space previously attempted groups among untouched work on resume.

        Only an incomplete row written during an unfinished pass is a retry hint.
        start_scan also clears completion flags on unvisited rows, without
        changing their timestamps. No hint ever verifies or removes a job.
        """
        self.retry_pairs = set()
        if len(jobs) < 2:
            return jobs
        with self.db.connect() as conn:
            rows = conn.execute("""
                SELECT c.origin, c.destination, c.travel_date, c.fetched_at, MAX(s.id)
                FROM route_checks c
                JOIN scan_runs s ON s.pdf_run_id=c.pdf_run_id
                  AND s.status IN ('failed', 'partial', 'interrupted')
                  AND s.started_at >= date('now')
                  AND c.fetched_at BETWEEN s.started_at AND s.completed_at
                WHERE c.pdf_run_id=? AND c.complete=0
                GROUP BY c.origin, c.destination, c.travel_date, c.fetched_at
            """, (run_id,))
            attempted = {(a, b, day): scan for a, b, day, stamp, scan in rows if verified_today(stamp)}
        # Group only for scheduling. Verification always uses the exact
        # direction, physical airport and travel date. A verified sibling
        # in a city group must not make an unrelated airport look unreliable.
        def remaining_pairs(job):
            pairs = set()
            for a, b in job[6]:
                physical = self.key(a, b, job[3])
                if self._snapshot is None or not self._snapshot.get(physical):
                    pairs.add(tuple(sorted(physical[:2])))
            return pairs

        def key(job):
            return job[1], job[2], job[3].isoformat()

        pairs = {key(job): remaining_pairs(job) for job in jobs}
        self.retry_pairs = {pair for group in attempted for pair in pairs.get(group, ())}
        # A previous reset can leave no historical record. Break up runs
        # that could trip the three-failure stop on a single route anyway.
        space = self.retry_pairs.copy()
        for i in range(2, len(jobs)):
            space.update(pairs[key(jobs[i])] & pairs[key(jobs[i-1])] & pairs[key(jobs[i-2])])
        if not space and not attempted:
            return jobs
        fresh, retry = [], []
        for job in jobs:
            group = key(job)
            # Include other dates and the reverse route. New work inside
            # mixed groups still gets its normal chance.
            related = pairs[group] and pairs[group] <= space
            (retry if group in attempted or related else fresh).append(job)
        # Within one route, rotate to untried dates and then the oldest
        # failures. Otherwise a pause could keep retrying the first dates.
        retry.sort(key=lambda job: (attempted.get(key(job), 0), job[3]))

        # Give each affected route one turn before a second date/direction.
        # Leave repeat checks until unrelated work has been dispatched, even
        # if a user repeatedly chooses Retry stuck checks. Rotate batches when
        # the same route is all that remains.
        seen = Counter()
        later, first = [], []
        for job in retry:
            routes = pairs[key(job)]
            turn = min((seen[pair] for pair in routes), default=0)
            seen.update(routes)
            if turn:
                later.append((turn, job))
            else:
                first.append(job)

        ordered = []
        index = 0
        for job in sorted(first, key=lambda job: job[3]):
            # Give untouched work at least three slots where possible. A
            # later-date retry must also wait for nearer untouched flights.
            end = min(index + 3, len(fresh))
            while end < len(fresh) and fresh[end][3] < job[3]:
                end += 1
            ordered.extend(fresh[index:end])
            index = end
            ordered.append(job)
        ordered.extend(fresh[index:])
        ordered.extend(job for _, job in sorted(later, key=lambda item: (item[0], item[1][3])))
        return ordered

    def restore_groups(self, run_id, jobs, verified):
        """Rebuild complete groups for this publication from today's exact checks.

        Batch local writes only. No transaction remains open during a live
        request, and each live success is still made durable immediately.
        """
        pending, restored = [], []
        for job in jobs:
            if job[1:4] in verified:
                continue
            result = self.group(job[6], job[3])
            if result is None:
                pending.append(job)
            else:
                restored.append((job, *result))
        if restored:
            with self.db.connect() as conn:
                for job, stamp, flights in restored:
                    self.db.replace_route_check(run_id, *job[1:4], flights, checked_pairs=job[6],
                                                observed_at=stamp, flight_timestamp=self.flight_timestamp,
                                                connection=conn)
                    verified[job[1:4]] = len(flights)
        return pending

    @classmethod
    def _coverage(cls, raw, day):
        pairs = json.loads(raw)
        if not isinstance(pairs, list):
            raise ValueError('Missing airport pairs')
        coverage = set()
        for pair in pairs:
            if not (isinstance(pair, list) and len(pair) == 2
                    and all(isinstance(s, str) and s.strip() for s in pair)):
                raise ValueError('Invalid airport pair')
            coverage.add(cls.key(*pair, day))
        return coverage

    @classmethod
    def _group_observations(cls, rows, retained):
        """Split a group only if every row matches its declared coverage."""
        meta = rows[0]
        flights = rows if meta['flight_code'] is not None else []  # empty LEFT JOIN
        if len(flights) != meta['flight_count']:
            return {}
        try:
            day = datetime.fromisoformat(meta['travel_date']).date()
            if day.isoformat() != meta['travel_date']:
                return {}
            coverage = {key: [] for key in cls._coverage(meta['request_pairs_json'], day)}
            if coverage.keys() <= retained:
                return {}
            for f in flights:
                a, b = f['physical_origin'], f['physical_destination']
                if not a or not b:
                    return {}
                # A missing key invalidates even the empty siblings.
                coverage[cls.key(a, b, day)].append(Flight(
                    a, b, f['flight_code'], datetime.fromisoformat(f['departure']),
                    datetime.fromisoformat(f['arrival']), f['departure_text'] or '',
                    f['arrival_text'] or '', f['duration'] or '').to_dict())
            return coverage
        except (TypeError, ValueError, KeyError):
            return {}

    def _import_verified_groups(self):
        """Backfill missing airport checks without opening the DB per route."""
        now = datetime.now(timezone.utc)
        # Allow for ISO timestamps on either side of UTC midnight. The exact
        # UTC date and future-time checks still happen in Python.
        window = ((now.date() - timedelta(days=1)).isoformat(),
                  (now.date() + timedelta(days=2)).isoformat())
        with self.db.connect() as conn:
            retained = {(a, b, day) for a, b, day, stamp in conn.execute('''
                SELECT origin, destination, travel_date, checked_at FROM daily_airport_checks
                WHERE checked_at >= ? AND checked_at < ?''', window)
                if _observation_today(stamp, now)}
            # Keep empty checks and their physical request metadata. Stream
            # one group at a time, matching all four parts of its cache key.
            rows = conn.execute('''
                SELECT c.rowid AS group_id, c.travel_date, c.fetched_at, c.flight_count,
                       c.request_pairs_json, f.physical_origin, f.physical_destination,
                       f.flight_code, f.departure, f.arrival, f.departure_text, f.arrival_text, f.duration
                FROM route_checks c LEFT JOIN route_flights f
                  USING (pdf_run_id, origin, destination, travel_date)
                WHERE c.complete=1 AND c.request_pairs_json IS NOT NULL
                  AND c.fetched_at >= ? AND c.fetched_at < ?
                ORDER BY c.rowid, f.departure''', window)
            pending = {}
            for _, group in groupby(rows, key=lambda row: row['group_id']):
                records = list(group)
                stamp = records[0]['fetched_at']
                observed = _observation_today(stamp, now)
                if not observed:
                    continue
                for key, data in self._group_observations(records, retained).items():
                    if key not in retained and (key not in pending or pending[key][0] < observed):
                        pending[key] = (observed, stamp, data)
            if pending:
                # An airport checked concurrently since the first SELECT wins.
                conn.create_function('verified_today', 1, verified_today)
                conn.executemany('''
                    INSERT INTO daily_airport_checks VALUES (?,?,?,?,?)
                    ON CONFLICT(origin,destination,travel_date) DO UPDATE SET
                        checked_at=excluded.checked_at, flights_json=excluded.flights_json
                    WHERE NOT verified_today(daily_airport_checks.checked_at)''',
                    ((*key, stamp, json.dumps(data)) for key, (_, stamp, data) in pending.items()))


def verified_group_counts(db, run_id, jobs):
    """Match complete route/date rows to the exact plan in one SQLite read."""
    wanted = {(j[1], j[2], j[3].isoformat()): j for j in jobs}
    result = {}
    with db.connect() as conn:
        rows = conn.execute("""
            SELECT c.rowid AS group_id, c.origin, c.destination, c.travel_date,
                   c.fetched_at, c.flight_count, c.request_pairs_json,
                   f.flight_code, f.physical_origin, f.physical_destination,
                   f.departure, f.arrival
            FROM route_checks c LEFT JOIN route_flights f
              USING (pdf_run_id, origin, destination, travel_date)
            WHERE c.pdf_run_id=? AND c.complete=1
            ORDER BY c.rowid""", (run_id,))
        for _, group in groupby(rows, key=lambda row: row['group_id']):
            records = list(group)
            row = records[0]
            job = wanted.get((row['origin'], row['destination'], row['travel_date']))
            if not job or not verified_today(row['fetched_at']):
                continue
            flights = records if row['flight_code'] is not None else []
            if len(flights) != row['flight_count']:
                continue
            try:
                requested = {DailyVerification.key(a, b, job[3]) for a, b in job[6]}
                # Legacy rows have no coverage list. Reuse them only for this
                # exact run, and never accept flights outside its airport plan.
                covered = (requested if row['request_pairs_json'] is None else
                           DailyVerification._coverage(row['request_pairs_json'], job[3]))
                if not requested <= covered:
                    continue
                for f in flights:
                    a, b = f['physical_origin'], f['physical_destination']
                    if not a or not b or DailyVerification.key(a, b, job[3]) not in covered:
                        raise ValueError('Invalid airport identity')
                    datetime.fromisoformat(f['departure'])
                    datetime.fromisoformat(f['arrival'])
            except (ValueError, TypeError):
                continue
            result[job[1:4]] = len(flights)
    return result
