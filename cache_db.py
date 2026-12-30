import json
import os
import sqlite3
from contextlib import contextmanager, nullcontext
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Optional, Tuple

from scanner import Flight, combine_path


def default_db_path() -> str:
    return os.environ.get("AYCF_DB_PATH", "/data/aycf.sqlite3" if os.environ.get("RAILWAY_ENVIRONMENT") else "./cache/aycf.sqlite3")


class ScanCacheDB:
    def __init__(self, path: Optional[str] = None):
        self.path = path or default_db_path()
        parent = os.path.dirname(os.path.abspath(self.path))
        os.makedirs(parent, exist_ok=True)
        self._init_schema()

    @contextmanager
    def connect(self):
        conn = sqlite3.connect(self.path, timeout=30)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=30000")
        try:
            yield conn
            conn.commit()
        finally:
            conn.close()

    def _init_schema(self):
        with self.connect() as db:
            db.executescript(
                """
                CREATE TABLE IF NOT EXISTS pdf_runs (
                    run_id TEXT PRIMARY KEY,
                    generated_at TEXT NOT NULL,
                    departure_start TEXT,
                    departure_end TEXT,
                    route_count INTEGER NOT NULL,
                    scanned_at TEXT,
                    scope_id TEXT,
                    scope_json TEXT
                );
                CREATE TABLE IF NOT EXISTS scan_runs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    pdf_run_id TEXT NOT NULL,
                    started_at TEXT NOT NULL,
                    completed_at TEXT,
                    status TEXT NOT NULL,
                    route_day_checks INTEGER NOT NULL DEFAULT 0,
                    live_requests INTEGER NOT NULL DEFAULT 0,
                    flights_found INTEGER NOT NULL DEFAULT 0,
                    error TEXT
                );
                CREATE TABLE IF NOT EXISTS route_flights (
                    pdf_run_id TEXT NOT NULL,
                    origin TEXT NOT NULL,
                    destination TEXT NOT NULL,
                    travel_date TEXT NOT NULL,
                    flight_code TEXT NOT NULL,
                    departure TEXT NOT NULL,
                    arrival TEXT NOT NULL,
                    departure_text TEXT,
                    arrival_text TEXT,
                    duration TEXT,
                    fetched_at TEXT NOT NULL,
                    physical_origin TEXT,
                    physical_destination TEXT,
                    PRIMARY KEY (pdf_run_id, origin, destination, travel_date, flight_code, departure)
                );
                CREATE TABLE IF NOT EXISTS route_checks (
                    pdf_run_id TEXT NOT NULL,
                    origin TEXT NOT NULL,
                    destination TEXT NOT NULL,
                    travel_date TEXT NOT NULL,
                    fetched_at TEXT NOT NULL,
                    flight_count INTEGER NOT NULL,
                    PRIMARY KEY (pdf_run_id, origin, destination, travel_date)
                );
                CREATE INDEX IF NOT EXISTS idx_route_flights_lookup ON route_flights(origin, destination, travel_date, pdf_run_id);
                CREATE INDEX IF NOT EXISTS idx_route_checks_date ON route_checks(travel_date, pdf_run_id);
                CREATE INDEX IF NOT EXISTS idx_scan_runs_pdf ON scan_runs(pdf_run_id, started_at);
                """
            )
            check_columns = {row["name"] for row in db.execute("PRAGMA table_info(route_checks)")}
            if "complete" not in check_columns:
                db.execute("ALTER TABLE route_checks ADD COLUMN complete INTEGER NOT NULL DEFAULT 1")
            if "request_pairs_json" not in check_columns:
                db.execute("ALTER TABLE route_checks ADD COLUMN request_pairs_json TEXT")
            pdf_columns = {row["name"] for row in db.execute("PRAGMA table_info(pdf_runs)").fetchall()}
            if "scope_id" not in pdf_columns:
                db.execute("ALTER TABLE pdf_runs ADD COLUMN scope_id TEXT")
            if "scope_json" not in pdf_columns:
                db.execute("ALTER TABLE pdf_runs ADD COLUMN scope_json TEXT")
            flight_columns = {row["name"] for row in db.execute("PRAGMA table_info(route_flights)").fetchall()}
            if "physical_origin" not in flight_columns:
                db.execute("ALTER TABLE route_flights ADD COLUMN physical_origin TEXT")
            if "physical_destination" not in flight_columns:
                db.execute("ALTER TABLE route_flights ADD COLUMN physical_destination TEXT")

    def latest_pdf_run(self) -> Optional[Dict[str, Any]]:
        with self.connect() as db:
            row = db.execute("SELECT * FROM pdf_runs ORDER BY generated_at DESC, scanned_at IS NOT NULL DESC, scanned_at DESC, rowid DESC LIMIT 1").fetchone()
            return dict(row) if row else None

    def latest_completed_pdf_run(self) -> Optional[Dict[str, Any]]:
        with self.connect() as db:
            row = db.execute("SELECT * FROM pdf_runs WHERE scanned_at IS NOT NULL ORDER BY generated_at DESC, scanned_at DESC, rowid DESC LIMIT 1").fetchone()
            return dict(row) if row else None

    def get_pdf_run(self, run_id: str) -> Optional[Dict[str, Any]]:
        with self.connect() as db:
            row = db.execute("SELECT * FROM pdf_runs WHERE run_id=?", (run_id,)).fetchone()
            return dict(row) if row else None

    def upsert_pdf_run(self, run_id: str, generated_at: str, departure_start: Optional[str], departure_end: Optional[str], route_count: int, scope_id: Optional[str] = None, scope: Optional[dict] = None):
        scope_json = json.dumps(scope, sort_keys=True, ensure_ascii=False) if scope else None
        with self.connect() as db:
            db.execute(
                """INSERT INTO pdf_runs(run_id, generated_at, departure_start, departure_end, route_count, scope_id, scope_json)
                   VALUES(?,?,?,?,?,?,?)
                   ON CONFLICT(run_id) DO UPDATE SET generated_at=excluded.generated_at, departure_start=excluded.departure_start,
                   departure_end=excluded.departure_end, route_count=excluded.route_count, scope_id=excluded.scope_id, scope_json=excluded.scope_json""",
                (run_id, generated_at, departure_start, departure_end, int(route_count), scope_id, scope_json),
            )

    def mark_pdf_scanned(self, run_id: str):
        with self.connect() as db:
            db.execute("UPDATE pdf_runs SET scanned_at=? WHERE run_id=?", (datetime.utcnow().isoformat(), run_id))

    @contextmanager
    def scan_lock(self):
        """Serialize both scanner entry points using the database's real path.

        The OS releases flock on process exit, including SIGKILL. Only its
        owner may recover persisted running records left by a dead worker.
        """
        import fcntl
        with open(os.path.realpath(self.path) + ".scan.lock", "a+") as handle:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                yield False
                return
            try:
                with self.connect() as db:
                    db.execute("UPDATE scan_runs SET status='interrupted', completed_at=?, error=? WHERE status='running'",
                               (datetime.utcnow().isoformat(), "Previous scan exited without releasing its database status"))
                yield True
            finally:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)

    def checked_route_days(self, pdf_run_id, origin, destination):
        with self.connect() as db:
            return [date.fromisoformat(row["travel_date"]) for row in db.execute(
                "SELECT travel_date FROM route_checks WHERE pdf_run_id=? AND origin=? AND destination=? AND complete=1 ORDER BY travel_date",
                (pdf_run_id, origin, destination))]

    def checked_routes(self, pdf_run_id):
        with self.connect() as db:
            return {(row["origin"], row["destination"]) for row in db.execute(
                "SELECT DISTINCT origin, destination FROM route_checks WHERE pdf_run_id=? AND complete=1", (pdf_run_id,))}

    def searchable_routes(self, pdf_run_id):
        """Include known flights from partial groups without certifying coverage."""
        with self.connect() as db:
            return {(row["origin"], row["destination"]) for row in db.execute(
                "SELECT DISTINCT origin, destination FROM route_checks WHERE pdf_run_id=? AND (complete=1 OR flight_count>0)",
                (pdf_run_id,))}

    def searchable_route_days(self, pdf_run_id, origin, destination):
        with self.connect() as db:
            return [date.fromisoformat(row["travel_date"]) for row in db.execute(
                "SELECT travel_date FROM route_checks WHERE pdf_run_id=? AND origin=? AND destination=? AND (complete=1 OR flight_count>0) ORDER BY travel_date",
                (pdf_run_id, origin, destination))]

    def scan_in_progress(self, pdf_run_id: str, stale_after_hours: int = 6) -> bool:
        cutoff = (datetime.utcnow() - timedelta(hours=stale_after_hours)).isoformat()
        with self.connect() as db:
            row = db.execute("SELECT 1 FROM scan_runs WHERE pdf_run_id=? AND status='running' AND started_at>=? ORDER BY id DESC LIMIT 1", (pdf_run_id, cutoff)).fetchone()
            return bool(row)

    def start_scan(self, pdf_run_id: str, *, refreshing=False, pending_checks=()) -> int:
        with self.connect() as db:
            # A refresh now has pending work. Recovery must resume it instead of
            # repeatedly expiring its earliest checks during a long scan.
            if refreshing:
                db.execute("UPDATE pdf_runs SET scanned_at=NULL WHERE run_id=?", (pdf_run_id,))
                # Stale observations stay searchable, but cannot satisfy a
                # resumed refresh until these particular jobs are verified.
                db.executemany('''UPDATE route_checks SET complete=0 WHERE
                    pdf_run_id=? AND origin=? AND destination=? AND travel_date=?''',
                    [(pdf_run_id, a, b, day.isoformat()) for a, b, day in pending_checks])
            cur = db.execute("INSERT INTO scan_runs(pdf_run_id, started_at, status) VALUES(?,?,?)", (pdf_run_id, datetime.utcnow().isoformat(), "running"))
            return int(cur.lastrowid)

    def finish_scan(self, scan_id: int, status: str, route_day_checks: int, live_requests: int, flights_found: int, error: Optional[str] = None):
        with self.connect() as db:
            db.execute("UPDATE scan_runs SET completed_at=?, status=?, route_day_checks=?, live_requests=?, flights_found=?, error=? WHERE id=?", (datetime.utcnow().isoformat(), status, route_day_checks, live_requests, flights_found, error, scan_id))

    def route_checked(self, pdf_run_id: str, origin: str, destination: str, travel_day: date) -> bool:
        with self.connect() as db:
            row = db.execute("SELECT 1 FROM route_checks WHERE pdf_run_id=? AND origin=? AND destination=? AND travel_date=? AND complete=1", (pdf_run_id, origin, destination, travel_day.isoformat())).fetchone()
            return bool(row)

    def route_check_info(self, pdf_run_id: str, origin: str, destination: str, travel_day: date) -> Optional[Dict[str, Any]]:
        """Return persisted route/day cache metadata including current age.

        Positive legacy rows without physical airport identity are deliberately
        treated as stale for freshness-aware/manual refreshes so one web refresh
        upgrades them without guessing an airport.
        """
        day = travel_day.isoformat()
        with self.connect() as db:
            row = db.execute(
                "SELECT flight_count, fetched_at FROM route_checks WHERE pdf_run_id=? AND origin=? AND destination=? AND travel_date=? AND complete=1",
                (pdf_run_id, origin, destination, day),
            ).fetchone()
            missing_physical = 0
            if row and int(row["flight_count"]) > 0:
                missing_physical = int(db.execute(
                    """SELECT COUNT(*) c FROM route_flights
                       WHERE pdf_run_id=? AND origin=? AND destination=? AND travel_date=?
                         AND (physical_origin IS NULL OR physical_origin='' OR physical_destination IS NULL OR physical_destination='')""",
                    (pdf_run_id, origin, destination, day),
                ).fetchone()["c"])
        if not row:
            return None
        try:
            fetched_at = datetime.fromisoformat(row["fetched_at"])
            if fetched_at.tzinfo is None:
                fetched_at = fetched_at.replace(tzinfo=timezone.utc)
            age_seconds = (datetime.now(timezone.utc) - fetched_at).total_seconds()
            if age_seconds < 0:
                age_seconds = float('inf')
        except (TypeError, ValueError):
            age_seconds = float("inf")
        if missing_physical:
            age_seconds = float("inf")
        return {"flight_count": int(row["flight_count"]), "fetched_at": row["fetched_at"], "age_seconds": age_seconds, "physical_missing": bool(missing_physical)}

    def route_flight_count(self, pdf_run_id: str, origin: str, destination: str, travel_day: date, max_age_seconds: Optional[int] = None) -> Optional[int]:
        """Return the cached flight count, or None if missing/stale.

        ``max_age_seconds`` lets manual refreshes reuse route/day checks that are
        still fresh instead of blindly re-querying the Wizz endpoint. Omitting
        it preserves the existing resume semantics for scheduled scans.
        """
        info = self.route_check_info(pdf_run_id, origin, destination, travel_day)
        if not info:
            return None
        if max_age_seconds is not None and info["age_seconds"] > max(0, int(max_age_seconds)):
            return None
        return int(info["flight_count"])

    def replace_route_check(self, pdf_run_id: str, origin: str, destination: str, travel_day: date,
                            flights: Iterable[Flight], *, complete=True, checked_pairs=None,
                            observed_at=None, flight_timestamp=None, connection=None):
        rows = list(flights)
        now = observed_at or datetime.utcnow().isoformat()
        day = travel_day.isoformat()
        with (self.connect() if connection is None else nullcontext(connection)) as db:
            if complete:
                db.execute("DELETE FROM route_flights WHERE pdf_run_id=? AND origin=? AND destination=? AND travel_date=?", (pdf_run_id, origin, destination, day))
            else:
                for physical_a, physical_b in checked_pairs or []:
                    db.execute("DELETE FROM route_flights WHERE pdf_run_id=? AND origin=? AND destination=? AND travel_date=? AND physical_origin=? AND physical_destination=?", (pdf_run_id, origin, destination, day, physical_a, physical_b))
                db.execute("UPDATE pdf_runs SET scanned_at=NULL WHERE run_id=?", (pdf_run_id,))
            for f in rows:
                # Retrying one airport in a city must not refresh its siblings.
                observed = flight_timestamp(db, f, travel_day) if flight_timestamp else None
                db.execute("""INSERT OR REPLACE INTO route_flights
                       (pdf_run_id, origin, destination, travel_date, flight_code, departure, arrival, departure_text, arrival_text, duration, fetched_at, physical_origin, physical_destination)
                       VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)""", (pdf_run_id, origin, destination, day, f.flight_code, f.departure.isoformat(), f.arrival.isoformat(), f.departure_text, f.arrival_text, f.duration, observed or now, f.origin, f.destination))
            count = db.execute("SELECT COUNT(*) FROM route_flights WHERE pdf_run_id=? AND origin=? AND destination=? AND travel_date=?", (pdf_run_id, origin, destination, day)).fetchone()[0]
            pairs_json = json.dumps(sorted(set(map(tuple, checked_pairs)))) if complete and checked_pairs else None
            db.execute("""INSERT INTO route_checks(pdf_run_id, origin, destination, travel_date, fetched_at, flight_count, complete, request_pairs_json)
                   VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(pdf_run_id, origin,destination,travel_date) DO UPDATE SET
                   fetched_at=excluded.fetched_at, flight_count=excluded.flight_count, complete=excluded.complete,
                   request_pairs_json=excluded.request_pairs_json""", (pdf_run_id, origin, destination, day, now, count, int(complete), pairs_json))

    def get_flights(self, origin: str, destination: str, travel_day: date, pdf_run_id: Optional[str] = None) -> Optional[List[Flight]]:
        with self.connect() as db:
            if pdf_run_id is None:
                row = db.execute("SELECT run_id FROM pdf_runs ORDER BY generated_at DESC, scanned_at IS NOT NULL DESC, scanned_at DESC, rowid DESC LIMIT 1").fetchone()
                if not row:
                    return None
                pdf_run_id = row["run_id"]
            checked = db.execute("SELECT complete FROM route_checks WHERE pdf_run_id=? AND origin=? AND destination=? AND travel_date=?", (pdf_run_id, origin, destination, travel_day.isoformat())).fetchone()
            if not checked:
                return None
            rows = db.execute("SELECT * FROM route_flights WHERE pdf_run_id=? AND origin=? AND destination=? AND travel_date=? ORDER BY departure", (pdf_run_id, origin, destination, travel_day.isoformat())).fetchall()
        if not rows and not checked["complete"]:
            return None
        return self._flights_from_rows(rows)

    def search_snapshot(self, pdf_run_id, *, include_evidence=False):
        """Read one run consistently for a search, without holding SQLite open."""
        routes, groups = set(), {}
        with self.connect() as db:
            for row in db.execute("""
                SELECT c.origin, c.destination, c.travel_date, c.complete AS check_complete, c.flight_count,
                       f.fetched_at, f.flight_code, f.departure, f.arrival, f.departure_text, f.arrival_text,
                       f.duration, f.physical_origin, f.physical_destination
                FROM route_checks c LEFT JOIN route_flights f
                  ON f.pdf_run_id=c.pdf_run_id AND f.origin=c.origin
                 AND f.destination=c.destination AND f.travel_date=c.travel_date
                WHERE c.pdf_run_id=? ORDER BY f.departure
            """, (pdf_run_id,)):
                pair = row["origin"], row["destination"]
                if row["check_complete"] or row["flight_count"] > 0:
                    routes.add(pair)
                key = (*pair, row["travel_date"])
                if row["flight_code"] is not None:
                    groups.setdefault(key, []).append(row)
                elif row["check_complete"] and not row["flight_count"]:
                    # A positive count without its physical flights is not a verified zero.
                    groups[key] = []

        def lookup(origin, destination, travel_day):
            # Parse only requested rows. A bad timestamp elsewhere in the run
            # must not prevent unrelated routes being searched.
            rows = groups.get((origin, destination, travel_day.isoformat()))
            if include_evidence or rows is None:
                return rows
            return self._flights_from_rows(rows)

        return routes, lookup

    @staticmethod
    def _flights_from_rows(rows):
        return [
            Flight(
                origin=r["physical_origin"] or r["origin"],
                destination=r["physical_destination"] or r["destination"],
                flight_code=r["flight_code"],
                departure=datetime.fromisoformat(r["departure"]),
                arrival=datetime.fromisoformat(r["arrival"]),
                departure_text=r["departure_text"] or "",
                arrival_text=r["arrival_text"] or "",
                duration=r["duration"] or "",
            )
            for r in rows
        ]

    def stats(self, pdf_run_id: Optional[str] = None) -> Dict[str, Any]:
        with self.connect() as db:
            if pdf_run_id is not None:
                pdf = db.execute("SELECT * FROM pdf_runs WHERE run_id=?", (pdf_run_id,)).fetchone()
            else:
                pdf = db.execute("SELECT * FROM pdf_runs WHERE scanned_at IS NOT NULL ORDER BY generated_at DESC, scanned_at DESC, rowid DESC LIMIT 1").fetchone()
                if not pdf:
                    pdf = db.execute("SELECT * FROM pdf_runs ORDER BY generated_at DESC, rowid DESC LIMIT 1").fetchone()
            scan = None
            if pdf:
                scan = db.execute("SELECT * FROM scan_runs WHERE pdf_run_id=? ORDER BY id DESC LIMIT 1", (pdf["run_id"],)).fetchone()
            condition = " WHERE pdf_run_id=?" if pdf_run_id is not None else ""
            params = (pdf_run_id,) if pdf_run_id is not None else ()
            verified = db.execute("SELECT COUNT(*) c, MAX(fetched_at) latest FROM route_checks" + condition +
                                  (" AND" if condition else " WHERE") + " complete=1", params).fetchone()
            flights = db.execute("SELECT COUNT(*) c FROM route_flights" + condition, params).fetchone()["c"]
        result = {"pdf": dict(pdf) if pdf else None, "scan": dict(scan) if scan else None, "cached_checks": verified["c"], "latest_verified_at": verified["latest"], "cached_flights": flights, "db_path": os.path.abspath(self.path)}
        if result["pdf"] and result["pdf"].get("scope_json"):
            try:
                result["pdf"]["scope"] = json.loads(result["pdf"]["scope_json"])
            except Exception:
                result["pdf"]["scope"] = None
        return result


class CachedFlightClient:
    def __init__(self, db: ScanCacheDB, pdf_run_id: Optional[str] = None):
        self.db = db
        self.pdf_run_id = pdf_run_id
        self.misses = 0

    def check(self, origin: str, destination: str, day: date) -> List[Flight]:
        rows = self.db.get_flights(origin, destination, day, self.pdf_run_id)
        if rows is None:
            self.misses += 1
            return []
        return rows


def cached_scan_itineraries(graph, db: ScanCacheDB, origin: str, destination: Optional[str], start_day: date, days: int = 4, max_stops: int = 1, min_transfer_minutes: int = 150, limit: int = 100, max_paths_per_day: int = 250, pdf_run_id: Optional[str] = None, max_transfer_minutes: int = 0) -> Tuple[List[Dict[str, Any]], int]:
    client = CachedFlightClient(db, pdf_run_id=pdf_run_id)
    results: List[Dict[str, Any]] = []
    seen = set()
    combine_kwargs: Dict[str, Any] = {}
    if max_transfer_minutes:
        # scanner.combine_path still exposes the legacy hour-based option. Keep
        # this compatibility wrapper until all callers use itinerary_search.
        combine_kwargs["max_transfer_hours"] = max(1, (int(max_transfer_minutes) + 59) // 60)
    for offset in range(days):
        day = start_day + timedelta(days=offset)
        for path in graph.paths(origin, destination, day, max_stops=max_stops, max_paths=max_paths_per_day):
            for combo in combine_path(client, path, day, min_transfer_minutes, **combine_kwargs):
                key = tuple((leg["flight_code"], leg["departure"]) for leg in combo["legs"])
                if key in seen:
                    continue
                seen.add(key)
                segment_counts: Dict[str, int] = {}
                for leg in combo.get("legs") or []:
                    departure_day = str(leg.get("departure") or "")[:10]
                    if departure_day:
                        segment_counts[departure_day] = segment_counts.get(departure_day, 0) + 1
                combo["date"] = day.isoformat()
                combo["source"] = "morning-cache"
                combo["daily_segment_counts"] = segment_counts
                combo["daily_segment_peak"] = max(segment_counts.values(), default=0)
                combo["daily_segment_limit_reached"] = combo["daily_segment_peak"] >= 3
                results.append(combo)
                if len(results) >= limit:
                    results.sort(key=lambda r: r["legs"][0]["departure"])
                    return results, client.misses
    results.sort(key=lambda r: r["legs"][0]["departure"])
    return results, client.misses
