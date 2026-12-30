"""Persistent history of AYCF route/flight appearances, isolated from the live scan DB."""

from __future__ import annotations

import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from cache_db import ScanCacheDB
from short_trips import flight_local_times


def history_db_path() -> str:
    explicit = os.environ.get("AYCF_HISTORY_DB", "").strip()
    if explicit:
        return os.path.expanduser(explicit)
    state = Path(os.environ.get("AYCF_STATE_DIR", str(Path.home() / ".local/share/aycf")))
    return str(state / "aycf_route_history.sqlite3")


def _connect(path: Optional[str] = None) -> sqlite3.Connection:
    target = path or history_db_path()
    Path(target).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(target, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=30000")
    conn.executescript("""
      CREATE TABLE IF NOT EXISTS snapshots (
        snapshot_id INTEGER PRIMARY KEY AUTOINCREMENT,
        scan_run_id INTEGER NOT NULL UNIQUE,
        pdf_run_id TEXT NOT NULL,
        scanned_at TEXT NOT NULL,
        recorded_at TEXT NOT NULL
      );
      CREATE TABLE IF NOT EXISTS route_appearances (
        snapshot_id INTEGER NOT NULL,
        pdf_run_id TEXT NOT NULL,
        origin TEXT NOT NULL,
        destination TEXT NOT NULL,
        travel_date TEXT NOT NULL,
        flight_count INTEGER NOT NULL,
        fetched_at TEXT,
        PRIMARY KEY(snapshot_id,origin,destination,travel_date)
      );
      CREATE TABLE IF NOT EXISTS flight_appearances (
        snapshot_id INTEGER NOT NULL,
        pdf_run_id TEXT NOT NULL,
        origin TEXT NOT NULL,
        destination TEXT NOT NULL,
        travel_date TEXT NOT NULL,
        flight_code TEXT NOT NULL,
        departure TEXT NOT NULL,
        arrival TEXT NOT NULL,
        physical_origin TEXT,
        physical_destination TEXT,
        fetched_at TEXT,
        departure_text TEXT,
        arrival_text TEXT,
        departure_utc TEXT,
        arrival_utc TEXT,
        PRIMARY KEY(snapshot_id,origin,destination,travel_date,flight_code,departure)
      );
      CREATE INDEX IF NOT EXISTS idx_route_history_route ON route_appearances(origin,destination,travel_date);
      CREATE INDEX IF NOT EXISTS idx_flight_history_route ON flight_appearances(origin,destination,travel_date);
    """)
    columns = {'departure_text', 'arrival_text', 'departure_utc', 'arrival_utc'}
    if not columns.issubset({r[1] for r in conn.execute("PRAGMA table_info(flight_appearances)")}):
        with conn:
            conn.execute("BEGIN IMMEDIATE")
            existing = {r[1] for r in conn.execute("PRAGMA table_info(flight_appearances)")}
            for column in sorted(columns - existing):
                conn.execute(f"ALTER TABLE flight_appearances ADD COLUMN {column} TEXT")
    return conn


def snapshot_latest_run(scan_db: Optional[ScanCacheDB] = None, path: Optional[str] = None) -> Dict[str, Any]:
    scan_db = scan_db or ScanCacheDB()
    run = scan_db.latest_completed_pdf_run()
    if not run:
        return {"ok": True, "skipped": True, "reason": "No completed scan yet"}
    run_id = str(run["run_id"])
    with scan_db.connect() as source:
        source.execute("BEGIN")
        scan_run = source.execute(
            "SELECT id,completed_at FROM scan_runs WHERE pdf_run_id=? AND status='completed' ORDER BY id DESC LIMIT 1",
            (run_id,),
        ).fetchone()
        if not scan_run:
            return {"ok": True, "skipped": True, "pdf_run_id": run_id, "reason": "No completed scan run yet"}
        scan_run_id = int(scan_run["id"])
        checks = source.execute(
            "SELECT origin,destination,travel_date,flight_count,fetched_at FROM route_checks WHERE pdf_run_id=?",
            (run_id,),
        ).fetchall()
        flights = source.execute(
            "SELECT origin,destination,travel_date,flight_code,departure,arrival,departure_text,arrival_text,physical_origin,physical_destination,fetched_at FROM route_flights WHERE pdf_run_id=?",
            (run_id,),
        ).fetchall()

    return _save_snapshot(run_id, scan_run_id, scan_run["completed_at"] or run.get("scanned_at") or "", checks, flights, path)


def snapshot_partial_run(scan_db: ScanCacheDB, scan_run_id: int, path: Optional[str] = None) -> Dict[str, Any]:
    """Keep positive observations, including verified checks resumed on the same UTC day."""
    with scan_db.connect() as source:
        source.execute("BEGIN")
        run = source.execute(
            "SELECT pdf_run_id, completed_at FROM scan_runs WHERE id=? AND status='partial'",
            (scan_run_id,),
        ).fetchone()
        if not run or not run["completed_at"]:
            return {"ok": True, "skipped": True, "reason": "No finished partial scan"}
        scanned_at = run["completed_at"]
        run_id = run["pdf_run_id"]
        flights = source.execute("""
            SELECT origin,destination,travel_date,flight_code,departure,arrival,departure_text,arrival_text,
                   physical_origin,physical_destination,fetched_at
            FROM route_flights
            WHERE pdf_run_id=? AND fetched_at>=? AND fetched_at<=?
        """, (run_id, scanned_at[:10], scanned_at)).fetchall()
    if not flights:
        return {"ok": True, "skipped": True, "reason": "No same-day verified flights"}
    return _save_snapshot(run_id, scan_run_id, scanned_at, [], flights, path)


def _archived_flight(row):
    flight = dict(row)
    flight['departure_utc'] = flight['arrival_utc'] = None
    try:
        # Before raw clocks were retained, a naive stamp could mean UTC or
        # airport time. Preserve its appearance without guessing the instant.
        for field in ('departure', 'arrival'):
            if not flight[field + '_text'] and datetime.fromisoformat(flight[field]).tzinfo is None:
                return flight
        departure, arrival = flight_local_times(
            flight, flight['physical_origin'] or flight['origin'],
            flight['physical_destination'] or flight['destination'])
        flight['departure_utc'] = departure.astimezone(timezone.utc).isoformat()
        flight['arrival_utc'] = arrival.astimezone(timezone.utc).isoformat()
    except (ValueError, TypeError, OverflowError):
        pass  # Route counts still include observations with uncertain clocks.
    return flight


def _save_snapshot(run_id, scan_run_id, scanned_at, checks, flights, path):
    with _connect(path) as history:
        cur = history.execute(
            "INSERT INTO snapshots(scan_run_id,pdf_run_id,scanned_at,recorded_at) VALUES(?,?,?,?) "
            "ON CONFLICT(scan_run_id) DO NOTHING",
            (scan_run_id, run_id, scanned_at, datetime.now().astimezone().isoformat(timespec="seconds")),
        )
        if not cur.rowcount:
            return {"ok": True, "skipped": True, "pdf_run_id": run_id, "scan_run_id": scan_run_id, "reason": "Already recorded"}
        snapshot_id = int(cur.lastrowid)
        history.executemany(
            "INSERT INTO route_appearances(snapshot_id,pdf_run_id,origin,destination,travel_date,flight_count,fetched_at) VALUES(?,?,?,?,?,?,?)",
            [(snapshot_id,run_id,r["origin"],r["destination"],r["travel_date"],int(r["flight_count"] or 0),r["fetched_at"]) for r in checks],
        )
        history.executemany(
            """INSERT INTO flight_appearances (
                snapshot_id,pdf_run_id,origin,destination,travel_date,flight_code,departure,arrival,
                physical_origin,physical_destination,fetched_at,departure_text,arrival_text,departure_utc,arrival_utc
            ) VALUES (:snapshot_id,:pdf_run_id,:origin,:destination,:travel_date,:flight_code,:departure,:arrival,
                :physical_origin,:physical_destination,:fetched_at,:departure_text,:arrival_text,:departure_utc,:arrival_utc)""",
            (dict(_archived_flight(r), snapshot_id=snapshot_id, pdf_run_id=run_id) for r in flights),
        )
        history.commit()
    return {"ok": True, "skipped": False, "pdf_run_id": run_id, "scan_run_id": scan_run_id, "snapshot_id": snapshot_id, "route_checks": len(checks), "flights": len(flights)}


def stability_rows(path: Optional[str] = None, limit: int = 300) -> List[Dict[str, Any]]:
    with _connect(path) as conn:
        snapshot_count = int(conn.execute("SELECT COUNT(*) c FROM snapshots").fetchone()["c"])
        rows = conn.execute("""
          SELECT origin,destination,
                 COUNT(DISTINCT snapshot_id) observed_scans,
                 SUM(CASE WHEN flight_count>0 THEN 1 ELSE 0 END) positive_checks,
                 COUNT(*) total_checks,
                 COUNT(DISTINCT CASE WHEN flight_count>0 THEN travel_date END) available_dates,
                 MAX(CASE WHEN flight_count>0 THEN fetched_at END) last_seen,
                 SUM(flight_count) flight_appearances
          FROM route_appearances
          GROUP BY origin,destination
          ORDER BY positive_checks DESC, flight_appearances DESC, origin, destination
          LIMIT ?
        """, (max(1,min(int(limit),2000)),)).fetchall()
    out=[]
    for row in rows:
        item=dict(row)
        total=max(1,int(item["total_checks"] or 0))
        item["availability_rate"]=round(100.0*int(item["positive_checks"] or 0)/total,1)
        item["snapshot_count"]=snapshot_count
        out.append(item)
    return out


def airport_route_evidence(path: Optional[str] = None) -> List[Dict[str, Any]]:
    """Return exact-airport evidence preserved on positive local flights.

    Route checks retain the PDF's logical city pair. Flight rows retain the
    concrete airports returned by Wizz, which is the safe basis for splitting
    a historical London route into airport-specific display rows.
    """
    with _connect(path) as conn:
        rows = conn.execute("""
          SELECT COALESCE(NULLIF(physical_origin,''),origin) origin,
                 COALESCE(NULLIF(physical_destination,''),destination) destination,
                 COUNT(DISTINCT snapshot_id) observed_scans,
                 COUNT(DISTINCT snapshot_id || '|' || travel_date) positive_checks,
                 COUNT(DISTINCT travel_date) available_dates,
                 COUNT(*) flight_appearances,
                 MAX(fetched_at) last_seen
            FROM flight_appearances
           WHERE COALESCE(NULLIF(physical_origin,''),origin) <> origin
              OR COALESCE(NULLIF(physical_destination,''),destination) <> destination
           GROUP BY COALESCE(NULLIF(physical_origin,''),origin),
                    COALESCE(NULLIF(physical_destination,''),destination)
           ORDER BY flight_appearances DESC, origin, destination
        """).fetchall()
    return [dict(row) for row in rows]


def history_stats(path: Optional[str] = None) -> Dict[str, Any]:
    with _connect(path) as conn:
        return {
            "snapshots": int(conn.execute("SELECT COUNT(*) c FROM snapshots").fetchone()["c"]),
            "routes": int(conn.execute("SELECT COUNT(*) c FROM (SELECT 1 FROM route_appearances GROUP BY origin,destination)").fetchone()["c"]),
            "route_checks": int(conn.execute("SELECT COUNT(*) c FROM route_appearances").fetchone()["c"]),
            "flights": int(conn.execute("SELECT COUNT(*) c FROM flight_appearances").fetchone()["c"]),
            "db_path": history_db_path(),
        }


def flight_history(number='', path=None, limit=60):
    """Show sightings per physical flight, collapsing reused checks across scans."""
    import re
    code = ''.join(number.upper().split())
    if code and not re.fullmatch(r'[A-Z0-9]{2,8}', code):
        return []
    with _connect(path) as conn:
        where = "AND upper(replace(flight_code,' ',''))=?" if code else ''
        rows = conn.execute(f"""
            WITH recent AS (SELECT snapshot_id FROM snapshots ORDER BY snapshot_id DESC LIMIT 2)
            SELECT upper(replace(flight_code,' ','')) AS number,
                   coalesce(nullif(physical_origin,''),origin) AS from_airport,
                   coalesce(nullif(physical_destination,''),destination) AS to_airport,
                   travel_date, departure_utc,
                   min(datetime(fetched_at)) AS first_seen, max(datetime(fetched_at)) AS last_seen,
                   count(DISTINCT datetime(fetched_at)) AS observations,
                   max(snapshot_id=(SELECT max(snapshot_id) FROM recent)) AS latest,
                   max(snapshot_id=(SELECT min(snapshot_id) FROM recent)) AS previous
            FROM flight_appearances
            WHERE trim(flight_code)<>'' AND datetime(fetched_at) IS NOT NULL {where}
            GROUP BY number, from_airport, to_airport, travel_date,
                     coalesce(nullif(departure_utc,''),departure)
            ORDER BY last_seen DESC, travel_date, number, from_airport, to_airport LIMIT ?
        """, ([code] if code else []) + [limit]).fetchall()
    return [dict(row) for row in rows]
