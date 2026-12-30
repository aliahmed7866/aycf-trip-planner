"""One search's memoized cache reads and unique missing route/date checks."""
from collections import defaultdict
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import date

import flight_eligibility
from scanner import Flight

from scan_scope import route_allowed


@dataclass(frozen=True)
class SearchFlight(Flight):
    """A request-local view of a flight. Never update the stored scan."""
    evidence: dict = field(default_factory=dict, compare=False)

    def to_dict(self):
        return {**super().to_dict(), **self.evidence}


def _eligible(rows, now):
    for raw in rows:
        row = dict(raw)
        assessment = flight_eligibility.assess_flight(row, now)
        if assessment is None:
            continue
        origin, destination = assessment.pop('origin'), assessment.pop('destination')
        dep, arr = assessment.pop('dep'), assessment.pop('arr')
        local = assessment.pop('local')
        assessment.update(travel_date=assessment.pop('day').isoformat(),
                          departure_iso=dep.isoformat() if local else None,
                          arrival_iso=arr.isoformat() if local else None,
                          departure=row['departure'], arrival=row['arrival'])
        yield SearchFlight(origin, destination, row['flight_code'], dep, arr,
                           row.get('departure_text') or '', row.get('arrival_text') or '',
                           row.get('duration') or '', assessment)


class SearchCache:
    def __init__(self, db, run_id, *, now=None):
        self.now = now or flight_eligibility.now_utc()
        self.db, self.run_id = db, run_id
        self.missing = set()
        self.consulted = {}
        self._flights = {}
        self._snapshot_lookup = None
        self._graph = self._scope = self._checked_routes = None
        self._adjacency = {}
        self._allowed = {}
        run = db.get_pdf_run(run_id) if hasattr(db, 'get_pdf_run') else None
        self.start = self.end = None
        if run:
            try:
                self.start = date.fromisoformat(str(run['departure_start'])[:10])
                self.end = date.fromisoformat(str(run['departure_end'])[:10])
            except (ValueError, TypeError, KeyError):
                self.start = self.end = None

    def __getattr__(self, name):
        return getattr(self.db, name)

    def in_window(self, day):
        return (self.start is None or day >= self.start) and (self.end is None or day <= self.end)

    def adjacency(self, graph, day, scope):
        """Build the directed route index once per day in this search."""
        if graph is not self._graph or scope != self._scope:
            self._graph, self._scope = graph, deepcopy(scope)
            self._adjacency.clear()
            self._allowed.clear()
        if day not in self._adjacency:
            if self._checked_routes is None:
                if hasattr(self.db, 'search_snapshot'):
                    self._checked_routes, self._snapshot_lookup = self.db.search_snapshot(self.run_id, include_evidence=True)
                elif hasattr(self.db, 'searchable_routes'):
                    self._checked_routes = self.db.searchable_routes(self.run_id)
                elif hasattr(self.db, 'checked_routes'):
                    self._checked_routes = self.db.checked_routes(self.run_id)
                else:
                    self._checked_routes = set()
            adj = defaultdict(list)
            for origin, dest in set(graph.edges_for_day(day)).union(self._checked_routes):
                if scope is not None:
                    pair = (origin, dest)
                    if pair not in self._allowed:
                        self._allowed[pair] = route_allowed(origin, dest, scope)
                    if not self._allowed[pair]:
                        continue
                adj[origin].append(dest)
            self._adjacency[day] = {a: sorted(bs) for a, bs in adj.items()}
        return self._adjacency[day]

    def get_flights(self, origin, destination, travel_day, pdf_run_id=None):
        if not self.in_window(travel_day):
            return []
        key = (pdf_run_id or self.run_id, origin, destination, travel_day)
        if key not in self._flights:
            if key[0] == self.run_id and hasattr(self.db, 'search_snapshot'):
                if self._snapshot_lookup is None:
                    self._checked_routes, self._snapshot_lookup = self.db.search_snapshot(self.run_id, include_evidence=True)
                rows = self._snapshot_lookup(origin, destination, travel_day)
            else:
                flights = self.db.get_flights(origin, destination, travel_day, key[0])
                rows = None if flights is None else [
                    dict(vars(f), departure=f.departure.isoformat(), arrival=f.arrival.isoformat(),
                         travel_date=travel_day.isoformat(), check_complete=False) for f in flights]
            # Distinguish a verified zero from missing, pending and filtered flights.
            checked = None if rows is None or (rows and not rows[0]['check_complete']) else bool(rows)
            result = None if rows is None else list(_eligible(rows, self.now))
            self._flights[key] = (result, checked)
        result, checked = self._flights[key]
        self.consulted[(origin, destination, travel_day)] = checked
        if result is None:
            self.missing.add((origin, destination, travel_day.isoformat()))
        return result


def scan_readiness(db, run_id, run):
    """Keep verified inventory usable without claiming full scan coverage."""
    ready = bool(run and run.get("scanned_at"))
    cache = db.stats(run_id) if run and not ready else {}
    usable = bool(ready or cache.get("cached_checks") or cache.get("cached_flights"))
    return {"ready": ready, "usable": usable, "partial": usable and not ready}
