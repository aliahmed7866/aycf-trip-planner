"""Bound the work per search without relying on machine-specific timings."""
from datetime import date, datetime, timedelta, timezone
from unittest.mock import patch

import pytest

import historical_trips
from cache_db import ScanCacheDB
from itinerary_search import cached_scan_itineraries
from route_history import _connect
from scanner import Flight
from search_cache import SearchCache
from short_trips import _flight_clock, flight_local_times


def test_search_reads_one_run_once_and_counts_only_requested_gaps(tmp_path):
    db = ScanCacheDB(str(tmp_path / 'live.db'))
    day = date(2026, 10, 30)
    end = day + timedelta(days=3)
    db.upsert_pdf_run('current', str(day), str(day), str(end), 337)
    flight = Flight('London Luton', 'Budapest', 'W1', datetime(2026, 10, 30, 8),
                    datetime(2026, 10, 30, 11), '08:00', '11:00')
    with db.connect() as conn:
        for offset in range(4):
            check_day = day + timedelta(days=offset)
            for index in range(336):
                db.replace_route_check('current', 'London', f'Airport {index}', check_day,
                                       [], connection=conn)
            db.replace_route_check('current', 'London', 'Budapest', check_day,
                                   [flight] if offset == 0 else [], complete=offset >= 2,
                                   connection=conn)
        db.replace_route_check('older', 'London', 'Budapest', day, [], connection=conn)

    class Graph:
        def edges_for_day(self, day):
            return {('Liverpool', 'Athens')}

    graph = Graph()
    with patch.object(db, 'connect', wraps=db.connect) as connections:
        cache = SearchCache(db, 'current', now=datetime(2026, 10, 30, tzinfo=timezone.utc))
        rows, missing = cached_scan_itineraries(graph, cache, 'London', None, day,
                                                max_stops=0, pdf_run_id='current')
        assert len(rows) == len(rows[0]['legs']) == 1
        leg = rows[0]['legs'][0]
        assert flight.to_dict().items() <= leg.items()
        assert leg['status'] == 'Awaiting refresh' and not leg['check_complete']
        assert missing == 1  # Only the partial check without flights.
        assert cache.missing == {('London', 'Budapest', '2026-10-31')}
        assert cache.get_flights('London', 'Budapest', end) == []
        assert cache.get_flights('London', 'Budapest', end + timedelta(days=1)) == []
        assert connections.call_count <= 2

    db.replace_route_check('current', 'London', 'Budapest', day, [])
    fresh, missing = cached_scan_itineraries(graph, db, 'London', 'Budapest', day,
                                             max_stops=0, pdf_run_id='current')
    assert not fresh and missing == 1


def test_clock_reuse_preserves_local_day_zone_and_dst_checks():
    row = {'travel_date': '2026-10-24', 'departure_text': '22:00', 'arrival_text': '00:30'}
    _flight_clock.cache_clear()
    with patch('short_trips.parser.parse', side_effect=AssertionError('Not needed for HH:MM')):
        departure, arrival = flight_local_times(row, 'Liverpool', 'Budapest')
        assert arrival.isoformat() == '2026-10-25T00:30:00+02:00'
        assert flight_local_times(row, 'Liverpool', 'Budapest') == (departure, arrival)
        assert _flight_clock.cache_info().hits >= 3
        _, arrival = flight_local_times(row, 'Budapest', 'Liverpool')
        assert arrival.isoformat() == '2026-10-25T00:30:00+01:00'
        _, arrival = flight_local_times(dict(row, travel_date='2026-10-25'), 'Liverpool', 'Budapest')
        assert arrival.isoformat() == '2026-10-26T00:30:00+01:00'
        for day in ('2026-03-29', '2026-10-25'):
            with pytest.raises(ValueError, match='unambiguous'):
                flight_local_times(dict(row, travel_date=day, departure_text='01:30'), 'Liverpool', 'Budapest')


def test_history_checks_only_enough_ranked_dates_to_fill_limit(tmp_path):
    path = tmp_path / 'history.db'
    with _connect(str(path)) as conn:
        for snapshot, day in enumerate((16, 23), 1):
            stamp = f'2026-10-{day}T07:00:00'
            conn.execute('INSERT INTO snapshots VALUES(?,?,?,?,?)', (snapshot, snapshot, 'run', stamp, stamp))
            rows = [('Liverpool', 'Budapest', f'W{hour}', f'2026-10-{day}T{hour:02}:00+01:00',
                     f'2026-10-{day}T{hour+3:02}:00+02:00') for hour in (8, 12, 13, 14, 15)]
            # The second Sunday lands after the autumn clock change.
            offset = 2 if day == 16 else 1
            rows.append(('Budapest', 'Liverpool', 'BACK', f'2026-10-{day+2}T16:00+0{offset}:00',
                         f'2026-10-{day+2}T18:00+0{offset-1}:00'))
            conn.executemany('''INSERT INTO flight_appearances
                (snapshot_id,pdf_run_id,origin,destination,travel_date,flight_code,departure,arrival,fetched_at)
                VALUES (?,?,?,?,?,?,?,?,?)''', [
                    (snapshot, 'run', a, b, dep[:10], code, dep, arr, stamp) for a, b, code, dep, arr in rows
                ])
    args = dict(now=datetime(2026, 10, 30, 10, tzinfo=timezone.utc), path=path)
    with patch.object(historical_trips, 'local_datetime', wraps=historical_trips.local_datetime) as parse:
        top = historical_trips.historical_trip_patterns({}, ['Liverpool'], ['Liverpool'], limit=1, **args)
        assert parse.call_count == 8  # Today's 08:00 has passed, noon is eligible.
    full = historical_trips.historical_trip_patterns({}, ['Liverpool'], ['Liverpool'], **args)
    assert top['patterns'] == full['patterns'][:1]
    assert [p['outbound_code'] for p in full['patterns']] == ['W12', 'W13', 'W14', 'W15', 'W8']
    assert full['patterns'][-1]['sort_date'] == '2026-11-06'
