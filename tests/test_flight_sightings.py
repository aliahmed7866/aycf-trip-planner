"""Local flight history is separate from current availability."""
from route_history import _connect, flight_history


def test_exact_numbers_physical_airports_and_reused_observations(tmp_path):
    path = tmp_path / 'archive.sqlite3'
    with _connect(path) as db:
        for index, (hour, number, airport) in enumerate([
                (5, 'W6 2201', 'London Luton'), (5, 'W62201', 'London Luton'),
                (8, 'W62201', 'London Luton'), (9, 'W62201', 'London Gatwick'),
                (10, 'W6220', 'London Luton')], 1):
            stamp = f'2026-10-11T{hour:02d}:10:00+00:00'
            db.execute("INSERT INTO snapshots VALUES(?,?,'r',?,?)", (index, index, stamp, stamp))
            db.execute("""INSERT INTO flight_appearances (
                snapshot_id,pdf_run_id,origin,destination,travel_date,flight_code,departure,arrival,
                physical_origin,physical_destination,fetched_at)
                VALUES(?,'r','London','Budapest','2026-10-12',?,'07:30','10:30',?,'Budapest',?)""",
                       (index, number, airport, stamp))
    gatwick, luton = flight_history('w6 2201', path)
    assert luton['from_airport'] == 'London Luton' and luton['observations'] == 2
    assert (luton['first_seen'], luton['last_seen']) == ('2026-10-11 05:10:00', '2026-10-11 08:10:00')
    assert gatwick['previous'] and not gatwick['latest']
    assert flight_history('', path)[0]['number'] == 'W6220'
    assert not flight_history('W6%', path)
