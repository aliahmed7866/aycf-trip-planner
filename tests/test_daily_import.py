"""Daily cache startup must stay local and preserve exact verification evidence."""
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone

import pytest

from cache_db import ScanCacheDB
import daily_verification as daily
from scanner import Flight


DAY = date(2026, 9, 12)
STAMP = '2026-09-11T00:15:00.123456'
PAIRS = [('London Luton', 'Budapest'), ('London Gatwick', 'Budapest')]


@pytest.fixture
def db(monkeypatch):
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 9, 11, 0, 30, tzinfo=timezone.utc).astimezone(tz)

    monkeypatch.setattr(daily, 'datetime', Clock)
    return ScanCacheDB()


def flight(code='W1'):
    dep = datetime.combine(DAY, datetime.min.time()) + timedelta(hours=12)
    return Flight('LTN', 'BUD', code, dep, dep + timedelta(hours=2), '12:00', '14:00', '2h')


def test_import_uses_utc_order_and_preserves_the_actual_observation(db):
    latest = '2026-09-10T23:20:00-01:00'
    for code, stamp in [('latest', latest), ('older', STAMP), ('future', '2026-09-11T00:31:00'),
                        ('yesterday', '2026-09-11T02:00:00+03:00'), ('invalid', '2026-09-11T??')]:
        db.replace_route_check(code, 'London', 'Budapest', DAY, [flight(code)],
                               checked_pairs=PAIRS, observed_at=stamp)
    cache = daily.DailyVerification(db)
    assert cache.get('London Luton', 'BUD', DAY) == (latest, [flight('latest')])
    assert cache.get('LGW', 'Budapest', DAY) == (latest, [])
    assert cache.get('BUD', 'LTN', DAY) is None
    assert cache.get('LTN', 'BUD', DAY + timedelta(days=1)) is None


def test_current_airport_record_wins_and_expired_sibling_can_be_replaced(db):
    cache = daily.DailyVerification(db)
    original = '2026-09-11T00:03:00'
    cache.save('LTN', 'BUD', DAY, [flight('original')], original)
    cache.save('LGW', 'BUD', DAY, [], '2026-09-10T23:59:00')
    db.replace_route_check('run', 'London', 'Budapest', DAY, [], checked_pairs=PAIRS, observed_at=STAMP)
    restored = daily.DailyVerification(db)
    assert restored.get('LTN', 'BUD', DAY) == (original, [flight('original')])
    assert restored.get('LGW', 'BUD', DAY) == (STAMP, [])


def test_concurrent_airport_observation_wins_over_group_backfill(db, monkeypatch):
    cache = daily.DailyVerification(db)
    db.replace_route_check('run', 'London', 'Budapest', DAY, [], checked_pairs=PAIRS, observed_at=STAMP)
    original = cache._group_observations
    recent = '2026-09-11T00:25:00'

    def race(rows, retained):
        cache.save('LTN', 'BUD', DAY, [flight()], recent)
        return original(rows, retained)

    monkeypatch.setattr(cache, '_group_observations', race)
    cache._import_verified_groups()
    assert cache.get('LTN', 'BUD', DAY) == (recent, [flight()])
    assert cache.get('LGW', 'BUD', DAY) == (STAMP, [])


@pytest.mark.parametrize('damage', [
    'UPDATE route_checks SET complete=0',
    'UPDATE route_checks SET request_pairs_json=NULL',
    "UPDATE route_checks SET request_pairs_json='broken'",
    """UPDATE route_checks SET request_pairs_json='[["LTN","BUD"], "AB"]'""",
    'UPDATE route_checks SET flight_count=0',
    'DELETE FROM route_flights',
    'UPDATE route_flights SET physical_origin=NULL',
    "UPDATE route_flights SET physical_destination='FCO'",
    "UPDATE route_flights SET departure='invalid'",
])
def test_partial_or_unproven_groups_cannot_create_even_an_empty_sibling(db, damage):
    db.replace_route_check('run', 'London', 'Budapest', DAY, [flight()],
                           checked_pairs=PAIRS, observed_at=STAMP)
    with db.connect() as conn:
        conn.execute(damage)
    cache = daily.DailyVerification(db)
    assert cache.get('LTN', 'BUD', DAY) is None
    assert cache.get('LGW', 'BUD', DAY) is None


def test_import_uses_bounded_reads_and_no_warm_cache_writes(db, monkeypatch):
    for i in range(50):
        origin = f'Airport {i}'
        db.replace_route_check('run', origin, 'BUD', DAY, [],
                               checked_pairs=[(origin, 'BUD')], observed_at=STAMP)
    original = db.connect
    connections, statements = [], []

    @contextmanager
    def traced():
        connections.append(True)
        with original() as conn:
            conn.set_trace_callback(lambda sql: statements.append(sql.split()[0].upper()))
            yield conn

    monkeypatch.setattr(db, 'connect', traced)
    for warm in (False, True):
        connections.clear()
        statements.clear()
        daily.DailyVerification(db)
        assert len(connections) <= 2
        assert statements.count('SELECT') <= 2
        if warm:
            assert not {'INSERT', 'UPDATE', 'DELETE', 'REPLACE'}.intersection(statements)
        with original() as conn:
            assert conn.execute('SELECT count(*) FROM daily_airport_checks').fetchone()[0] == 50
