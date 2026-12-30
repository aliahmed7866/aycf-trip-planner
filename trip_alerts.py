"""One local notification for a saved itinerary when every exact leg qualifies."""
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path

from airport_catalog import airport_code
from flight_eligibility import open_and_checked, now_utc
from scan_scope import exclusions_fingerprint, endpoint_excluded
from short_trips import cached_legs
from trip_notebook import _connection, _notebook_path, is_cash_leg, normalize_snapshot

UTC = timezone.utc


def _key(leg, saved=False):
    dep, arr = ((datetime.fromisoformat(leg[k + '_iso']) for k in ('departure', 'arrival'))
                if saved else (leg['dep'], leg['arr']))
    return (airport_code(leg['origin']), airport_code(leg['destination']),
            ''.join(leg['flight_code'].upper().split()), dep.astimezone(UTC), arr.astimezone(UTC))


def _matches_fare(fare, leg, airline, cap):
    return (fare['airline'] == airline and Decimal(fare['price_gbp']) <= Decimal(cap)
            and (fare['origin'], fare['destination'], fare['flight_number'],
                 datetime.fromisoformat(fare['departure']), datetime.fromisoformat(fare['arrival'])) == _key(leg, True))


def _fares_ok(plan, store, now):
    from feeder_kiwi import KiwiChecks
    from feeder_trips import current_fares, _hours_setting
    if not store:
        return False
    first, last = plan['legs'][0], plan['legs'][-1]
    latest = current_fares(store.list_offers(from_day=first['departure_iso'][:10], include_past_manual=False), now=now)
    if not any(_matches_fare(fare, first, plan['airline'], plan['price_gbp']) for fare in latest):
        return False
    if not plan.get('return_gbp'):
        return True
    if plan.get('return_source') == 'manual':
        age = now - datetime.fromisoformat(last['checked_utc'])
        return timedelta(0) <= age <= timedelta(hours=_hours_setting('AYCF_FEEDER_FARE_MAX_AGE_HOURS', 6))
    quotes = KiwiChecks(store).home_fares(airport_code(last['origin']), last['departure_iso'][:10], now=now)
    return any(_matches_fare(fare, last, plan['return_airline'], plan['return_gbp']) for fare in quotes)


def _available(scan, scope, now):
    run = scan.latest_completed_pdf_run()
    latest = scan.latest_pdf_run()
    if not run or not latest or run['run_id'] != latest['run_id']:
        return None
    previous = json.loads(run.get('scope_json') or '{}')
    if not isinstance(previous, dict) or exclusions_fingerprint(scope) != exclusions_fingerprint(previous):
        return None
    return {_key(leg) for leg in cached_legs(scan, run, scope, now)
            if open_and_checked(dict(leg, local=True))
            and not any(endpoint_excluded(leg[k], scope) for k in ('origin', 'destination'))}


def _claim(identity, now):
    # A short lease prevents two simultaneous scan completions sending twice.
    with _connection() as conn:
        return conn.execute('''UPDATE trip_alerts SET lease_until=? WHERE id=? AND sent_at IS NULL
                               AND lease_until<=?''', (now.timestamp()+120, identity, now.timestamp())).rowcount


def check_trip_alerts(scan, scope, notify, send, summary):
    if not _notebook_path().exists():
        return
    with _connection() as conn:
        rows = conn.execute('''SELECT id,snapshot,matched_at FROM trip_alerts JOIN saved_trips USING(id)
                               WHERE sent_at IS NULL''').fetchall()
    if not rows:
        return
    now = now_utc()
    available = _available(scan, scope, now)
    store = None
    for row in rows:
        try:
            plan = normalize_snapshot(json.loads(row['snapshot']))
            legs = plan['legs']
            if datetime.fromisoformat(legs[0]['departure_iso']) <= now:
                continue
            summary['checked'] += 1
            if available is None:
                summary['uncovered'] += 1
                continue
            if any(_key(leg, True) not in available for i, leg in enumerate(legs) if not is_cash_leg(plan, i)):
                continue
            if plan['kind'] == 'manchester':
                from feeder_store import FeederStore
                path = Path(scan.path).with_name('feeder_quotes.sqlite3')
                if store is None and path.exists():
                    store = FeederStore(path)
                if not _fares_ok(plan, store, now):
                    continue
            identity = row['id']
            with _connection() as conn:
                summary['new_matches'] += conn.execute(
                    'UPDATE trip_alerts SET matched_at=? WHERE id=? AND matched_at IS NULL',
                    (now.isoformat(), identity)).rowcount
            if not notify or not _claim(identity, now):
                continue
            message = f"{plan['title']} · {legs[0]['departure']} · Back {legs[-1]['arrival']} · Recheck every flight."
            delivered, note = send('AYCF round trip seen', message, str(1000000 + int(identity[:7], 16)))
            summary['notifications' if delivered else 'notification_failures'] += 1
            with _connection() as conn:
                conn.execute('UPDATE trip_alerts SET sent_at=?, lease_until=0, error=? WHERE id=?',
                             (now.isoformat() if delivered else None, '' if delivered else str(note)[:180], identity))
        except (ValueError, KeyError, TypeError, OverflowError):
            summary['errors'] += 1
