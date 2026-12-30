"""A cash fare for the home shortcut, without running the connection search."""
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import json
import sqlite3

from feeder_trips import current_fares, manchester_days
from short_trips import UK_ZONE


def flight_id(item):
    """A price-independent identity for the exact cash flight, including both instants."""
    key = [item[k] for k in ('destination', 'airline', 'flight_number', 'departure', 'arrival')]
    return hashlib.sha256(json.dumps(key).encode()).hexdigest()[:24]


def preview_offer(offer, destination=None):
    local = datetime.fromisoformat(offer['departure']).astimezone(UK_ZONE)
    return {'hub': offer['destination'], 'price': offer['price_gbp'],
            'time': local.strftime('%a %d %b · %H:%M'), 'over_budget': Decimal(offer['price_gbp']) >= 40,
            'day': local.date().isoformat(), 'flight': flight_id(offer), 'destination': destination}


def cached_preview(store, run, *, now=None):
    if not run:
        return None
    now = now or datetime.now(timezone.utc)
    days = manchester_days({'window_start': str(run.get('departure_start', ''))[:10],
                            'window_end': str(run.get('departure_end', ''))[:10]}, now=now)
    if not days:
        return None
    try:
        # Keep the main search responsive even during a fare-store update.
        # The date index also avoids loading historical manual observations.
        with store._connection() as db:
            db.execute('PRAGMA busy_timeout=50')
            rows = db.execute('SELECT payload FROM offers WHERE departure_date BETWEEN ? AND ?',
                              (days[0], days[-1])).fetchall()
        fares = current_fares((json.loads(row['payload']) for row in rows), now=now)
    except (sqlite3.Error, ValueError, TypeError, OverflowError):
        return None
    if not fares:
        return None
    offer = min(fares, key=lambda row: (Decimal(row['price_gbp']), row['departure'], row['destination']))
    return preview_offer(offer)
