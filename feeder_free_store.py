"""Independent no-key feed budget; existing SerpApi credentials/quotas stay intact."""
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import uuid

from feeder_store import _utc_now, _departure_date
from feeder_trips import normalize_offer
from feeder_ryanair import FreeFeedError, SOURCE, fetch_ryanair_day

TTL = 6 * 3600
ERROR_TTL = 15 * 60
LIMIT_24H = 12
BATCH_LIMIT = 3
LEASE = 120


class FreeFareFeed:
    def __init__(self, store):
        self.store = store
        with store._connection() as db:
            db.executescript('''
                CREATE TABLE IF NOT EXISTS free_fare_searches (
                    day TEXT PRIMARY KEY, state TEXT NOT NULL, checked REAL, message TEXT NOT NULL,
                    token TEXT, lease_until REAL, partial INTEGER NOT NULL DEFAULT 0);
                CREATE TABLE IF NOT EXISTS free_fare_requests (reserved REAL NOT NULL);
                CREATE TABLE IF NOT EXISTS free_fare_settings (
                    id INTEGER PRIMARY KEY CHECK(id=1), enabled INTEGER NOT NULL DEFAULT 0,
                    blocked_until REAL NOT NULL DEFAULT 0);
                INSERT OR IGNORE INTO free_fare_settings(id) VALUES(1);
            ''')

    def set_enabled(self, enabled):
        with self.store._connection() as db:
            db.execute('UPDATE free_fare_settings SET enabled=? WHERE id=1', (int(bool(enabled)),))

    def status(self, now=None):
        current = _utc_now(now).timestamp()
        with self.store._connection() as db:
            settings = dict(db.execute('SELECT * FROM free_fare_settings WHERE id=1').fetchone())
            count = db.execute('SELECT COUNT(*) FROM free_fare_requests WHERE reserved>?', (current-86400,)).fetchone()[0]
            searches = [dict(row) for row in db.execute('SELECT * FROM free_fare_searches ORDER BY day DESC LIMIT 30')]
        for row in searches:
            row.pop('token', None)
            row['checked_at'] = datetime.fromtimestamp(row['checked'], timezone.utc).isoformat() if row['checked'] else None
        return {'enabled':bool(settings['enabled']), 'blocked':settings['blocked_until'] > current,
                'usage':count, 'limit':LIMIT_24H, 'searches':searches, 'batch_limit':BATCH_LIMIT}

    def refresh(self, day, now=None, fetcher=None):
        current = _utc_now(now)
        if not isinstance(day, str) or date.fromisoformat(day).isoformat() != day:
            raise ValueError('Choose a valid Manchester departure date.')
        if not current.date() - timedelta(days=1) <= date.fromisoformat(day) <= current.date() + timedelta(days=14):
            raise ValueError('Only near-term departure dates can be checked.')
        stamp, token, query = current.timestamp(), uuid.uuid4().hex, 'ryanair:MAN:' + day
        with self.store._connection() as db:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute('SELECT * FROM free_fare_searches WHERE day=?', (day,)).fetchone()
            if row and row['state'] == 'running' and (row['lease_until'] or 0) > stamp:
                return {'state':'running', 'cached':True, 'message':'This free date check is already running.'}
            if row and row['checked'] is not None and stamp - row['checked'] < (TTL if row['state'] == 'complete' else ERROR_TTL):
                return {'state':row['state'], 'cached':True, 'message':row['message']}
            blocked = db.execute('SELECT blocked_until FROM free_fare_settings WHERE id=1').fetchone()[0]
            count = db.execute('SELECT COUNT(*) FROM free_fare_requests WHERE reserved>?', (stamp-86400,)).fetchone()[0]
            if blocked > stamp or count >= LIMIT_24H:
                return {'state':'blocked', 'cached':True, 'message':'Free Ryanair checks are cooling down or have reached the 12/day limit. Saved fares and SerpApi remain available.'}
            db.execute('DELETE FROM free_fare_requests WHERE reserved<?', (stamp-31*86400,))
            db.execute('INSERT INTO free_fare_requests VALUES(?)', (stamp,))
            db.execute('''INSERT INTO free_fare_searches(day,state,message,token,lease_until)
                VALUES(?,'running','Checking free Ryanair fares.',?,?) ON CONFLICT(day) DO UPDATE SET
                state='running',message=excluded.message,token=excluded.token,lease_until=excluded.lease_until''', (day,token,stamp+LEASE))
        blocked, partial, offers = False, False, None
        try:
            result = (fetcher or fetch_ryanair_day)(day, now=current)
            raw = result['offers']
            if not isinstance(raw, list) or len(raw) > 500:
                raise ValueError
            offers = []
            for item in raw:
                offer = normalize_offer({**item,'source':SOURCE}, now=current)
                if _departure_date(offer) != day or offer['airline'] != 'Ryanair' or Decimal(offer['price_gbp']) >= 40:
                    raise ValueError
                offers.append(offer)
            partial = bool(result.get('partial'))
            message = f'{len(offers)} indicative Ryanair fare(s) returned for {day}. Cheapest options only; missing fares are not sold out.'
            if partial:
                message += ' The feed returned a partial page.'
            state = 'complete'
        except FreeFeedError as exc:
            offers, state, message, blocked = None, 'error', str(exc), exc.code == 'blocked'
        except Exception:
            offers, state, message = None, 'error', 'The free fare check failed. Saved fares are unchanged.'
        finished = current if now is not None else _utc_now()
        with self.store._connection() as db:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute('SELECT token FROM free_fare_searches WHERE day=?', (day,)).fetchone()
            if not row or row['token'] != token:
                return {'state':'running', 'cached':True, 'message':'A newer free check has taken over.'}
            if offers is not None:
                # A truncated page cannot invalidate observations missing from it.
                if not partial:
                    db.execute('DELETE FROM offers WHERE provider_query_key=?', (query,))
                for offer in offers:
                    self.store._put_offer(db, offer, query)
            if blocked:
                db.execute('UPDATE free_fare_settings SET blocked_until=? WHERE id=1', (finished.timestamp()+TTL,))
            db.execute('UPDATE free_fare_searches SET state=?,checked=?,message=?,token=NULL,lease_until=NULL,partial=? WHERE day=?',
                       (state,finished.timestamp(),message,int(partial),day))
        return {'state':state,'cached':False,'message':message,'offers':len(offers or []),'partial':partial}

    def check_dates(self, days, *, automatic=False, now=None, fetcher=None):
        checked = []
        current = _utc_now(now)
        statuses = {row['day']:row for row in self.status(current)['searches']}
        def fresh(day):
            row = statuses.get(day)
            return bool(row and row['checked'] is not None and current.timestamp()-row['checked'] < (TTL if row['state']=='complete' else ERROR_TTL))
        # Discover dates outside the first batch before revisiting fresh dates.
        selected = sorted(dict.fromkeys(days), key=fresh)[:BATCH_LIMIT]
        for day in selected:
            if automatic and not self.status(now)['enabled']:
                break
            result = self.refresh(day, now=now, fetcher=fetcher)
            checked.append({'date':day, **result})
            if result['state'] in {'blocked','error'}:
                break
        return checked
