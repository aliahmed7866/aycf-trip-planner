"""Independent no-key feed budget; existing SerpApi credentials/quotas stay intact."""
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import uuid

from feeder_store import _utc_now, _departure_date
from feeder_trips import MANCHESTER_DAYS, normalize_offer
from feeder_ryanair import FreeFeedError, SOURCE, fetch_ryanair_day

TTL = 6 * 3600
SCAN_TTL = 3600
ERROR_TTL = 15 * 60
LIMIT_24H = 12
BATCH_LIMIT = MANCHESTER_DAYS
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
                    id INTEGER PRIMARY KEY CHECK(id=1), enabled INTEGER NOT NULL DEFAULT 1,
                    blocked_until REAL NOT NULL DEFAULT 0,
                    retry_after REAL NOT NULL DEFAULT 0,
                    automatic_version INTEGER NOT NULL DEFAULT 1);
                INSERT OR IGNORE INTO free_fare_settings(id) VALUES(1);
            ''')
            # This release makes the previously default-off free source automatic.
            # Activate legacy settings once, then retain every later explicit pause.
            # Checking the schema under the write lock also makes startup migration
            # safe when the web app and Termux supervisor start together.
            db.execute('BEGIN IMMEDIATE')
            columns = {row['name'] for row in db.execute('PRAGMA table_info(free_fare_settings)')}
            if 'automatic_version' not in columns:
                db.execute('ALTER TABLE free_fare_settings ADD COLUMN automatic_version INTEGER NOT NULL DEFAULT 0')
            if 'retry_after' not in columns:
                db.execute('ALTER TABLE free_fare_settings ADD COLUMN retry_after REAL NOT NULL DEFAULT 0')
            if 'google_enabled' not in columns:
                db.execute('ALTER TABLE free_fare_settings ADD COLUMN google_enabled INTEGER NOT NULL DEFAULT 1')
            db.execute('UPDATE free_fare_settings SET enabled=1, automatic_version=1 WHERE automatic_version<1')

    def set_enabled(self, enabled):
        with self.store._connection() as db:
            db.execute('UPDATE free_fare_settings SET enabled=? WHERE id=1', (int(bool(enabled)),))

    def set_google_enabled(self, enabled):
        with self.store._connection() as db:
            db.execute('UPDATE free_fare_settings SET google_enabled=? WHERE id=1', (int(bool(enabled)),))

    def status(self, now=None):
        current = _utc_now(now).timestamp()
        with self.store._connection() as db:
            settings = dict(db.execute('SELECT * FROM free_fare_settings WHERE id=1').fetchone())
            reservations = [row[0] for row in db.execute(
                'SELECT reserved FROM free_fare_requests WHERE reserved>? ORDER BY reserved', (current-86400,))]
            searches = [dict(row) for row in db.execute('SELECT * FROM free_fare_searches ORDER BY day DESC LIMIT 30')]
        count = len(reservations)
        budget_due = reservations[count-LIMIT_24H]+86400 if count >= LIMIT_24H else current
        for row in searches:
            row.pop('token', None)
            row['checked_at'] = self._iso(row['checked'])
        return {'enabled':bool(settings['enabled']), 'google_enabled':bool(settings['google_enabled']),
                'blocked':settings['blocked_until'] > current,
                'blocked_until':settings['blocked_until'], 'budget_due':budget_due,
                'retry_after':settings['retry_after'],
                'usage':count, 'limit':LIMIT_24H, 'searches':searches, 'batch_limit':BATCH_LIMIT}

    @staticmethod
    def _iso(stamp):
        return datetime.fromtimestamp(stamp, timezone.utc).isoformat() if stamp is not None else None

    def plan(self, days, now=None, *, after_scan=False):
        """Describe useful date checks without calling a provider or reserving quota.

        Eligibility is independent of the pause switch so a manual check can
        still run while automatic checks are paused. Automatic callers must
        honour ``enabled``; ``refresh(automatic=True)`` enforces it atomically.
        """
        current = _utc_now(now).timestamp()
        status = self.status(current)
        days = list(dict.fromkeys(days))
        rows = {row['day']: row for row in status['searches']}
        due, running, pending, checked, eligibility = [], [], [], [], []
        fresh_dates, partial_dates = [], []
        interval = SCAN_TTL if after_scan else TTL
        global_due = max(current, status['blocked_until'], status['budget_due'], status['retry_after'])
        for day in days:
            row = rows.get(day)
            eligible = current
            fresh = False
            if row:
                if row['checked'] is not None:
                    checked.append(row['checked'])
                if row['state'] == 'running':
                    eligible = row['lease_until'] or current
                    if eligible > current:
                        running.append(day)
                elif row['checked'] is not None:
                    eligible = row['checked'] + (interval if row['state'] == 'complete' else ERROR_TTL)
                    fresh = row['state'] == 'complete' and eligible > current
            if fresh:
                fresh_dates.append(day)
                if row['partial']:
                    partial_dates.append(day)
            else:
                pending.append(day)
            eligible = max(eligible, global_due)
            eligibility.append(eligible)
            if eligible <= current:
                due.append(day)
        # A new fourth day goes first, then the oldest checks. A bad response
        # on one date cannot repeatedly hold up the others after a cooldown.
        due.sort(key=lambda day: (rows.get(day, {}).get('state') == 'error',
                                  rows.get(day, {}).get('checked') or 0))
        next_due = self._iso(min(eligibility)) if eligibility else None
        if not status['enabled']:
            state, message = 'paused', 'Free automatic checks are paused. Saved connections are still available.'
        elif not days:
            state, message = 'waiting', 'Waiting for a current AYCF scan.'
        elif status['blocked']:
            state, message = 'blocked', 'Ryanair asked us to pause. Checks will resume automatically after the cooldown.'
        elif status['usage'] >= LIMIT_24H:
            state, message = 'limited', 'Ryanair checks have reached their daily limit. They’ll resume automatically.'
        elif status['retry_after'] > current:
            state, message = 'cooling', 'The last Ryanair check could not finish. Ryanair checks will retry after a short pause.'
        elif due:
            state, message = 'due', 'Manchester departure dates are ready for a free fare check.'
        elif running:
            state, message = 'running', 'Checking Ryanair fares in the background. Your connections will update when ready.'
        elif pending:
            state, message = 'cooling', 'The last Ryanair check could not finish. It will retry automatically after a short pause.'
        else:
            state, message = 'ready', 'Manchester departure dates checked. New checks run automatically when due.'
        return {'enabled':status['enabled'], 'state':state, 'message':message,
                'due_dates':due, 'running':running, 'pending_dates':pending,
                'fresh_dates':fresh_dates, 'partial_dates':partial_dates,
                'checked_at':self._iso(max(checked)) if checked else None,
                'next_due':next_due, 'checked_count':len(fresh_dates), 'total_count':len(days),
                'usage':status['usage'], 'limit':LIMIT_24H, 'batch_limit':BATCH_LIMIT}

    def refresh(self, day, now=None, fetcher=None, *, automatic=False, after_scan=False):
        current = _utc_now(now)
        if not isinstance(day, str) or date.fromisoformat(day).isoformat() != day:
            raise ValueError('Choose a valid Manchester departure date.')
        if not current.date() - timedelta(days=1) <= date.fromisoformat(day) <= current.date() + timedelta(days=14):
            raise ValueError('Only near-term departure dates can be checked.')
        stamp, token, query = current.timestamp(), uuid.uuid4().hex, 'ryanair:MAN:' + day
        with self.store._connection() as db:
            db.execute('BEGIN IMMEDIATE')
            settings = db.execute('SELECT * FROM free_fare_settings WHERE id=1').fetchone()
            if automatic and not settings['enabled']:
                return {'state':'paused', 'cached':True, 'message':'Automatic Ryanair checks are paused.'}
            row = db.execute('SELECT * FROM free_fare_searches WHERE day=?', (day,)).fetchone()
            if row and row['state'] == 'running' and (row['lease_until'] or 0) > stamp:
                return {'state':'running', 'cached':True, 'message':'This free date check is already running.'}
            interval = SCAN_TTL if after_scan else TTL
            if row and row['state'] != 'running' and row['checked'] is not None and stamp - row['checked'] < (interval if row['state'] == 'complete' else ERROR_TTL):
                return {'state':row['state'], 'cached':True, 'message':row['message']}
            blocked = settings['blocked_until']
            count = db.execute('SELECT COUNT(*) FROM free_fare_requests WHERE reserved>?', (stamp-86400,)).fetchone()[0]
            if blocked > stamp or count >= LIMIT_24H:
                return {'state':'blocked', 'cached':True, 'message':'Free Ryanair checks are cooling down or have reached the 12/day limit. Saved fares and SerpApi remain available.'}
            if settings['retry_after'] > stamp:
                return {'state':'cooling', 'cached':True, 'message':'The free Ryanair feed is taking a short pause after an unsuccessful check. Saved fares are unchanged.'}
            db.execute('DELETE FROM free_fare_requests WHERE reserved<?', (stamp-31*86400,))
            db.execute('INSERT INTO free_fare_requests VALUES(?)', (stamp,))
            db.execute('''INSERT INTO free_fare_searches(day,state,message,token,lease_until)
                VALUES(?,'running','Checking free Ryanair fares.',?,?) ON CONFLICT(day) DO UPDATE SET
                state='running',message=excluded.message,token=excluded.token,lease_until=excluded.lease_until''', (day,token,stamp+LEASE))
        blocked, partial, offers = False, False, None
        try:
            result = (fetcher or fetch_ryanair_day)(day, now=current)
            raw, other = result['offers'], result.get('over_budget', [])
            if not isinstance(raw, list) or not isinstance(other, list) or len(raw) + len(other) > 500:
                raise ValueError
            offers = []
            for item in raw + other:
                offer = normalize_offer({**item,'source':SOURCE}, now=current)
                if _departure_date(offer) != day or offer['airline'] != 'Ryanair':
                    raise ValueError
                offers.append(offer)
            partial = bool(result.get('partial'))
            cheap = sum(Decimal(offer['price_gbp']) < 40 for offer in offers)
            message = f'{len(offers)} Ryanair fare(s) returned, {cheap} under £40. Other flights may be available.'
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
                retained = {self.store._put_offer(db, item, query, keep_newer=True)['id'] for item in offers}
                # Only complete pages supersede absent observations. Delay the
                # removal so returned flights can retain their newest price.
                if not partial:
                    rows = db.execute('SELECT id FROM offers WHERE provider_query_key=?', (query,)).fetchall()
                    db.executemany('DELETE FROM offers WHERE id=?',
                                   [(row['id'],) for row in rows if row['id'] not in retained])
            if blocked:
                db.execute('UPDATE free_fare_settings SET blocked_until=MAX(blocked_until,?) WHERE id=1', (finished.timestamp()+TTL,))
            if state == 'error':
                # A source failure must cool down every date, otherwise another
                # tab or the next automatic batch can immediately retry it.
                db.execute('UPDATE free_fare_settings SET retry_after=MAX(retry_after,?) WHERE id=1',
                           (finished.timestamp()+ERROR_TTL,))
            db.execute('UPDATE free_fare_searches SET state=?,checked=?,message=?,token=NULL,lease_until=NULL,partial=? WHERE day=?',
                       (state,finished.timestamp(),message,int(partial),day))
        return {'state':state,'cached':False,'message':message,'offers':len(offers or []),'partial':partial}

    def check_dates(self, days, *, automatic=False, now=None, fetcher=None, after_scan=False,
                    cancelled=None):
        checked = []
        plan = self.plan(days, now, after_scan=after_scan)
        if automatic and not plan['enabled']:
            return checked
        requests = 0
        # Stop at the remaining allowance instead of asking the store for
        # another date and reporting the local cap as a provider refusal.
        # refresh() still enforces the live rolling limit under its write lock.
        slots = min(BATCH_LIMIT, plan['limit'] - plan['usage'])
        # Cache hits and another worker's leases never consume a batch slot.
        for day in plan['due_dates']:
            if cancelled and cancelled():
                break
            result = self.refresh(day, now=now, fetcher=fetcher, automatic=automatic, after_scan=after_scan)
            checked.append({'date':day, **result})
            requests += int(not result['cached'])
            if result['state'] in {'blocked','error','paused','cooling'} or requests >= slots:
                break
        return checked
