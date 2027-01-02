"""Bounded automatic feeder checks from the current local AYCF cache."""
from __future__ import annotations

import json
import os
from contextlib import contextmanager
from pathlib import Path
import sys
import threading

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def local_scope_context(db):
    """Reproduce the planner's current identity without downloading a catalogue."""
    from recommendation_preferences import scan_scope_with_preferences
    from scan_scope import load_scope, scan_plan, scan_window, scan_run_id
    from scanner import CurrentRouteGraph

    directory = Path(os.environ.get('AYCF_CACHE_DIR', str(ROOT / 'cache'))) / 'direct-data'
    if not directory.is_dir() or not any(directory.glob('*.csv')):
        return None
    frame = CurrentRouteGraph(str(directory)).latest_frame()
    if frame.empty or not {'departure_from', 'departure_to', 'data_generated'}.issubset(frame.columns):
        return None
    scope = scan_scope_with_preferences(load_scope())
    pairs = sorted(set(zip(frame['departure_from'], frame['departure_to'])))
    plan = scan_plan(pairs, scope, days=scan_window(frame)['days'])
    generated = str(frame['data_generated'].iloc[0]).strip()
    run_id = scan_run_id(generated, scope, plan['routes'])
    if not run_id or not db.get_pdf_run(run_id):
        return None
    return {'run_id': run_id, 'scope': scope}


def _paths():
    state = Path(os.environ.get('AYCF_STATE_DIR', str(Path.home() / '.local/share/aycf'))).expanduser()
    path = Path(os.environ.get('AYCF_TERMUX_DB_PATH', str(state / 'aycf.sqlite3'))).expanduser()
    return state, path


def _early_refresh_allowed(db, run_id, free, days):
    """Only the first pass can spend spare allowance on still-fresh quotes."""
    from daily_verification import verified_today
    with db.connect() as conn:
        previous = conn.execute("""
            SELECT started_at FROM scan_runs
            WHERE pdf_run_id=? AND completed_at IS NOT NULL
            ORDER BY id DESC LIMIT 1
        """, (run_id,)).fetchone()
    if previous and verified_today(previous['started_at']):
        return False
    status = free.status()
    # Leave room for a full four-date cycle when these quotes expire.
    return status['limit'] - status['usage'] >= 2 * len(days)


@contextmanager
def prefetch_fares(db, run_id):
    """Start one no-key worker after Wizz preflight. Never pass it the Wizz client."""
    stopped = threading.Event()
    worker = None

    def collect():
        try:
            from feeder_free_store import FreeFareFeed
            from feeder_store import FeederStore
            from feeder_trips import manchester_days
            state, path = _paths()
            # Only the installed Termux checkout, using this exact run and DB.
            if path.resolve() != Path(db.path).resolve() or (state / 'planner.down').exists():
                return
            saved = db.get_pdf_run(run_id) or {}
            days = manchester_days({'window_start': str(saved.get('departure_start') or '')[:10],
                                    'window_end': str(saved.get('departure_end') or '')[:10]})
            if not days or stopped.is_set():
                return
            free = FreeFareFeed(FeederStore(path.with_name('feeder_quotes.sqlite3')))
            free.check_dates(days, automatic=True, after_scan=_early_refresh_allowed(db, run_id, free, days),
                             cancelled=lambda: stopped.is_set() or (state / 'planner.down').exists())
        except Exception:
            # Post-scan reconciliation and the scheduler can pick up any gaps.
            print('[AYCF] Manchester fare lookup deferred.', flush=True)

    try:
        worker = threading.Thread(target=collect, name='manchester-fares', daemon=True)
        worker.start()
    except RuntimeError:
        worker = None
    try:
        yield
        if worker:
            worker.join(timeout=2)
    finally:
        # Never delay Wizz recovery if a scan raises or the network stalls.
        stopped.set()


def run(*, scan_lock_owned=False, expected_run_id=None):
    # The standalone script and Python post-scan hook both use the same private
    # environment as the shell launchers. Do this before importing state paths.
    from termux.env_loader import load_termux_env
    load_termux_env()
    key = os.environ.get('AYCF_SERPAPI_KEY', '').strip()
    state, path = _paths()
    def switched_off():
        return (state / 'planner.down').exists()

    if switched_off():
        return {'state': 'paused', 'message': 'AYCF is switched off. Fare checks are paused.'}
    if not path.is_file():
        return {'state': 'waiting', 'message': 'Waiting for saved AYCF availability.'}
    from cache_db import ScanCacheDB
    from feeder_automation import run_auto_checks
    from feeder_free_store import FreeFareFeed
    from feeder_store import FeederStore
    from feeder_trips import feeder_opportunities, manchester_days, match_feeders
    from termux.run_state import process_lock

    def check():
        # The switch can change while this worker is acquiring the scan lock.
        if switched_off():
            return {'state': 'paused', 'message': 'AYCF is switched off. Fare checks are paused.'}
        db = ScanCacheDB(str(path))
        ctx = local_scope_context(db)
        if not ctx or (expected_run_id and ctx['run_id'] != expected_run_id):
            return {'state': 'waiting', 'message': 'Waiting for a scan matching the current route settings.'}
        report = feeder_opportunities(db, ctx['run_id'], ctx['scope'], countries=None, limit=None)
        store = FeederStore(path.with_name('feeder_quotes.sqlite3'))
        # First use initializes the free source automatically; visiting the
        # Manchester page or configuring a SerpApi key is not a prerequisite.
        free = FreeFareFeed(store)
        from feeder_ranking import rank_feeder_targets
        days = manchester_days(report)
        if not days and report.get('window_start'):
            return {'state':'waiting', 'message':'Waiting for an AYCF scan covering today.'}
        free_results = []
        google_results = []
        if free.status()['enabled'] and days:
            # Rematch the latest Wizz observations without charging for a
            # second four-date batch just because a scan took over an hour.
            free_results = free.check_dates(days, automatic=True, cancelled=switched_off)
            if report.get('opportunities') and free.status()['google_enabled'] and not switched_off():
                from feeder_google import GooglePageChecks
                try:
                    report['manchester_hubs'] = store.recent_manchester_hubs()
                    google_results = GooglePageChecks(store).fill_gaps(
                        report, rank_feeder_targets(report), days, cancelled=switched_off)
                except Exception:
                    google_results = [{'state':'error', 'message':'Google page checks deferred.'}]
        if switched_off():
            return {'state':'paused', 'message':'AYCF is switched off. Fare checks are paused.'}
        plan = free.plan(days)
        failure = next((item for item in free_results if item['state'] in {'error','blocked','paused'}), None)
        completed = any(item['state'] == 'complete' for item in free_results)
        result = {'state': failure['state'] if failure else (
                      'complete' if completed and not plan['pending_dates'] else plan['state']),
                  'message': failure['message'] if failure else plan['message'], 'next_due': plan['next_due']}
        if key:
            try:
                if 'manchester_hubs' not in report:
                    report['manchester_hubs'] = store.recent_manchester_hubs()
                optional = run_auto_checks(store, report, key, bundle=True)
            except Exception:
                optional = {'state':'error', 'message':'Optional SerpApi searches deferred.'}
            if days and plan['enabled']:
                # A missing credit or timeout must not turn a successful
                # four-day lookup into a failed scan or hide its next due time.
                result = {**optional, **result, 'serpapi_state':optional['state'],
                          'serpapi_next_due':optional.get('next_due')}
            else:
                result = optional
        if days:
            # Always rematch the latest scan, including days reused from cache.
            matches = match_feeders(report, store.list_offers(from_day=days[0]))
            result.update(free_checks=free_results, google_checks=google_results, airline_state=plan['state'],
                          dates=days, checked_dates=plan['fresh_dates'], connections=len(matches),
                          free_usage=plan['usage'], free_limit=plan['limit'])
            if matches and result['state'] in {'blocked','error','cooling','limited'}:
                result.update(state='partial', message='Connections available. Some fare checks are waiting to retry.')
        return result

    try:
        if scan_lock_owned:
            return check()
        # Hold the lock through this short batch so a scan cannot start midway
        # through the snapshot. The controller separately locks fare batches.
        with process_lock(state / 'scan.lock') as acquired:
            if not acquired:
                return {'state': 'scan_busy', 'message': 'Fare checks deferred while the AYCF scan is running.'}
            return check()
    except Exception:
        # No provider URLs, API keys or raw exceptions in scheduler logs.
        return {'state': 'error', 'message': 'Automatic fare checks could not run; saved fares are unchanged.'}


def log_summary(result):
    # The UI retains the previous batch while waiting. Logging that full batch
    # on every wake made old quotes look new and crowded out scan diagnostics.
    from datetime import datetime
    try:
        last = datetime.fromisoformat(result['last_batch_at'])
        checked = datetime.fromisoformat(result['last_checked'])
        reused = checked > last
    except (ValueError, TypeError, KeyError):
        reused = False
    state = result.get('state', 'unknown')
    if reused and state == 'complete' and not result.get('free_checks'):
        state = 'waiting'
    return {'fares': state, 'next_due': result.get('next_due'),
            'ryanair': result.get('airline_state'), 'serpapi': result.get('serpapi_state'),
            'free_checks': len(result.get('free_checks') or []),
            'checked_dates': len(result.get('checked_dates') or []),
            'total_dates': len(result.get('dates') or []),
            'free_usage': result.get('free_usage'), 'free_limit': result.get('free_limit'),
            'google_checks': len(result.get('google_checks') or []),
            'connections': result.get('connections', 0),
            'last_batch_at': result.get('last_batch_at')}


if __name__ == '__main__':
    print(json.dumps(log_summary(run()), sort_keys=True))
