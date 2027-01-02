"""Bounded parallel AYCF route fetches with shared global request pacing."""

from __future__ import annotations

import threading
import time
from itertools import islice
import requests as http_requests
from concurrent.futures import CancelledError, ThreadPoolExecutor, as_completed
from scanner import WizzAvailabilityUnknown, WizzSessionExpired, WizzIntegrationChanged, WizzRequestRejected
import wizz_rate_limit
from scan_observability import log as print
from scan_service_errors import ServiceFailureTracker, ServicePause, NetworkPause, pending_route_error

SCAN_PAUSES = (ServicePause, NetworkPause)
PRESERVABLE_FAILURES = (wizz_rate_limit.WizzRateLimited, WizzSessionExpired,
                       WizzIntegrationChanged, WizzRequestRejected, http_requests.RequestException)


def fetch_group(client, requests, day, *, service_failures=None, daily_cache=None):
    """Attempt every concrete airport; retain verified flights if another is unknown."""
    requests = list(requests)
    flights, checked, unknown = [], [], []
    service_failures = service_failures or ServiceFailureTracker()
    for a, b in requests:
        try:
            service_failures.check()
            try:
                if daily_cache:
                    # A cached sibling airport says nothing about live service
                    # health and must not clear the consecutive error count.
                    rows = daily_cache.check(client, a, b, day, on_live_success=service_failures.success)
                else:
                    rows = client.check(a, b, day)
                    service_failures.success()
            except http_requests.RequestException as exc:
                error = pending_route_error(exc, a, b, day)
                if error is None:
                    raise
                unknown.append(str(error))
                print(f'[AYCF] Deferred: {error}', flush=True)
                service_failures.failure(error)
                continue
        except WizzAvailabilityUnknown as exc:
            unknown.append(str(exc))
            continue
        except PRESERVABLE_FAILURES as exc:
            remaining = max(0, len(requests) - len(checked) - len(unknown))
            exc.partial_group = (flights, checked, unknown + [
                'Airport check pending after an interrupted request.'] * remaining)
            raise
        flights.extend(rows)
        checked.append((a, b))
    return flights, checked, unknown


class GlobalStartLimiter:
    def __init__(self, interval_seconds: float = 1.0):
        self._configured_interval = max(0.2, float(interval_seconds))
        self.interval = max(self._configured_interval, wizz_rate_limit.rate_limit_status()['effective_request_interval'])
        self._lock = threading.Lock()
        self._next = 0.0
        self._stopped = threading.Event()
        self.rate_limits = 0

    def cooldown(self, seconds):
        retained = wizz_rate_limit.rate_limit_status()
        with self._lock:
            self.rate_limits += 1
            self.interval = max(self._configured_interval, retained['effective_request_interval'])
            print(f"[AYCF] {wizz_rate_limit.rate_limit_message(retained)} Request spacing: {self.interval:.2f}s.", flush=True)

    def stop(self):
        self._stopped.set()

    def status(self):
        retained = wizz_rate_limit.rate_limit_status()
        with self._lock:
            self.interval = max(self._configured_interval, retained['effective_request_interval'])
            return {"rate_limit_responses": self.rate_limits, "effective_request_interval": self.interval,
                    "cooldown_remaining_seconds": max(0.0, retained['cooldown_until'] - time.time()),
                    "request_budget": wizz_rate_limit.request_budget_status()}

    def wait(self):
        # Recheck after waking: another worker may have extended the cooldown.
        # Allocate only the start that is actually due, never future slots.
        while True:
            if self._stopped.is_set():
                raise CancelledError("AYCF scan stopped")
            retained = wizz_rate_limit.check_cooldown()
            with self._lock:
                if self._stopped.is_set():
                    raise CancelledError("AYCF scan stopped")
                now = time.monotonic()
                self.interval = max(self._configured_interval, retained['effective_request_interval'])
                wait = self._next - now
                if wait <= 0:
                    self._next = now + self.interval
                    return
            self._stopped.wait(min(1.0, wait))


class ParallelFetcher:
    """One client per worker thread; coordinator owns persistence/progress."""

    def __init__(self, client_factory, workers: int = 3, start_interval: float = 1.0, daily_cache=None):
        self.daily_cache = daily_cache
        self.workers = max(1, min(5, int(workers)))
        self.client_factory = client_factory
        self.limiter = GlobalStartLimiter(start_interval)
        self._local = threading.local()
        self.service_failures = ServiceFailureTracker()

    def _client(self):
        client = getattr(self._local, "client", None)
        if client is None:
            client = self.client_factory()
            with self.limiter._lock:
                self.limiter._configured_interval = max(
                    self.limiter._configured_interval, float(getattr(client, 'min_delay', 0)))
            client._throttle = self.limiter.wait
            client._rate_limit_cooldown = self.limiter.cooldown
            self._local.client = client
        return client

    def _job(self, item):
        tier, origin, destination, day, origin_variants, destination_variants = item[:6]
        requests = item[6] if len(item) > 6 else [(a, b) for a in origin_variants for b in destination_variants if a != b]
        client = self._client()
        before = (
            client.live_requests,
            client.no_availability_responses,
            client.wallet_redirects,
            client.html_retries,
        )
        failure = None
        try:
            rows, checked, unknown = fetch_group(client, requests, day,
                                                service_failures=self.service_failures, daily_cache=self.daily_cache)
        except PRESERVABLE_FAILURES as exc:
            failure = exc
            rows, checked, unknown = exc.partial_group
        flights = list({(f.flight_code, f.departure, f.arrival, f.origin, f.destination): f for f in rows}.values())
        flights.sort(key=lambda f: f.departure)
        after = (
            client.live_requests,
            client.no_availability_responses,
            client.wallet_redirects,
            client.html_retries,
        )
        result = {
            "tier": tier,
            "origin": origin,
            "destination": destination,
            "day": day,
            "origin_variants": origin_variants,
            "destination_variants": destination_variants,
            "variants": origin_variants,
            "flights": flights,
            "checked_pairs": checked,
            "unknown": unknown,
            "live_requests": after[0] - before[0],
            "no_availability": after[1] - before[1],
            "wallet_redirects": after[2] - before[2],
            "html_retries": after[3] - before[3],
        }
        if failure is not None:
            if checked or (isinstance(failure, SCAN_PAUSES) and result["live_requests"]):
                failure.partial_result = result
            raise failure
        return result

    def run(self, items, on_result, on_unknown=None):
        items = iter(items)
        with ThreadPoolExecutor(max_workers=self.workers, thread_name_prefix="aycf") as pool:
            # One active job and one queued job per worker. Release each result
            # as soon as it is persisted instead of retaining a day's futures.
            futures = {}
            try:
                while True:
                    for item in islice(items, 2 * self.workers - len(futures)):
                        futures[pool.submit(self._job, item)] = item
                    if not futures:
                        break
                    future = next(as_completed(futures))
                    item = futures.pop(future)
                    try:
                        result = future.result()
                    except PRESERVABLE_FAILURES as exc:
                        partial = getattr(exc, 'partial_result', None)
                        if partial:
                            on_result(partial)
                        raise
                    except WizzAvailabilityUnknown as exc:
                        if on_unknown is None:
                            raise
                        on_unknown(item, exc)
                        continue
                    on_result(result)
            except BaseException as stopped:
                self.limiter.stop()
                for future in futures:
                    future.cancel()
                # Already-started calls may complete successfully while another
                # worker reports 429. Settle them before draining, then preserve
                # each verified result exactly once, without marking cancelled
                # or untouched groups complete.
                pool.shutdown(wait=True, cancel_futures=True)
                other_stop = None
                for future in futures:
                    if future.cancelled():
                        continue
                    try:
                        result = future.result()
                    except PRESERVABLE_FAILURES as exc:
                        result = getattr(exc, 'partial_result', None)
                        # A service or connection pause can race another worker.
                        # Never hide a concurrent provider stop or auth challenge.
                        if isinstance(stopped, SCAN_PAUSES) and not isinstance(exc, SCAN_PAUSES):
                            if other_stop is None or isinstance(exc, (wizz_rate_limit.WizzRateLimited, WizzRequestRejected)):
                                other_stop = exc
                    except Exception:
                        continue
                    if result:
                        on_result(result)
                if other_stop is not None:
                    raise other_stop
                raise
