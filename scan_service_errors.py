"""Bound retries across route checks without turning failures into empty results."""
from collections import deque
import json
import threading

import requests


def is_service_error(exc):
    if not isinstance(exc, requests.HTTPError) or exc.response is None:
        return False
    if 500 <= exc.response.status_code < 600:
        return True
    if exc.response.status_code != 400:
        return False
    try:
        error = exc.response.json()
    except (ValueError, TypeError):
        return False
    # Some responses wrap the error object in a JSON string. Decode only
    # bounded JSON envelopes; never classify arbitrary text by a substring.
    for _ in range(2):
        if not isinstance(error, str):
            break
        try:
            error = json.loads(error)
        except (ValueError, TypeError):
            return False
    # A specific Wizz backend search exception, not arbitrary malformed requests.
    return (isinstance(error, dict) and error.get('code') == 'PASS-0000'
            and error.get('key') == 'wallet.error.generic'
            and str(error.get('message', '')).startswith('cyf.flights.FlightSearchException:'))


def is_legacy_backend_repair(status):
    """Recover only the known misclassified backend error in old saved status.

    Older diagnostics truncate the JSON body, so it cannot always be parsed.
    Require the old diagnostic prefix and all three provider error markers.
    """
    if status.get('state') != 'request_repair_required':
        return False
    message = str(status.get('message') or status.get('reason') or '')
    if not message.startswith('Wizz rejected AYCF search ') or ' with HTTP 400: ' not in message:
        return False
    body = message.split(' with HTTP 400: ', 1)[1]
    return all(marker in body for marker in (
        '"code":"PASS-0000"', '"key":"wallet.error.generic"',
        '"message":"cyf.flights.FlightSearchException:'))


def route_service_error(exc, origin, destination, day):
    # Deliberately omit captured URLs, request headers and response bodies.
    return requests.HTTPError(
        f'HTTP {exc.response.status_code} for {origin} -> {destination} on {day}; '
        'availability remains pending for a later scan.', response=exc.response)


def pending_route_error(exc, origin, destination, day):
    """Classify only recoverable, scoped checks. Never log transport details."""
    if is_service_error(exc):
        return route_service_error(exc, origin, destination, day)
    if isinstance(exc, (requests.exceptions.SSLError, requests.exceptions.ProxyError)):
        return None
    if isinstance(exc, (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError)):
        return requests.ConnectionError(
            f'Connection interrupted for {origin} -> {destination} on {day}; '
            'availability remains pending for a later scan.')
    return None


class NetworkPause(requests.ConnectionError):
    """A shared outage without an HTTP response or evidence of login expiry."""


class ServicePause(requests.HTTPError):
    """The shared failure threshold stopped dispatching airport checks."""

    def __init__(self, message, *, response, consecutive_500=False):
        super().__init__(message, response=response)
        self.consecutive_500 = consecutive_500


class ServiceFailureTracker:
    """Shared by workers; counts exhausted logical checks, not HTTP attempts."""

    def __init__(self):
        self._lock = threading.Lock()
        self._recent = deque(maxlen=10)
        self._consecutive = 0
        self._outage = None
        self._consecutive_500 = 0

    def _raise_if_paused(self):
        if isinstance(self._outage, NetworkPause):
            raise NetworkPause(str(self._outage))
        if self._outage is not None:
            # Each worker needs its own exception/partial-result attributes.
            raise ServicePause(str(self._outage), response=self._outage.response,
                               consecutive_500=self._outage.consecutive_500)

    def check(self):
        with self._lock:
            self._raise_if_paused()

    def success(self):
        with self._lock:
            self._recent.append(False)
            self._consecutive = 0
            self._consecutive_500 = 0

    def failure(self, exc):
        with self._lock:
            self._raise_if_paused()
            is_500 = exc.response is not None and exc.response.status_code == 500
            self._consecutive_500 = self._consecutive_500 + 1 if is_500 else 0
            self._recent.append(True)
            self._consecutive += 1
            if self._consecutive >= 3 or sum(self._recent) >= 5:
                reason = (f'{self._consecutive} consecutive failed checks' if self._consecutive >= 3
                          else f'failures on {sum(self._recent)} in the last {len(self._recent)} checks')
                message = f'Pausing scan after {reason}. {exc}'
                if exc.response is None:
                    self._outage = NetworkPause(message)
                else:
                    self._outage = ServicePause(message, response=exc.response,
                                                consecutive_500=self._consecutive_500 >= 3)
            self._raise_if_paused()
