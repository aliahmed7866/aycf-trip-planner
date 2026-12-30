"""Small no-key reader for Ryanair's unofficial public indicative fare finder.

One ordinary request, no browser, proxy service, challenge solving or retries.
The feed returns cheapest options, not a complete schedule or a reserved fare.
"""
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from email.utils import parsedate_to_datetime
import re
from urllib.parse import urlencode

import requests

from feeder_provider import _local_clock
from feeder_trips import normalize_offer
from feeder_catalog import fare_zone
from short_trips import UK_ZONE

UTC = timezone.utc
SOURCE = 'Ryanair fare finder (indicative)'
ENDPOINT = 'https://services-api.ryanair.com/farfnd/v4/oneWayFares'
MESSAGES = {
    'blocked': 'Ryanair declined this request. Free checks will pause for six hours; SerpApi and manual fares remain available.',
    'network': 'The free Ryanair feed could not be reached. Saved fares are unchanged.',
    'invalid': 'The free Ryanair feed returned an unfamiliar response. Saved fares are unchanged.',
}


class FreeFeedError(Exception):
    def __init__(self, code='invalid'):
        self.code = code if code in MESSAGES else 'invalid'
        super().__init__(MESSAGES[self.code])


def booking_url(hub, day):
    return 'https://www.ryanair.com/gb/en/trip/flights/select?' + urlencode({
        'adults':1, 'teens':0, 'children':0, 'infants':0, 'dateOut':day,
        'isConnectedFlight':'false', 'isReturn':'false', 'originIata':'MAN',
        'destinationIata':hub, 'discount':0, 'promoCode':'', 'tpAdults':1,
    })


def _observation(headers, now):
    # Keep HTTP cache age; a cached response must not acquire a new timestamp.
    ages = [0.0]
    try:
        age = float(headers.get('Age', 0))
        if not 0 <= age <= 31 * 86400:
            raise ValueError
        ages.append(age)
        if headers.get('Date'):
            stamp = parsedate_to_datetime(headers['Date'])
            if stamp.tzinfo is None:
                raise ValueError
            ages.append(max(0, (now - stamp).total_seconds()))
        return (now - timedelta(seconds=max(ages))).isoformat()
    except (ValueError, TypeError, OverflowError):
        raise FreeFeedError() from None


def fetch_ryanair_day(travel_date, *, session=None, now=None):
    try:
        if date.fromisoformat(travel_date).isoformat() != travel_date:
            raise ValueError
    except (ValueError, TypeError):
        raise FreeFeedError() from None
    now = now or datetime.now(UTC)
    params = {'departureAirportIataCode':'MAN', 'outboundDepartureDateFrom':travel_date,
              'outboundDepartureDateTo':travel_date, 'outboundDepartureTimeFrom':'00:00',
              'outboundDepartureTimeTo':'23:59', 'currency':'GBP', 'limit':100}
    try:
        response = (session or requests).get(ENDPOINT, params=params, timeout=(5, 12),
            headers={'Accept':'application/json', 'User-Agent':'AYCF-Personal-Planner/1.0'}, allow_redirects=False)
        if response.status_code in (403, 429):
            raise FreeFeedError('blocked')
        if response.status_code != 200:
            raise FreeFeedError('network')
        if len(response.content) > 2_000_000:
            raise FreeFeedError()
        payload = response.json()
    except requests.RequestException:
        raise FreeFeedError('network') from None
    except (ValueError, TypeError):
        raise FreeFeedError() from None
    if not isinstance(payload, dict) or not isinstance(payload.get('fares'), list) or len(payload['fares']) > 500:
        raise FreeFeedError()
    observed = _observation(response.headers, now)
    offers, over_budget, invalid = [], [], 0
    for row in payload['fares']:
        try:
            flight = row['outbound']
            origin, hub = flight['departureAirport']['iataCode'], flight['arrivalAirport']['iataCode']
            number = str(flight['flightNumber']).replace(' ', '')
            price = flight['price']
            if origin != 'MAN' or not re.fullmatch(r'[A-Z]{3}', hub) or not re.fullmatch(r'(FR|RK|RR|AL|OE)\d{1,4}', number):
                raise ValueError
            amount = Decimal(str(price['value']))
            if price['currencyCode'] != 'GBP' or not amount.is_finite():
                raise ValueError
            if amount <= 0:
                raise ValueError
            dep = _local_clock(flight['departureDate'], UK_ZONE)
            zone = fare_zone(hub)
            if zone is None:
                continue
            arr = _local_clock(flight['arrivalDate'], zone)
            if dep.date().isoformat() != travel_date:
                raise ValueError
            if dep <= now:
                continue
            quote_time = observed
            # The response can be fresh while a specific fare is hours old.
            updated = flight.get('priceUpdated')
            if updated is not None:
                if type(updated) is not int or updated < 1_000_000_000_000:
                    raise ValueError
                price_time = datetime.fromtimestamp(updated / 1000, UTC)
                if price_time > now + timedelta(minutes=5):
                    raise ValueError
                quote_time = min(price_time, datetime.fromisoformat(observed)).isoformat()
            bucket = offers if amount < 40 else over_budget
            bucket.append(normalize_offer({'origin':'MAN', 'destination':hub, 'airline':'Ryanair',
                'flight_number':number, 'departure':dep.isoformat(), 'arrival':arr.isoformat(),
                'price_gbp':str(amount), 'currency':'GBP', 'observed_at':quote_time, 'source':SOURCE,
                'booking_url':booking_url(hub, travel_date)}, now=now))
        except (ValueError, TypeError, KeyError, InvalidOperation, OverflowError, OSError):
            invalid += 1
    # Preserve old observations if the response cannot be interpreted reliably.
    if invalid and not (offers or over_budget):
        raise FreeFeedError()
    return {'offers':offers, 'over_budget':over_budget, 'partial':bool(invalid or payload.get('nextPage')),
            'message':'Only selected fares are returned. Other flight times may be missing.'}
