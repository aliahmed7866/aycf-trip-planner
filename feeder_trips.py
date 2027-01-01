"""Join Manchester cash fares to observed AYCF flights without live requests.

Cash observations never enter the Wizz scan cache. All connection arithmetic
uses UTC, and a city-wide airport label cannot establish a self-transfer.
"""
from bisect import bisect_left, bisect_right
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from functools import lru_cache
import hashlib
import os
import re
from urllib.parse import urlsplit

from airport_catalog import COUNTRY_CODES, airport_code, airport_labels, country_for
from scan_scope import (AIRPORT_GROUPS, concrete_route_allowed, endpoint_excluded,
                        endpoint_matches, journey_hubs, normalize_name, transit_scope)
from feeder_catalog import BOARD_CODES, PROVIDER_NAMES, fare_zone
from short_trips import AYCF_FEE_EUR, UK_ZONE, flight_local_times, local_datetime

UTC = timezone.utc
DEFAULT_COUNTRIES = ('Egypt', 'Saudi Arabia', 'Georgia', 'Armenia')
ONWARD_COUNTRIES = frozenset(COUNTRY_CODES) - {'United Kingdom'}
MANCHESTER_DAYS = 4
KIWI_SOURCE = 'Kiwi.com'
KIWI_TTL = timedelta(minutes=15)


def _now(value=None):
    value = value or datetime.now(UTC)
    if value.tzinfo is None:
        raise ValueError('Current time must include a timezone.')
    return value.astimezone(UTC)


def manchester_days(report, targets=(), now=None):
    """Cover today and the next three UK dates even on an empty/partial scan."""
    today = _now(now).astimezone(UK_ZONE).date()
    start, end = report.get('window_start'), report.get('window_end')
    if not start and not end:
        # An older report may only supply individually verified target dates.
        return sorted({item['date'] for item in targets})
    try:
        if not date.fromisoformat(start) <= today <= date.fromisoformat(end):
            return []
    except (TypeError, ValueError):
        return []
    return [(today + timedelta(days=offset)).isoformat() for offset in range(MANCHESTER_DAYS)]


def _hours_setting(name, default):
    try:
        value = float(os.environ.get(name, default))
        return value if 0 < value <= 168 else default
    except (ValueError, TypeError):
        return default


def _timestamp(value, *, zone=UTC):
    if isinstance(value, datetime):
        parsed = value
    else:
        parsed = datetime.fromisoformat(str(value).strip().replace('Z', '+00:00'))
    if parsed.tzinfo is None:
        parsed = local_datetime(parsed.isoformat(), zone)
    return parsed.astimezone(UTC)


def _physical_code(value):
    name = str(value or '').strip()
    if normalize_name(name) in AIRPORT_GROUPS:
        return ''
    return airport_code(name)


def _offer_airport(value):
    code = str(value or '').strip().upper()
    if not re.fullmatch(r'[A-Z]{3}', code):
        raise ValueError('Use exact three-letter airport codes, such as MAN or WAW.')
    zone = UK_ZONE if code == 'MAN' else fare_zone(code)
    if zone is None:
        raise ValueError('The airport timezone is not available.')
    return code, zone


def normalize_offer(offer, now=None, *, inbound=False):
    """Validate a cash observation; prices remain decimal strings in GBP.

    Offset-free timestamps are interpreted in the named airport's timezone.
    Ambiguous/nonexistent local clocks are rejected. Freshness is checked when
    matching, so expired saved observations can still be displayed separately.
    """
    if not isinstance(offer, dict):
        raise ValueError('A fare must be an object.')
    current = _now(now)
    origin, origin_zone = _offer_airport(offer.get('origin'))
    destination, destination_zone = _offer_airport(offer.get('destination'))
    if inbound:
        if destination != 'MAN' or origin == destination:
            raise ValueError('Paid returns must fly to Manchester from another airport.')
    elif origin != 'MAN' or destination == origin:
        raise ValueError('Feeder flights must depart Manchester (MAN) for another airport.')
    try:
        departure = _timestamp(offer.get('departure'), zone=origin_zone)
        arrival = _timestamp(offer.get('arrival'), zone=destination_zone)
        observed = _timestamp(offer.get('observed_at'))
        price = Decimal(str(offer.get('price_gbp', '')))
    except (ValueError, TypeError, InvalidOperation, OverflowError) as exc:
        raise ValueError('Enter valid flight times, observation time and a GBP fare.') from exc
    if arrival <= departure or arrival - departure > timedelta(hours=18):
        raise ValueError('Arrival must follow departure with a realistic flight duration.')
    if observed > current + timedelta(minutes=5):
        raise ValueError('The observation time cannot be in the future.')
    try:
        valid_price = price.is_finite() and 0 < price <= 10000 and price == price.quantize(Decimal('.01'))
    except InvalidOperation:
        valid_price = False
    if not valid_price:
        raise ValueError('Enter a positive GBP fare with at most two decimal places.')
    if str(offer.get('currency') or 'GBP').upper() != 'GBP':
        raise ValueError('Only fares quoted in GBP can be matched to the pound budget.')
    carrier = PROVIDER_NAMES.get(str(offer.get('airline') or '').strip().casefold())
    number = ''.join(str(offer.get('flight_number') or '').upper().split())
    if number[:3] in BOARD_CODES:
        number = BOARD_CODES[number[:3]] + number[3:]
    if not carrier or number[:2] not in carrier[1] or not re.fullmatch(r'[A-Z0-9]{2}[0-9]{1,4}', number):
        raise ValueError('Choose the airline and enter its matching flight number, such as VY7755.')
    airline = carrier[0]
    link = str(offer.get('booking_url') or '').strip()
    if link:
        parsed = urlsplit(link)
        if parsed.scheme not in {'http', 'https'} or not parsed.hostname or parsed.username or parsed.password:
            raise ValueError('The booking link must be an ordinary http or https URL.')
    result = {'origin': origin, 'destination': destination, 'airline': airline,
            'flight_number': number, 'departure': departure.isoformat(),
            'arrival': arrival.isoformat(), 'price_gbp': format(price, '.2f'),
            'currency': 'GBP', 'observed_at': observed.isoformat(),
            'source': str(offer.get('source') or 'manual')[:120], 'booking_url': link}
    bags = offer.get('baggage')
    fields = ('personalItem', 'cabinBag', 'checkedBag')
    if (result['source'] == KIWI_SOURCE and isinstance(bags, dict)
            and all(type(bags.get(k)) is int and 0 <= bags[k] <= 5 for k in fields)):
        result['baggage'] = {key: bags[key] for key in fields}
    return result


def feeder_opportunities(db, run_id, scope, countries=DEFAULT_COUNTRIES, now=None,
                         min_transfer_minutes=180, max_layover_minutes=1440,
                         max_wizz_legs=2, limit=80, work_limit=50000):
    """Discover cached Wizz paths. None selects every known non-UK destination."""
    current = _now(now)
    min_transfer_minutes = max(120, int(min_transfer_minutes))
    max_layover_minutes = max(0, int(max_layover_minutes))
    max_wizz_legs = max(1, min(2, int(max_wizz_legs)))
    limit = None if limit is None else max(1, min(500, int(limit)))
    work_limit = max(1, int(work_limit))
    allowed_countries = ONWARD_COUNTRIES if countries is None else ONWARD_COUNTRIES.intersection(countries)
    broad = not allowed_countries.issubset(DEFAULT_COUNTRIES)
    report = {'opportunities': [], 'incomplete': False, 'limited': False,
              'all_destinations': broad,
              'scan_partial': False, 'omitted_times': 0, 'stale_flights': 0,
              'flight_count': 0, 'window_start': None, 'window_end': None,
              'scope_unknown': scope is None, 'total': 0}
    run = db.get_pdf_run(run_id) if run_id else None
    if not run:
        report['incomplete'] = True
        return report
    report['scan_partial'] = not bool(run.get('scanned_at'))
    scope = scope or {}
    transit = transit_scope(scope)
    approved = journey_hubs(scope)
    minimum = timedelta(minutes=min_transfer_minutes)
    maximum = timedelta(minutes=max_layover_minutes)
    report['window_start'] = str(run.get('departure_start') or '')[:10] or None
    report['window_end'] = str(run.get('departure_end') or '')[:10] or None
    if not report['window_start'] or not report['window_end']:
        report['incomplete'] = True
        return report
    with db.connect() as conn:
        rows = [dict(row) for row in conn.execute('''
            SELECT f.*, c.complete AS check_complete FROM route_flights f JOIN route_checks c
              ON f.pdf_run_id=c.pdf_run_id AND f.origin=c.origin
             AND f.destination=c.destination AND f.travel_date=c.travel_date
            WHERE f.pdf_run_id=? ORDER BY f.departure, f.flight_code
        ''', (run_id,))]
    incoming, finals, seen = defaultdict(list), [], set()
    approved_codes = {}
    max_age = timedelta(hours=_hours_setting('AYCF_FEEDER_WIZZ_MAX_AGE_HOURS', 24))
    labels = airport_labels()
    for row in rows:
        origin_name = row.get('physical_origin') or row['origin']
        destination_name = row.get('physical_destination') or row['destination']
        origin, destination = _physical_code(origin_name), _physical_code(destination_name)
        if not origin or not destination or origin == destination or 'MAN' in (origin, destination):
            report['omitted_times'] += 1
            continue
        if not concrete_route_allowed(origin_name, destination_name, transit):
            continue
        if not report['window_start'] <= row['travel_date'] <= report['window_end']:
            continue
        try:
            fetched = _timestamp(row['fetched_at'])
            if fetched > current + timedelta(minutes=5) or current - fetched > max_age:
                report['stale_flights'] += 1
                continue
            dep_local, arr_local = flight_local_times(row, origin_name, destination_name)
            dep, arr = dep_local.astimezone(UTC), arr_local.astimezone(UTC)
        except (ValueError, TypeError, OverflowError):
            report['omitted_times'] += 1
            continue
        if dep <= current + minimum:
            continue
        signature = (origin, destination, row['flight_code'], dep, arr)
        if signature in seen:
            continue
        seen.add(signature)
        leg = {'origin': origin, 'destination': destination, 'check_complete': bool(row['check_complete']),
               'origin_name': labels.get(origin, origin_name),
               'destination_name': labels.get(destination, destination_name),
               'flight_number': row['flight_code'], 'departure': dep.isoformat(),
               'arrival': arr.isoformat(), 'departure_local': dep_local.isoformat(),
               'arrival_local': arr_local.isoformat(), 'fetched_at': fetched.isoformat()}
        if country_for(destination) in allowed_countries:
            finals.append((dep, leg))
        if max_wizz_legs == 2 and country_for(destination) in ONWARD_COUNTRIES:
            if destination not in approved_codes:
                approved_codes[destination] = any(endpoint_matches(destination, hub) for hub in approved)
            if approved_codes[destination]:
                incoming[destination].append((arr, leg))
    report['flight_count'] = len(seen)
    candidates, signatures, work = [], set(), 0

    @lru_cache(maxsize=None)
    def candidate_days(first_departure):
        # A single first flight may lead to many different final destinations.
        departure = _timestamp(first_departure)
        latest = departure - minimum
        earliest = max(current, departure - maximum - timedelta(hours=18))
        first_day, last_day = earliest.astimezone(UK_ZONE).date(), latest.astimezone(UK_ZONE).date()
        return [(first_day + timedelta(days=offset)).isoformat()
                for offset in range((last_day - first_day).days + 1)]

    @lru_cache(maxsize=None)
    def allowed_hub(code):
        return concrete_route_allowed('MAN', code, transit)

    def add_path(legs):
        first, last = legs[0], legs[-1]
        if endpoint_excluded(last['destination'], scope):
            return
        if not allowed_hub(first['origin']):
            return
        signature = tuple((f['origin'], f['destination'], f['flight_number'], f['departure']) for f in legs)
        if signature in signatures:
            return
        signatures.add(signature)
        dates = candidate_days(first['departure'])
        if not dates:
            return
        candidates.append({'id': hashlib.sha256(repr(signature).encode()).hexdigest()[:16],
                           'hub': first['origin'], 'hub_name': first['origin_name'],
                           'feeder_dates': dates.copy(), 'destination': last['destination'],
                           'destination_name': last['destination_name'],
                           'country': country_for(last['destination']), 'legs': legs,
                           'first_departure': first['departure'], 'final_arrival': last['arrival'],
                           'wizz_legs': len(legs),
                           'oldest_checked': min(f['fetched_at'] for f in legs)})

    # Preserve direct flights across all dates before spending the work budget
    # on combinations. Only inspect arrivals inside the exact transfer window.
    for _, final in finals:
        work += 1
        if work > work_limit:
            report['incomplete'] = True
            break
        add_path([final])
    for arrivals in incoming.values():
        arrivals.sort(key=lambda item: item[0])
    if broad:
        finals.sort(key=lambda item: country_for(item[1]['destination']) not in DEFAULT_COUNTRIES)
    for departure, final in finals:
        if report['incomplete']:
            break
        arrivals = incoming.get(final['origin'])
        if not arrivals:
            continue
        start = bisect_left(arrivals, departure - maximum, key=lambda item: item[0])
        stop = bisect_right(arrivals, departure - minimum, key=lambda item: item[0])
        for _, previous in arrivals[start:stop]:
            work += 1
            if work > work_limit:
                report['incomplete'] = True
                break
            if previous['origin'] == final['destination']:
                continue
            add_path([previous, final])
    candidates.sort(key=lambda item: (item['wizz_legs'], item['first_departure'], item['hub'], item['destination']))
    report['total'] = len(candidates)
    report['limited'] = limit is not None and len(candidates) > limit
    report['opportunities'] = candidates if limit is None else candidates[:limit]
    return report


def current_fares(offers, now=None):
    """Compare the current agency quote with the latest existing fare per flight."""
    current = _now(now)
    age_limit = timedelta(hours=_hours_setting('AYCF_FEEDER_FARE_MAX_AGE_HOURS', 6))
    latest, agency = {}, {}
    for raw in offers:
        if not isinstance(raw, dict):
            continue
        try:
            # The review list also contains older manual observations. Skip
            # expired quotes before parsing clocks, prices and booking links.
            age = current - _timestamp(raw.get('observed_at'))
            if age > age_limit:
                continue
            offer = normalize_offer(raw, now=current)
        except (ValueError, TypeError, OverflowError):
            continue
        is_agency = offer['source'] == KIWI_SOURCE
        if _timestamp(offer['departure']) <= current or (is_agency and age >= KIWI_TTL):
            continue
        key = (offer['destination'], offer['airline'], ''.join(offer['flight_number'].split()),
               offer['departure'], offer['arrival'])
        quotes = agency if is_agency else latest
        if key not in quotes or offer['observed_at'] > quotes[key]['observed_at']:
            quotes[key] = offer
    # A retailer can quote a different amount for the same flight. Compare
    # only after superseded observations from each channel have been removed.
    for key, quote in agency.items():
        other = latest.get(key)
        if not other:
            latest[key] = quote
            continue
        primary, alternative = sorted((other, quote), key=lambda item: Decimal(item['price_gbp']))
        latest[key] = dict(primary, alternative=alternative)
    return list(latest.values())


def manchester_departures(offers, scope, now, *, budget='under40', via='', flight=''):
    """Only the paid first legs. The short-trip graph supplies every pass flight."""
    from manchester_preview import flight_id
    transit = transit_scope(scope)
    for fare in current_fares(offers, now=now):
        hub = fare['destination']
        if (country_for(hub) not in ONWARD_COUNTRIES or not concrete_route_allowed('MAN', hub, transit)
                or (budget != 'all' and Decimal(fare['price_gbp']) >= 40)
                or (via and hub != via) or (flight and flight_id(fare) != flight)):
            continue
        dep, arr = _timestamp(fare['departure']), _timestamp(fare['arrival'])
        yield dict(origin='MAN', destination=hub, flight_code=fare['flight_number'],
                   dep=dep, arr=arr, dep_local=dep.astimezone(UK_ZONE), arr_local=arr.astimezone(fare_zone(hub)),
                   checked_utc=fare['observed_at'], fetched_at=fare['observed_at'], check_complete=True,
                   window='paid', opens_at=None, freshness='recent', fare=fare)


def match_feeders(opportunities, offers, max_price_gbp=40, min_transfer_minutes=180,
                  max_layover_minutes=1440, now=None):
    """Return priced outbound journeys; fees in different currencies stay separate."""
    current = _now(now)
    return match_current_fares(opportunities, current_fares(offers, now=current), now=current,
                               max_price_gbp=max_price_gbp, min_transfer_minutes=min_transfer_minutes,
                               max_layover_minutes=max_layover_minutes)


def match_current_fares(opportunities, fares, *, now, max_price_gbp, min_transfer_minutes,
                        max_layover_minutes):
    """Match one validated current_fares snapshot, shared with the fare board."""
    current = _now(now)
    # An explicit unfiltered view may include higher prices for comparison.
    # Scheduled searches and the default view keep the strict £40 ceiling.
    ceiling = None if max_price_gbp is None else Decimal(str(max_price_gbp))
    if ceiling is not None and (not ceiling.is_finite() or ceiling <= 0):
        raise ValueError('The feeder budget must be a positive GBP amount.')
    opportunities = opportunities.get('opportunities', []) if isinstance(opportunities, dict) else opportunities
    min_transfer_minutes = max(120, int(min_transfer_minutes))
    max_layover_minutes = max(0, int(max_layover_minutes))
    wizz_age_limit = timedelta(hours=_hours_setting('AYCF_FEEDER_WIZZ_MAX_AGE_HOURS', 24))
    by_hub = defaultdict(list)
    for offer in fares:
        if ceiling is None or Decimal(offer['price_gbp']) < ceiling:
            by_hub[offer['destination']].append(offer)
    results, seen = [], set()
    for opportunity in opportunities:
        if any(leg.get('origin') == 'MAN' or leg.get('destination') == 'MAN'
               for leg in opportunity.get('legs', [])):
            continue
        try:
            first, last = _timestamp(opportunity['first_departure']), _timestamp(opportunity['final_arrival'])
            checked = _timestamp(opportunity['oldest_checked'])
        except (ValueError, KeyError, TypeError):
            continue
        if current - checked > wizz_age_limit or checked > current + timedelta(minutes=5):
            continue
        for offer in by_hub.get(opportunity['hub'], []):
            wait = (first - _timestamp(offer['arrival'])).total_seconds() / 60
            if not min_transfer_minutes <= wait <= max_layover_minutes:
                continue
            signature = (opportunity['id'], offer['airline'], offer['flight_number'], offer['departure'],
                         offer['arrival'], offer['price_gbp'])
            if signature in seen:
                continue
            seen.add(signature)
            duration = int((last - _timestamp(offer['departure'])).total_seconds() // 60)
            if duration <= 0:
                continue
            results.append(dict(opportunity, feeder=offer, feeder_price_gbp=offer['price_gbp'],
                                transfer_minutes=int(wait), total_minutes=duration,
                                aycf_fee_eur=AYCF_FEE_EUR, aycf_fee_count=opportunity['wizz_legs'],
                                outbound_only=True))
    results.sort(key=lambda item: (Decimal(item['feeder_price_gbp']), item['wizz_legs'],
                                   item['total_minutes'], item['feeder']['departure']))
    return results
