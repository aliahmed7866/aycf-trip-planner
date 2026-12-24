"""Present current onward options and matched Manchester journeys for the planner."""
from collections import defaultdict
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal

from feeder_google import search_url, skyscanner_url
from feeder_ranking import rank_feeder_targets, _eligible_dates
from short_trips import airport_zone, UK_ZONE, leg_evidence


def build_targets(report, *, now=None):
    """Keep exact hubs, prune impossible dates, and show the actual arrival window."""
    now = now or datetime.now(timezone.utc)
    ranked = rank_feeder_targets(report, now=now)
    grouped = defaultdict(list)
    for option in report['opportunities']:
        for day in _eligible_dates(option, report, now):
            grouped[(option['hub'], day)].append(option)
    minimum = report.get('min_transfer_minutes', 180)
    maximum = report.get('max_layover_minutes', 1440)
    targets = []
    for item in ranked:
        item = dict(item)
        options = grouped.get((item['hub'], item['date']), [])
        zone = airport_zone(item['hub'])
        windows = []
        # Prioritise dates admitting a daytime departure over technically
        # possible pairs requiring a departure in the middle of the night.
        day = date.fromisoformat(item['date'])
        # Intersect the transfer limits with the same one-to-eight-hour
        # feeder estimate used by ranking. Use local midnights on clock changes.
        first = max(now, datetime.combine(day, time.min, UK_ZONE).astimezone(timezone.utc))
        last = datetime.combine(day + timedelta(days=1), time.min, UK_ZONE).astimezone(timezone.utc)
        morning = max(first, datetime.combine(day, time(5), UK_ZONE).astimezone(timezone.utc))
        evening = datetime.combine(day, time(22, 30), UK_ZONE).astimezone(timezone.utc)
        item['daytime'] = False
        for option in options:
            departure = datetime.fromisoformat(option['first_departure']).astimezone(timezone.utc)
            earliest = max(first + timedelta(hours=1), departure - timedelta(minutes=maximum))
            latest = min(last + timedelta(hours=8) - timedelta(minutes=1), departure - timedelta(minutes=minimum))
            if earliest > latest:
                continue
            if max(morning, departure - timedelta(minutes=maximum, hours=8)) <= min(
                    evening, departure - timedelta(minutes=minimum, hours=1)):
                item['daytime'] = True
            windows.append({'destination':option['destination_name'],
                            'earliest':earliest.astimezone(zone).isoformat(),
                            'latest':latest.astimezone(zone).isoformat(),
                            'wizz_departure':departure.astimezone(zone).isoformat(),
                            'flights':option['wizz_legs']})
        if not windows:
            continue
        item['windows'] = sorted(windows, key=lambda x: (
            datetime.fromisoformat(x['latest']), x['destination']))[:8]
        item['search_url'] = search_url(item['hub'], item['date'])
        item['skyscanner_url'] = skyscanner_url(item['hub'], item['date'])
        targets.append(item)
    targets.sort(key=lambda row: not row['daytime'])
    return targets


def present_matches(matches, sort='price', leave_on='', now=None):
    """Prefer a recent quote per identical flight path, regardless of provider."""
    now = now or datetime.now(timezone.utc)
    unique = {}
    for trip in matches:
        offer = trip['feeder']
        if leave_on and offer['departure_local'][:10] != leave_on:
            continue
        key = (offer['destination'],''.join(offer['flight_number'].split()),offer['departure'],offer['arrival'],
               tuple((leg['origin'],leg['destination'],leg['flight_number'],leg['departure']) for leg in trip['legs']))
        previous = unique.get(key)
        # A newer price supersedes an older cheap quote for the same flights.
        if previous is None or offer['observed_at'] > previous['feeder']['observed_at']:
            unique[key] = trip
    rows = list(unique.values())
    for trip in rows:
        arrival = datetime.fromisoformat(trip['feeder']['arrival']).astimezone(airport_zone(trip['hub']))
        onward = datetime.fromisoformat(trip['first_departure']).astimezone(airport_zone(trip['hub']))
        trip['overnight'] = arrival.date() != onward.date()
        trip['skyscanner_url'] = skyscanner_url(trip['hub'], trip['feeder']['departure_local'][:10])
        trip['route'] = ['MAN', trip['hub']] + [leg['destination'] for leg in trip['legs']]
        trip['legs'] = [dict(leg, **leg_evidence(datetime.fromisoformat(leg['departure']),
                          leg.get('fetched_at'), now)) for leg in trip['legs']]
        trip['opens_later'] = any(leg['window'] == 'later' for leg in trip['legs'])
        trip['aycf_total_eur'] = format(Decimal(trip['aycf_fee_eur']) * trip['aycf_fee_count'], '.2f')
        trip['transfer_label'] = f"{trip['transfer_minutes']//60}h {trip['transfer_minutes']%60:02d}m"
        trip['duration_label'] = f"{trip['total_minutes']//60}h {trip['total_minutes']%60:02d}m"
    fields = {'price':lambda row:(Decimal(row['feeder_price_gbp']),row['total_minutes']),
              'duration':lambda row:(row['total_minutes'],Decimal(row['feeder_price_gbp'])),
              'departure':lambda row:(row['feeder']['departure'],Decimal(row['feeder_price_gbp']))}
    rows.sort(key=fields.get(sort, fields['price']))
    return rows
