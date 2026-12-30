"""Present current onward options and matched Manchester journeys for the planner."""
from bisect import bisect_left
from collections import defaultdict
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from math import ceil

from feeder_catalog import fare_airports, fare_zone
from feeder_google import search_url, skyscanner_url
from feeder_ranking import rank_feeder_targets, _eligible_dates
from feeder_trips import current_fares
from manchester_preview import flight_id
from short_trips import airport_zone, UK_ZONE, leg_evidence


def _onward_clocks(report):
    """Keep one entry per exact first leg, even if it feeds several journeys."""
    departures = defaultdict(set)
    for option in report.get('opportunities', ()):
        legs = option.get('legs') or [option]
        hub = option['hub']
        if legs[0].get('origin', hub) != hub or any(
                'MAN' in (leg.get('origin'), leg.get('destination')) for leg in legs):
            continue
        departure = datetime.fromisoformat(option['first_departure']).astimezone(timezone.utc)
        departures[hub].add((departure, legs[0]['destination']))
    return {hub: sorted(clocks) for hub, clocks in departures.items()}


def _miss_reason(hub, arrival, clocks, minimum, maximum):
    """Find the nearest missed window in UTC and give the traveller local times."""
    if not clocks:
        return 'No onward match', ''
    start = arrival + minimum
    end = arrival + maximum
    index = bisect_left(clocks, (start,))
    if index < len(clocks) and clocks[index][0] <= end:
        # Another rule prevented this match. Do not mislabel it as a timing issue.
        return 'No onward match', ''
    # The only candidates are the departures on either side of the window.
    too_soon = index > 0 and (index == len(clocks) or
                              start - clocks[index - 1][0] <= clocks[index][0] - end)
    departure, destination = clocks[index - 1 if too_soon else index]
    cutoff = departure - (minimum if too_soon else maximum)
    delta = abs(arrival - cutoff)
    hours, mins = divmod(ceil(delta.total_seconds() / 60), 60)
    gap = f'{hours}h {mins}m' if hours and mins else f'{hours}h' if hours else f'{mins}m'
    reason = ('Wizz leaves first' if departure < arrival else
              f'{gap} short' if too_soon else f'{gap} over limit')
    zone = fare_zone(hub)
    onward = departure.astimezone(zone)
    limit = cutoff.astimezone(zone)
    deadline = limit.strftime('%H:%M' if limit.date() == onward.date() else '%d %b %H:%M')
    detail = (f'{hub} → {destination} departs {onward:%d %b %H:%M}. '
              f'Arrive {"by" if too_soon else "no earlier than"} {deadline}.')
    return reason, detail


def fare_board(days, targets, offers, matches, plan, now=None, *, all_prices=False, higher=(), report=None):
    """Keep every distinct departure, with a connecting flight first at each hub."""
    return current_fare_board(days, targets, current_fares(offers, now=now), matches, plan,
                              all_prices=all_prices, higher=higher, report=report)


def current_fare_board(days, targets, fares, matches, plan, *, all_prices=False, higher=(), report=None):
    """Build the board from the same validated fares as the priced connections."""
    labels = fare_airports()
    def flight(item):
        return (item['destination'], item['airline'], ''.join(item['flight_number'].split()),
                datetime.fromisoformat(item['departure']), datetime.fromisoformat(item['arrival']))

    fits = {flight(row['feeder']) for row in matches}
    over = {flight(row['feeder']) for row in higher}
    clocks = None
    departures = defaultdict(int)
    for row in matches:
        departures[row['feeder']['departure_local'][:10]] += 1
    by_day = defaultdict(list)
    for item in fares:
        key = flight(item)
        local = key[3].astimezone(UK_ZONE)
        day, hub = local.date().isoformat(), item['destination']
        if day not in days:
            continue
        connects = key in fits
        amount = Decimal(item['price_gbp'])
        arrival = key[4].astimezone(fare_zone(hub))
        detail = ''
        if connects:
            reason = 'Fits AYCF'
        elif key in over:
            reason = 'Over budget · fits AYCF'
        elif report is not None:
            if clocks is None:
                clocks = _onward_clocks(report)
                minimum = timedelta(minutes=max(120, int(report.get('min_transfer_minutes', 180))))
                maximum = timedelta(minutes=max(0, int(report.get('max_layover_minutes', 1440))))
            reason, detail = _miss_reason(hub, key[4].astimezone(timezone.utc),
                                          clocks.get(hub), minimum, maximum)
            if amount >= 40 and not all_prices:
                reason = 'Over budget · ' + reason
        else:
            reason = ('No onward match' if (hub, day) not in targets else
                      'Over budget' if amount >= 40 and not all_prices else 'Transfer outside limits')
        by_day[day].append(dict(flight=flight_id(item), over=key in over and not connects, hub=hub, name=labels.get(hub, ''), price=item['price_gbp'],
                                dep=local.strftime('%H:%M'), arr=arrival.strftime('%H:%M'),
                                next_day=arrival.date() > local.date(), fits=connects, reason=reason, detail=detail,
                                airline=item['airline'], source=item['source'], seen=item['observed_at'],
                                baggage=item.get('baggage'), alternative=item.get('alternative'),
                                number=item['flight_number'], link=item['booking_url'] or search_url(hub, day)))
    board = []
    for day in days:
        wanted = {hub for hub, target_day in targets if target_day == day}
        rows = sorted(by_day[day], key=lambda row: (
            not row['fits'], row['hub'] not in wanted, Decimal(row['price']), row['dep'], row['hub']))
        featured = rows[0] if rows else None
        # Airport cards use the best connecting fare even when an earlier,
        # cheaper flight would miss the onward departure.
        priced = set()
        for row in rows:
            hub = row['hub']
            if hub in wanted and hub not in priced:
                targets[(hub, day)]['quote'] = row
                priced.add(hub)
        if day in plan['partial_dates']:
            state = 'Partial'
        elif day in plan['fresh_dates']:
            state = 'Checked'
        elif not plan['enabled']:
            state = 'Paused'
        elif day in plan['running']:
            state = 'Checking'
        elif day in plan['due_dates']:
            state = 'Due'
        else:
            state = 'Waiting'
        board.append(dict(date=day, label=date.fromisoformat(day).strftime('%a %d'), state=state,
                          rows=rows, featured=featured,
                          trips=departures[day], wanted=len(wanted),
                          priced=len(priced)))
    return board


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


def ordered_matches(matches, sort='price', leave_on=''):
    """Prefer a recent quote per identical flight path, regardless of provider."""
    unique = {}
    for trip in matches:
        offer = trip['feeder']
        if leave_on and offer['departure_local'][:10] != leave_on:
            continue
        key = (offer['destination'], offer['airline'], ''.join(offer['flight_number'].split()),offer['departure'],offer['arrival'],
               tuple((leg['origin'],leg['destination'],leg['flight_number'],leg['departure']) for leg in trip['legs']))
        previous = unique.get(key)
        # A newer price supersedes an older cheap quote for the same flights.
        if previous is None or offer['observed_at'] > previous['feeder']['observed_at']:
            unique[key] = trip
    rows = list(unique.values())
    fields = {'price':lambda row:(Decimal(row['feeder_price_gbp']),row['total_minutes']),
              'duration':lambda row:(row['total_minutes'],Decimal(row['feeder_price_gbp'])),
              'departure':lambda row:(row['feeder']['departure'],Decimal(row['feeder_price_gbp']))}
    rows.sort(key=fields.get(sort, fields['price']))
    return rows


def present_matches(matches, sort='price', leave_on='', now=None):
    return describe_matches(ordered_matches(matches, sort, leave_on), now=now)


def describe_matches(rows, *, now=None):
    """Build display labels and booking links only for the visible page."""
    now = now or datetime.now(timezone.utc)
    for trip in rows:
        arrival = datetime.fromisoformat(trip['feeder']['arrival']).astimezone(airport_zone(trip['hub']))
        onward = datetime.fromisoformat(trip['first_departure']).astimezone(airport_zone(trip['hub']))
        trip['fare_url'] = trip['feeder'].get('booking_url') or search_url(
            trip['hub'], trip['feeder']['departure_local'][:10])
        trip['overnight'] = arrival.date() != onward.date()
        trip['skyscanner_url'] = skyscanner_url(trip['hub'], trip['feeder']['departure_local'][:10])
        trip['route'] = ['MAN', trip['hub']] + [leg['destination'] for leg in trip['legs']]
        trip['legs'] = [dict(leg, **leg_evidence(datetime.fromisoformat(leg['departure']),
                          leg.get('fetched_at'), now)) for leg in trip['legs']]
        for previous, following in zip(trip['legs'], trip['legs'][1:]):
            wait = datetime.fromisoformat(following['departure']) - datetime.fromisoformat(previous['arrival'])
            minutes = int(wait.total_seconds() // 60)
            previous['next_wait'] = f'{minutes // 60}h {minutes % 60:02d}m'
            previous['overnight'] = previous['arrival_local'][:10] != following['departure_local'][:10]
        trip['opens_later'] = any(leg['window'] == 'later' for leg in trip['legs'])
        trip['aycf_total_eur'] = format(Decimal(trip['aycf_fee_eur']) * trip['aycf_fee_count'], '.2f')
        trip['transfer_label'] = f"{trip['transfer_minutes']//60}h {trip['transfer_minutes']%60:02d}m"
        trip['duration_label'] = f"{trip['total_minutes']//60}h {trip['total_minutes']%60:02d}m"
    return rows


def outbound_snapshot(trip):
    """Freeze the prices and local instants that were displayed on this card."""
    feeder = trip['feeder']
    legs = []
    for item in (feeder, *trip['legs']):
        legs.append(dict(origin=item['origin'], destination=item['destination'],
                         flight_code=item['flight_number'],
                         departure=item['departure_local'], departure_iso=item['departure_local'],
                         arrival=item['arrival_local'], arrival_iso=item['arrival_local'],
                         checked_utc=item.get('observed_at') or item.get('checked_utc'),
                         check_complete=item.get('check_complete', True)))
    return dict(kind='manchester', legs=legs, outbound_count=len(legs), airline=feeder['airline'],
                travel_hours=trip['total_minutes'] / 60, price_gbp=trip['feeder_price_gbp'],
                aycf_total_eur=trip['aycf_total_eur'])


def comparisons(matches, cards):
    """Give one side-by-side comparison per destination/day on this page without re-sorting."""
    groups = defaultdict(list)
    for trip in matches:
        groups[trip['destination'], trip['feeder']['departure_local'][:10]].append(trip)
    for card in cards:
        group = groups.pop((card['destination'], card['feeder']['departure_local'][:10]), None)
        if not group or len(group) < 2:
            continue
        low = min(group, key=lambda t: (Decimal(t['feeder_price_gbp']), t['total_minutes']))
        quick = min(group, key=lambda t: (t['total_minutes'], Decimal(t['feeder_price_gbp'])))
        if quick is low:
            continue
        extra = Decimal(quick['feeder_price_gbp']) - Decimal(low['feeder_price_gbp'])
        delta = quick['aycf_fee_count'] - low['aycf_fee_count']
        hours, minutes = divmod(low['total_minutes'] - quick['total_minutes'], 60)
        saved = (f'{hours}h ' if hours else '') + (f'{minutes}m' if minutes else '')
        amount = f'{extra:.2f}'.removesuffix('.00')
        card['comparison'] = dict(difference=f'£{amount} more saves {saved.strip()}',
                                  fee_changed=bool(delta), alternatives=[])
        for label, trip in [('Lowest fare', low), ('Quickest', quick)]:
            fare = trip['feeder']
            h, m = divmod(trip['total_minutes'], 60)
            card['comparison']['alternatives'].append(dict(
                label=label, hub=trip['hub'], date=fare['departure_local'][:10],
                flight=flight_id(fare), journey=trip['id'], number=fare['flight_number'], time=fare['departure_local'][11:16],
                duration=f'{h}h' + (f' {m}m' if m else ''), price=trip['feeder_price_gbp'],
                legs=trip['aycf_fee_count'], euros=format(Decimal(trip['aycf_fee_eur']) * trip['aycf_fee_count'], '.2f')))
