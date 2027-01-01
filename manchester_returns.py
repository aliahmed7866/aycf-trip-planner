"""Combine an outbound with direct UK returns, without scheduling fare calls."""
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import re

from flask import abort, make_response, render_template, request

from airport_catalog import airport_code, airport_labels, country_for
from feeder_catalog import AIRLINES, fare_zone
from feeder_trips import MANCHESTER_DAYS, _hours_setting, normalize_offer
from flight_eligibility import now_utc
from scan_scope import endpoint_excluded
from short_trips import UK_ZONE, _daytime_minutes, cached_legs, leg_evidence, local_datetime
from trip_notebook import normalize_snapshot

UTC = timezone.utc
AIRLINE_SITES = {
    'Ryanair': 'https://www.ryanair.com/', 'easyJet': 'https://www.easyjet.com/',
    'Vueling': 'https://www.vueling.com/', 'Jet2': 'https://www.jet2.com/',
    'Eurowings': 'https://www.eurowings.com/', 'Norwegian': 'https://www.norwegian.com/',
    'Transavia': 'https://www.transavia.com/', 'Aer Lingus': 'https://www.aerlingus.com/',
    'Pegasus': 'https://www.flypgs.com/',
}


def _home_leg(origin, dest, code, departure, arrival, checked, complete):
    return dict(origin=origin, destination=dest, flight_code=code,
                departure=departure.isoformat(), arrival=arrival.isoformat(),
                departure_iso=departure.isoformat(), arrival_iso=arrival.isoformat(),
                checked_utc=checked, check_complete=bool(complete))


def _pounds(text):
    if not re.fullmatch(r'[0-9]{1,5}(?:\.[0-9]{1,2})?', text or '0'):
        raise ValueError('Enter a GBP amount with up to two decimal places.')
    return Decimal(text or '0')


def home_options(outbound, db, ctx, offers, now, *, deadline=None, ground=0, extras='0',
                 minimum=3.5, cap=None, home_airport=''):
    start = outbound['legs'][-1]
    hub = airport_code(start['destination'])
    zone = fare_zone(hub)
    landed = datetime.fromisoformat(start['arrival_iso']).astimezone(UTC)
    run, scope = ctx.get('run'), ctx['scope']
    if not run and ctx.get('run_id'):
        run = db.get_pdf_run(ctx['run_id'])
    options = []

    def add(leg, status, offer=None):
        dep = datetime.fromisoformat(leg['departure_iso']).astimezone(UTC)
        arr = datetime.fromisoformat(leg['arrival_iso']).astimezone(UTC)
        home_at = arr + timedelta(minutes=ground)
        if (dep <= now or dep - landed < timedelta(hours=minimum)
                or (deadline and home_at > deadline)
                or (home_airport and airport_code(leg['destination']) != home_airport)):
            return
        data = dict(outbound, legs=outbound['legs'] + [leg], extras_gbp=extras,
                    daytime_hours=_daytime_minutes(landed.astimezone(zone), dep.astimezone(zone)) / 60,
                    travel_hours=((landed - datetime.fromisoformat(outbound['legs'][0]['departure_iso']))
                                  + (arr - dep)).total_seconds() / 3600)
        if offer:
            if cap is not None and Decimal(offer['price_gbp']) > cap:
                return
            data.update(return_airline=offer['airline'], return_gbp=offer['price_gbp'], return_source=offer['source'])
        snapshot = normalize_snapshot(data)
        oldest = min(item.get('checked_utc') or '' for item in snapshot['legs'])
        options.append(dict(snapshot=snapshot, status=status, offer=offer, oldest=oldest,
                            home_at=home_at.astimezone(UK_ZONE).strftime('%a %d %b %H:%M'),
                            arrival=arr))

    if run:
        for leg in cached_legs(db, run, scope, now):
            if (airport_code(leg['origin']) != hub or country_for(leg['destination']) != 'United Kingdom'
                    or endpoint_excluded(leg['destination'], scope) or endpoint_excluded(leg['origin'], scope)):
                continue
            status = ('Opens ' + leg['opens_at'] if leg['window'] == 'later' else
                      'Recheck needed' if not leg['check_complete'] or leg['freshness'] != 'recent'
                      or not leg['flight_code'] else 'Available when checked')
            add(_home_leg(hub, leg['destination'], leg['flight_code'], leg['dep_local'], leg['arr_local'],
                          leg['checked_utc'], leg['check_complete']), status)
    for offer in offers:
        if offer['origin'] != hub or offer['destination'] != 'MAN':
            continue
        add(_home_leg(hub, 'MAN', offer['flight_number'],
                      datetime.fromisoformat(offer['departure']).astimezone(zone),
                      datetime.fromisoformat(offer['arrival']).astimezone(UK_ZONE),
                      offer['observed_at'], True), offer['source'], offer)
    return sorted(options, key=lambda x: x['arrival'])


def register_home(bp, current_scope_run, db, csrf_ok, kiwi):
    @bp.app_context_processor
    def home_links():
        return {'manchester_returns': True}

    @bp.post('/feeder-trips/home')
    def home():
        if (request.content_length or 0) > 65536:
            abort(413)
        if not csrf_ok():
            abort(400, description='Reload your trip and try again.')
        now = now_utc()
        try:
            outbound = normalize_snapshot(json.loads(request.form.get('snapshot', '')))
            if outbound['kind'] != 'manchester' or outbound['has_return'] or len(outbound['legs']) > 3:
                raise ValueError
            hub = airport_code(outbound['legs'][-1]['destination'])
            zone = fare_zone(hub)
            if not zone or hub == 'MAN' or country_for(hub) == 'United Kingdom':
                raise ValueError
            arrival = datetime.fromisoformat(outbound['legs'][-1]['arrival_iso']).astimezone(zone)
        except (KeyError, ValueError, TypeError, OverflowError):
            abort(400, description='Choose a Manchester outbound with exact flights.')
        earliest = arrival + timedelta(minutes=210)
        today = now.astimezone(zone).date()
        days = [(today + timedelta(days=i)).isoformat() for i in range(MANCHESTER_DAYS)
                if today + timedelta(days=i) >= earliest.date()]
        default = (arrival.date() + timedelta(days=1)).isoformat()
        day = request.form.get('day', default if default in days else next(iter(days), ''))
        values = request.form
        action = values.get('action')
        home_airport = values.get('home_airport', '')
        allow_paid = home_airport in ('', 'MAN')
        error, note, options = '', '', []
        # Editing a deadline must not refresh the age of a manual observation.
        observed = now.isoformat() if action == 'manual' and allow_paid else values.get('manual_checked', '')
        if action == 'clear':
            observed = ''
        ctx = current_scope_run()
        uk_airports = sorted({airport_code(name) for name in ctx.get('origins', []) + ctx.get('destinations', [])
                              if country_for(name) == 'United Kingdom' and airport_code(name)
                              and not endpoint_excluded(name, ctx['scope'])})
        try:
            if datetime.fromisoformat(outbound['legs'][0]['departure_iso']) <= now or any(
                    leg_evidence(datetime.fromisoformat(leg['departure_iso']), leg['checked_utc'], now)['window'] == 'closed'
                    for leg in outbound['legs'][1:]):
                raise ValueError('This outbound has departed or booking has closed. Choose a new outbound.')
            ground = int(values.get('ground') or 0)
            minimum = values.get('minimum', '3.5')
            if not 0 <= ground <= 1440 or minimum not in ('3.5', '8', '12', '24', '36', '48'):
                raise ValueError('Check your stay and ground travel times.')
            extras = format(_pounds(values.get('extras')), '.2f')
            cap = _pounds(values['cap']) if allow_paid and values.get('cap') else None
            deadline = local_datetime(values['deadline'], UK_ZONE) if values.get('deadline') else None
            if deadline and deadline <= earliest:
                raise ValueError('Choose a later home-by time.')
            if home_airport and home_airport not in ['MAN', *uk_airports]:
                raise ValueError('Choose a listed UK airport.')
            if not allow_paid and action in ('kiwi', 'manual'):
                raise ValueError('Choose Manchester or Any UK airport to compare a paid return.')
            if action == 'kiwi':
                if day not in days:
                    raise ValueError('Choose a listed date for the fare check.')
                note = kiwi.check(hub, [day], inbound=True)
                now = now_utc()
            offers = kiwi.home_fares(hub, day, now=now) if allow_paid and day in days else []
            if allow_paid and observed:
                manual = normalize_offer(dict(origin=hub, destination='MAN', airline=values.get('airline'),
                    flight_number=values.get('number'), departure=values.get('dep'), arrival=values.get('arr'),
                    price_gbp=values.get('fare'), observed_at=observed), now=now, inbound=True)
                age = now - datetime.fromisoformat(manual['observed_at'])
                if age <= timedelta(hours=_hours_setting('AYCF_FEEDER_FARE_MAX_AGE_HOURS', 6)):
                    offers.insert(0, manual)
                else:
                    observed = ''
                    note += ' Your manual fare has expired. Recheck it before comparing.'
            options = home_options(outbound, db, ctx, offers, now, deadline=deadline, ground=ground, extras=extras,
                                   minimum=float(minimum), cap=cap, home_airport=home_airport)
        except (ValueError, OverflowError) as exc:
            error = str(exc) if isinstance(exc, ValueError) else 'Check your dates and times.'
        response = make_response(render_template('manchester_home.html', outbound=outbound, hub=hub, days=days,
            day=day, manual_checked=observed, airlines=AIRLINES, options=options, values=values, note=note, error=error,
            has_scan=bool(ctx.get('run_id')), allow_paid=allow_paid, labels=airport_labels(),
            uk_airports=uk_airports, sites=AIRLINE_SITES))
        response.headers['Cache-Control'] = 'no-store'
        return response
