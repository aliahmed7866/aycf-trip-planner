"""Manchester cash feeders, isolated from Wizz scans and their availability."""
import hashlib
import json
import os
import re
import unicodedata
from datetime import date, datetime, timezone
from pathlib import Path
from decimal import Decimal, InvalidOperation

from flask import Blueprint, current_app, flash, jsonify, redirect, render_template, request, url_for

from feeder_account import check_serpapi_account
from feeder_catalog import AIRLINES, BOARD_CODES, fare_airports
from feeder_kiwi import KiwiChecks, lookup_days
from feeder_google import GooglePageChecks, search_url
from feeder_provider import ProviderError
from feeder_store import CACHE_SECONDS, ERROR_COOLDOWN_SECONDS, FeederStore
from feeder_automation import automation_status, set_automation_enabled
from manchester_planner import (build_targets, comparisons, current_fare_board,
                                describe_matches, ordered_matches, outbound_snapshot)
from manchester_status import ManchesterStatus
from manchester_preview import cached_preview, flight_id, preview_offer
from feeder_free_store import FreeFareFeed
from feeder_trips import (DEFAULT_COUNTRIES, ONWARD_COUNTRIES, current_fares, feeder_opportunities, manchester_days,
                          match_current_fares, match_feeders)
from short_trips import BOOKING_OPENS, UK_ZONE, airport_zone, local_datetime


def _wizz_day(trip):
    """Use the local date at the first Wizz airport, even after an overnight."""
    return trip['legs'][0]['departure_local'][:10]


def _hub_batch(targets, covered, status, days):
    """One free search for up to five ranked, missing airports on a single day."""
    if status['pause']:
        return []
    groups = {}
    for pair, target in targets.items():
        if pair[1] in days and pair not in covered and pair not in status['recent']:
            groups.setdefault(pair[1], []).append(target)
    # Prefer a date with no matched flight. Preserve the hub ranking within it.
    return min(groups.values(), key=lambda group: (
        sum(day == group[0]['date'] for _, day in covered), -min(5, len(group)),
        group[0]['date']), default=[])[:5]


def _fare_view(board, values):
    """Paginate the checked local board only, with search over every row."""
    def normalize(value):
        text = unicodedata.normalize('NFD', value.casefold())
        return ''.join(c for c in text if not c.isspace() and not unicodedata.combining(c))

    query = request.args.get('fare_q', '').strip()[:60]
    needle = normalize(query)
    expanded = request.args.get('fare_day')
    page = max(1, request.args.get('fare_page', 1, type=int))
    days, count, filtered = [], 0, 0
    for day in board:
        if values['leave_on'] and values['leave_on'] != day['date']:
            continue
        rows = day['rows']
        count += len(rows)
        if needle:
            rows = [row for row in rows if needle in normalize(' '.join(
                row[k] for k in ('hub', 'name', 'airline', 'number')))]
        filtered += len(rows)
        size = 20 if expanded == day['date'] or needle else 3
        pages = max(1, (len(rows) + 19) // 20)
        current = min(pages, page) if expanded == day['date'] else 1
        start = (current - 1) * size
        days.append(dict(day, rows=rows[start:start+size], count=len(rows),
                         expanded=expanded == day['date'], page=current, pages=pages))
    return dict(visible_days=days, fare_count=count, fare_query=query, filtered_count=filtered,
                selected_fare=next((d['featured'] for d in days if d['featured']), None)
                if values.get('flight') else None,
                higher_count=sum(day['higher_count'] for day in days))


def _date_links(values):
    mode = values['date_mode']
    first, second = ('wizz_on', 'leave_on') if mode == 'wizz' else ('leave_on', 'wizz_on')
    # Move a single date when changing its meaning. With two dates set, only
    # switch which one the tiles edit. Never discard the independent constraint.
    other = dict(values, date_mode='man' if mode == 'wizz' else 'wizz')
    if values[first] and not values[second]:
        other[second], other[first] = values[first], ''
        if first == 'leave_on':
            other.pop('flight', None)
    def change(field, value):
        link = dict(values, **{field: value})
        if field == 'leave_on' and value != values['leave_on']:
            link.pop('flight', None)
        return link
    return dict(date_field=first, active_day=values[first], other_mode=other, change_filter=change)


def create_feeder_blueprint(current_scope_run, db, csrf_ok, store=None):
    bp = Blueprint('feeders', __name__)
    store = store or FeederStore(str(Path(db.path).with_name('feeder_quotes.sqlite3')))

    free_feed = FreeFareFeed(store)
    google = GooglePageChecks(store)
    kiwi = KiwiChecks(store)
    from manchester_returns import register_home
    register_home(bp, current_scope_run, db, csrf_ok, kiwi)
    airports = fare_airports()
    poll_cache = ManchesterStatus(db, store)

    def lookup_code(value):
        text = value.strip()
        if text.upper() in airports:
            return text.upper()
        names = [code for code, name in airports.items() if text.casefold() == name.casefold()]
        return names[0] if len(names) == 1 else ''

    @bp.app_template_global()
    def manchester_preview(run):
        return poll_cache.preview(run, datetime.now(timezone.utc)) or cached_preview(store, run)

    @bp.app_template_filter('manchester_time')
    def display_time(value):
        try:
            return datetime.fromisoformat(value).strftime('%a %d %b, %H:%M')
        except (ValueError, TypeError):
            return str(value)

    def filters():
        values = {name: request.args.get(name, default) for name, default in {
            'country': '', 'min_transfer': '180', 'max_layover': '1440', 'wizz_legs': '2', 'sort':'price', 'leave_on':'',
            'budget': 'under40', 'wizz_on': '',
        }.items()}
        errors = []
        default_mode = 'wizz' if values['wizz_on'] and not values['leave_on'] else 'man'
        values['date_mode'] = 'wizz' if request.args.get('date_mode', default_mode) == 'wizz' else 'man'
        flight = request.args.get('flight', '')
        # A flight pin belongs to its original Manchester departure day.
        same_day = request.args.get('flight_day', values['leave_on']) == values['leave_on']
        if same_day and re.fullmatch(r'[a-f0-9]{24}', flight):
            values['flight'] = flight
        via = lookup_code(request.args.get('via', ''))
        if via:
            values['via'] = via
        if values['country'] not in ('', 'priority') and values['country'] not in ONWARD_COUNTRIES:
            errors.append('Choose a destination country from the list.')
            values['country'] = ''
        for name, choices, default in [('min_transfer', {'180', '240', '360'}, '180'),
                                       ('max_layover', {'720', '1440', '2880'}, '1440'),
                                       ('wizz_legs', {'1', '2'}, '2')]:
            if values[name] not in choices:
                errors.append('Choose a connection limit from the list.')
                values[name] = default
        if values['budget'] not in {'under40', 'all'}:
            values['budget'] = 'under40'
        if values['sort'] not in {'price','duration','departure'}:
            values['sort'] = 'price'
        for field in ('leave_on', 'wizz_on'):
            if not values[field]:
                continue
            try:
                if date.fromisoformat(values[field]).isoformat() != values[field]:
                    raise ValueError
            except ValueError:
                errors.append('Choose a valid departure date.')
                values[field] = ''
        return values, errors

    def page_context(values, ctx):
        country = values['country']
        countries = DEFAULT_COUNTRIES if country == 'priority' else ([country] if country else None)
        report = feeder_opportunities(db, ctx.get('run_id'), ctx['scope'],
                                     countries=countries,
                                     min_transfer_minutes=int(values['min_transfer']),
                                     max_layover_minutes=int(values['max_layover']),
                                     max_wizz_legs=int(values['wizz_legs']), limit=None)
        report = dict(report, min_transfer_minutes=int(values['min_transfer']),
                      max_layover_minutes=int(values['max_layover']), preferred_day=values['leave_on'])
        all_options = report['opportunities']
        if values['wizz_on']:
            report['opportunities'] = [trip for trip in report['opportunities']
                                       if _wizz_day(trip) == values['wizz_on']]
            report['total'] = len(report['opportunities'])
        if report.get('all_destinations') and report['opportunities']:
            report['manchester_hubs'] = store.recent_manchester_hubs()
        target_items = build_targets(report)
        all_days = manchester_days(report, target_items)
        targets = {(target['hub'], target['date']):target for target in target_items}
        return report, all_days, targets, all_options if values['date_mode'] == 'wizz' else report['opportunities']

    def fallback_ready(plan, targets):
        # Try Ryanair first, then check missing connections independently
        # even if the first source is cooling down.
        return plan['enabled'] and not plan['running'] and not plan['due_dates'] and bool(targets)

    def snapshot(report, days, targets, values, all_options, cache_args=None, *, show_history=False):
        plan = free_feed.plan(days)
        now = datetime.now(timezone.utc)
        offers = store.list_offers(from_day=now.astimezone(UK_ZONE).date().isoformat(),
                                   include_past_manual=show_history)
        # Normalize and compare once. The automatic check covers every hub,
        # even when a visitor is looking at one airport or higher prices.
        fares = current_fares(offers, now=now)
        all_fares = fares
        all_matches = match_current_fares(all_options, fares, now=now, max_price_gbp=None,
                                          min_transfer_minutes=report['min_transfer_minutes'],
                                          max_layover_minutes=report['max_layover_minutes'])
        via = values.get('via')
        board_days = lookup_days() if via else days
        board_targets = {key: item for key, item in targets.items() if not via or key[0] == via}
        for trip in all_matches:
            offer = trip['feeder']
            if 'departure_local' in offer:
                continue
            offer['departure_local'] = datetime.fromisoformat(offer['departure']).astimezone(UK_ZONE).isoformat()
            offer['arrival_local'] = datetime.fromisoformat(offer['arrival']).astimezone(airport_zone(offer['destination'])).isoformat()
        matches = [m for m in all_matches if not values['wizz_on'] or _wizz_day(m) == values['wizz_on']]
        plan['fallback_dates'] = []
        if fallback_ready(plan, targets):
            covered = {(trip['hub'], trip['feeder']['departure_local'][:10]) for trip in matches
                       if Decimal(trip['feeder_price_gbp']) < 40}
            plan['fallback_dates'] = google.due_days(report, targets.values(), days, now=now, covered=covered)
        if values.get('flight'):
            # A different MAN tile starts a new flight selection. Its fare and
            # count must reflect the actual alternatives on that day.
            def visible(item):
                if values['leave_on'] and values['date_mode'] == 'man':
                    day = datetime.fromisoformat(item['departure']).astimezone(UK_ZONE).date().isoformat()
                    if day != values['leave_on']:
                        return True
                return flight_id(item) == values['flight']
            fares = [item for item in fares if visible(item)]
            selected_ids = {id(item) for item in fares}
            matches = [m for m in matches if id(m['feeder']) in selected_ids]
        if via:
            fares = [offer for offer in fares if offer['destination'] == via]
            matches = [trip for trip in matches if trip['hub'] == via]
        matches = [trip for trip in matches if trip['feeder']['departure_local'][:10] in board_days]
        higher = [trip for trip in matches if Decimal(trip['feeder_price_gbp']) >= 40]
        if values['budget'] != 'all':
            matches = [trip for trip in matches if Decimal(trip['feeder_price_gbp']) < 40]
        board = current_fare_board(board_days, board_targets, fares, matches, plan,
                                   all_prices=values['budget'] == 'all', higher=higher, report=report)
        for day in board:
            day['higher_count'] = sum(trip['feeder']['departure_local'][:10] == day['date'] for trip in higher)
        tiles = board
        if values['date_mode'] == 'wizz':
            # Wizz tiles count journeys by their first airport-local Wizz date.
            # Leave MAN remains an independent constraint when both are applied.
            filtered = {id(item) for item in fares}
            tiles = []
            for day in lookup_days():
                trips = [m for m in all_matches if id(m['feeder']) in filtered and _wizz_day(m) == day
                         and (not values['leave_on'] or m['feeder']['departure_local'][:10] == values['leave_on'])
                         and (values['budget'] == 'all' or Decimal(m['feeder_price_gbp']) < 40)]
                top = trips[0] if trips else None
                tiles.append(dict(date=day, label=date.fromisoformat(day).strftime('%a %d'),
                                  featured=dict(price=top['feeder_price_gbp'], hub=top['hub']) if top else None,
                                  trips=len(trips), state='0 trips'))
        google_status = google.status()
        selected = [values['leave_on']] if values['leave_on'] else board_days
        lookup_status = kiwi.status(via, selected or lookup_days()) if via else {}
        # A new scan, expiry or a price outside the budget can change the board
        # even with an unchanged airline check time and no priced journeys.
        ranking = [(pair, target['stability_label'], target['reason']) for pair, target in targets.items()]
        # The report already contains every leg and the board contains the
        # prices. Avoid serialising those legs again for every matching fare.
        connections = [(m['id'], m['feeder']['flight_number'], m['feeder']['departure'],
                        m['feeder_price_gbp'], m['transfer_minutes']) for m in matches]
        # Crossing 72 hours changes the 'opens later' label even when the same
        # flight stays in the report. Include that transition in the signature.
        opening = sorted({leg['departure'] for item in report['opportunities'] for leg in item['legs']
                          if datetime.fromisoformat(leg['departure']) > now + BOOKING_OPENS})
        revision = json.dumps([report, ranking, connections, board, opening,
                               tiles if tiles is not board else None, plan['state'], plan['fallback_dates'],
                               google_status['pause'], google_status['usage'],
                               sorted(google_status['recent'].items()), lookup_status], sort_keys=True, separators=(',', ':'))
        plan['revision'] = hashlib.sha256(revision.encode()).hexdigest()[:24]
        if cache_args:
            home = next((m for m in matches if not values['leave_on']
                         or m['feeder']['departure_local'][:10] == values['leave_on']), None)
            preview = None
            if home:
                preview = dict(preview_offer(home['feeder'], home['destination']),
                               filters=dict(values, wizz_on=_wizz_day(home), journey=home['id']))
            poll_cache.remember(*cache_args, dict(report, opportunities=all_options), all_fares,
                                plan, days, google_status, lookup_status, preview, board if show_history else None)
        return plan, offers, matches, board, google_status, lookup_status, tiles

    def cache_args(ctx, values):
        now = datetime.now(timezone.utc)
        return poll_cache.key(ctx, values), poll_cache.version(ctx.get('run_id'), now), now

    def cached_plan(args, values):
        entry = poll_cache.get(*args)
        if not entry:
            return None
        # Check cooldowns, rolling budgets and leases independently of file changes.
        plan = free_feed.plan(entry['days'])
        if any(value != entry['plan'].get(key) for key, value in plan.items() if key != 'next_due'):
            return None
        if google.status() != entry['google']:
            return None
        if values.get('via'):
            selected = [values['leave_on']] if values['leave_on'] else lookup_days()
            if kiwi.status(values['via'], selected) != entry['kiwi']:
                return None
        return entry['plan']

    @bp.route('/feeder-trips/ryanair', methods=['GET', 'POST'])
    def ryanair():
        # Status reads never call an airline. Automatic work requires the same
        # session and CSRF token as the ordinary forms; dates come from AYCF.
        if request.method == 'POST' and not csrf_ok():
            return jsonify(message='Your session expired. Refresh this page to continue.'), 400
        values, errors = filters()
        if errors:
            return jsonify(message=errors[0]), 400
        ctx = current_scope_run()
        args = cache_args(ctx, values) if request.method == 'GET' else None
        plan = cached_plan(args, values) if args else None
        if plan:
            response = jsonify(plan=plan, changed=False)
            response.headers['Cache-Control'] = 'no-store'
            return response
        report, days, targets, options = page_context(values, ctx)
        if values['leave_on'] and values['leave_on'] not in days:
            days = []
        changed = False
        if request.method == 'POST':
            # A visible browser asks for one date per round-trip so early
            # results appear immediately. Keep bulk Ryanair requests compatible.
            step = request.form.get('step', '')
            plan = free_feed.plan(days)
            if step not in ('', 'next', 'fallback'):
                return jsonify(message='Choose a valid fare check.'), 400
            if step == 'fallback':
                if fallback_ready(plan, targets):
                    changed = bool(google.fill_gaps(report, targets.values(), days, limit=1))
            else:
                batch = plan['due_dates'][:1] if step == 'next' else days
                results = free_feed.check_dates(batch, automatic=True)
                changed = any(not item.get('cached', True) for item in results)
        response = jsonify(plan=snapshot(report, days, targets, values, options, args)[0], changed=changed)
        response.headers['Cache-Control'] = 'no-store'
        return response

    @bp.route('/feeder-trips', methods=['GET', 'POST'])
    def page():
        values, errors = filters()
        via = values.get('via')
        window = lookup_days()
        api_key = os.environ.get('AYCF_SERPAPI_KEY', '').strip()
        action = request.form.get('action') if request.method == 'POST' else None
        manual, invalid_field = {}, None
        inline = action == 'lookup' and request.form.get('inline') == '1'
        if request.method == 'POST':
            # Standalone lookups and settings do not need to rebuild the
            # connection planner before redirecting to the updated page.
            if not csrf_ok():
                errors.append('Your form expired. Refresh this page and try again.')
            if not errors:
                if action == 'lookup':
                    hub = lookup_code(request.form.get('hub', ''))
                    day = request.form.get('date')
                    if not hub or day not in ('all', *window):
                        errors.append('Choose a listed airport and one of the next four Manchester dates.')
                    else:
                        selected = window if day == 'all' else [day]
                        try:
                            message = kiwi.check(hub, selected)
                        except ValueError as exc:
                            errors.append(str(exc))
                        else:
                            query = dict(values, via=hub, leave_on='' if day == 'all' else day)
                            query.pop('flight', None)
                            url = url_for('feeders.page', **query) + '#lookup-results'
                            if inline:
                                return jsonify(url=url, message=message)
                            return redirect(url)
                elif action in {'free_pause','free_resume'}:
                    free_feed.set_enabled(action == 'free_resume')
                    flash('Free automatic checks enabled.' if action == 'free_resume' else 'Free automatic checks paused.', 'info')
                    return redirect(url_for('feeders.page', **values) + '#ryanair-status')
                elif action in {'google_pause', 'google_resume'}:
                    free_feed.set_google_enabled(action == 'google_resume')
                    flash('Google fallback enabled.' if action == 'google_resume' else 'Google fallback paused.', 'info')
                    return redirect(url_for('feeders.page', **values) + '#google-source')
                elif action == 'test_connection':
                    try:
                        result = check_serpapi_account(api_key)
                        flash(result['message'], 'success' if result['state'] == 'ready' else 'warning')
                    except ProviderError as exc:
                        flash(exc.safe_message, 'warning')
                    except Exception:
                        flash('The account check could not complete. No flight search was requested.', 'warning')
                    return redirect(url_for('feeders.page', **values))
                elif action in {'auto_pause', 'auto_resume'}:
                    set_automation_enabled(store, action == 'auto_resume')
                    flash('Automatic fare checks resumed.' if action == 'auto_resume' else 'Automatic fare checks paused.', 'info')
                    return redirect(url_for('feeders.page', **values))
                elif action == 'delete':
                    store.delete_offer(request.form.get('offer_id', ''))
                    flash('Saved fare removed.', 'info')
                    return redirect(url_for('feeders.page', **values,
                                            page=request.args.get('page', 1, type=int),
                                            observations=request.args.get('observations', 1, type=int))
                                    + '#fare-observations')
        if inline and errors:
            return jsonify(message=errors[0]), 400
        ctx = current_scope_run()
        args = cache_args(ctx, values) if request.method == 'GET' else None
        fare_fragment = request.method == 'GET' and request.args.get('fragment') == 'fares'
        plan = cached_plan(args, values) if args else None
        if fare_fragment:
            board = poll_cache.fare_board(plan) if plan else None
            if board is not None:
                return render_template('_manchester_fares.html', values=values, via=via,
                                       free_plan=plan, **_fare_view(board, values))
        cached = poll_cache.page_data(plan, args[2]) if plan else None
        if cached:
            report, all_days, all_targets, results = cached
        else:
            report, all_days, all_targets, options = page_context(values, ctx)
        targets = {pair:item for pair, item in all_targets.items()
                   if (not values['leave_on'] or pair[1] == values['leave_on'])
                   and (not via or pair[0] == via)}
        days = all_days if not values['leave_on'] or values['leave_on'] in all_days else []
        if request.method == 'POST' and not errors:
            if action == 'refresh_free':
                if not days:
                    errors.append('Run a current AYCF scan before checking Manchester fares.')
                else:
                    results = free_feed.check_dates(days)
                    if not results:
                        flash(free_feed.plan(days)['message'], 'info')
                    for result in results:
                        flash(result['message'], 'warning' if result['state'] in {'error','blocked','cooling'} else 'info')
                    return redirect(url_for('feeders.page', **values))
            elif action == 'google_hubs':
                # Never use a client-supplied airport as a source of authority.
                # Recheck the snapshot in case a background price has arrived.
                _, _, fresh, _, status, _, _ = snapshot(report, days, all_targets, values, options)
                covered = {(m['hub'], m['feeder']['departure_local'][:10]) for m in fresh}
                batch = _hub_batch(targets, covered, status, days)
                if (not batch or request.form.get('date') != batch[0]['date']
                        or request.form.getlist('airports') != [t['hub'] for t in batch]):
                    errors.append(status['pause'] or 'The available hubs have changed. Review the updated list.')
                else:
                    flash(google.check([t['hub'] for t in batch], batch[0]['date']), 'info')
                    return redirect(url_for('feeders.page', **values, _anchor='connections'))
            elif action in {'google_page', 'compare'}:
                key = (request.form.get('hub', ''), request.form.get('date', ''))
                if key not in targets:
                    errors.append('Select an airport and date with a current onward flight.')
                elif action == 'google_page':
                    flash(google.check(*key), 'info')
                    return redirect(url_for('feeders.page', **values))
                elif not api_key:
                    errors.append('A connected SerpApi key is required for a combined search.')
                else:
                    # Never trust an airport list supplied by a form. Rebuild
                    # the set from the current filtered scan on each POST.
                    hubs = request.form.getlist('airports')
                    if (not 1 <= len(hubs) <= 5 or hubs[0] != key[0] or len(set(hubs)) != len(hubs)
                            or any((hub, key[1]) not in targets for hub in hubs)):
                        errors.append('These airports have changed. Review the updated connections.')
                    else:
                        result = store.refresh(tuple(hubs), key[1], api_key)
                        flash(result['message'], 'info')
                        return redirect(url_for('feeders.page', **values))
            elif action == 'refresh':
                key = (request.form.get('hub', ''), request.form.get('date', ''))
                if key not in targets:
                    errors.append('This hub and date no longer have a matching onward flight. Refresh your scan.')
                elif not api_key:
                    errors.append('Connect your own free SerpApi key to check fares here, or use the manual option below.')
                else:
                    result = store.refresh(*key, api_key)
                    flash(result['message'], 'info')
                    return redirect(url_for('feeders.page', **values))
            elif action == 'add':
                manual = {name: request.form.get(name, '')[:60] for name in
                          ('hub', 'airline', 'flight_number', 'departure', 'arrival', 'price_gbp')}
                invalid_field = 'checked_now'
                try:
                    if request.form.get('checked_now') != 'yes':
                        raise ValueError('Confirm you have just checked the fare and flight times.')
                    invalid_field = 'hub'
                    hub = request.form.get('hub', '')
                    if hub not in {key[0] for key in targets}:
                        raise ValueError('Choose a hub with an onward flight in this scan.')
                    invalid_field = 'departure'
                    departure = local_datetime(request.form.get('departure', ''), UK_ZONE)
                    zone = airport_zone(hub)
                    if not zone:
                        raise ValueError('This hub has no reliable timezone.')
                    invalid_field = 'arrival'
                    arrival = local_datetime(request.form.get('arrival', ''), zone)
                    invalid_field = 'departure'
                    if (hub, departure.date().isoformat()) not in targets:
                        raise ValueError('Choose one of the suggested Manchester departure dates.')
                    invalid_field = 'price_gbp'
                    price = Decimal(request.form.get('price_gbp', ''))
                    if not price.is_finite() or not 0 < price <= 10000:
                        raise ValueError('Enter a positive GBP fare up to £10,000.')
                    if values['budget'] != 'all' and price >= 40:
                        raise ValueError('Enter a fare below £40 in GBP.')
                    invalid_field = 'departure'
                    if departure.astimezone(timezone.utc) <= datetime.now(timezone.utc):
                        raise ValueError('The Manchester flight has already departed.')
                    invalid_field = 'flight_number'
                    saved = store.save_offer({
                        'origin': 'MAN', 'destination': hub, 'airline': request.form.get('airline', ''),
                        'flight_number': request.form.get('flight_number', ''),
                        'departure': departure.isoformat(), 'arrival': arrival.isoformat(),
                        'price_gbp': request.form.get('price_gbp', ''), 'currency': 'GBP',
                        'observed_at': datetime.now(timezone.utc).isoformat(), 'source': 'Manually checked',
                        'booking_url': search_url(hub, departure.date().isoformat()),
                    })
                    fits = match_feeders(report, [saved], max_price_gbp=None,
                                         min_transfer_minutes=report['min_transfer_minutes'],
                                         max_layover_minutes=report['max_layover_minutes'])
                    if fits:
                        flash('Fare saved. Check the matching journeys below.', 'success')
                    else:
                        flash('Fare saved. The arrival falls outside the current transfer windows. Check the local times or change your connection limits.', 'warning')
                    if values.get('flight'):
                        # Saving a new observation must not reopen the old pinned flight.
                        values['flight'] = flight_id(saved)
                    return redirect(url_for('feeders.page', **values))
                except InvalidOperation:
                    errors.append('Enter a valid GBP fare.')
                except (ValueError, TypeError) as exc:
                    if str(exc).startswith('Arrival'):
                        invalid_field = 'arrival'
                    elif 'GBP' in str(exc):
                        invalid_field = 'price_gbp'
                    errors.append(str(exc) or 'Enter valid flight details.')
            else:
                errors.append('Choose a valid action.')
        if not cached:
            results = snapshot(report, days, all_targets, values, options, args, show_history=True)
            if args and not fare_fragment:
                poll_cache.remember_page(args[2], report, all_days, all_targets, results)
        current_free_plan, offers, matches, board, google_status, lookup_status, tiles = results
        fare_view = _fare_view(board, values)
        if fare_fragment:
            return render_template('_manchester_fares.html', values=values, via=via,
                                   free_plan=current_free_plan, **fare_view)
        # Every current fare has already been considered for the board,
        # connections and fallback coverage before either list is paged.
        observation_count, per_page = len(offers), 25
        observation_pages = max(1, (observation_count + per_page - 1) // per_page)
        observation_page = min(observation_pages, max(1, request.args.get('observations', 1, type=int)))
        # Leave the shared data untouched. Decorate only this page's rows.
        offers = sorted(offers, key=lambda offer: (offer['observed_at'], offer['id']), reverse=True)
        offers = [dict(offer, departure_local=datetime.fromisoformat(offer['departure']).astimezone(UK_ZONE).isoformat())
                  for offer in offers[(observation_page - 1) * per_page:observation_page * per_page]]
        other_day = None
        if values['leave_on'] and not values['wizz_on']:
            other_day = next((trip for trip in matches if _wizz_day(trip) == values['leave_on']
                              and trip['feeder']['departure_local'][:10] != values['leave_on']), None)
        matches = ordered_matches(matches, values['sort'], values['leave_on'])
        # A single Manchester flight can serve many onward journeys. Honour
        # the one shown in a comparison or on Home, including on later pages.
        preferred = request.args.get('journey') if values.get('flight') else None
        chosen = next((trip for trip in matches if trip['id'] == preferred), None) if preferred else None
        if chosen:
            matches.remove(chosen)
            matches.insert(0, chosen)
        # Keep detailed evidence and complete save forms for a small page only.
        trip_size = 8
        trip_pages = max(1, (len(matches) + trip_size - 1) // trip_size)
        trip_page = min(trip_pages, max(1, request.args.get('trips', 1, type=int)))
        first = (trip_page - 1) * trip_size
        trip_cards = describe_matches([dict(trip) for trip in matches[first:first + trip_size]])
        comparisons(matches, trip_cards)
        if 'notebook.save' in current_app.view_functions:
            for trip in trip_cards:
                trip['snapshot'] = outbound_snapshot(trip)
        covered = {(row['hub'], row['feeder']['departure_local'][:10]) for row in matches}
        targets = {pair: dict(target) for pair, target in targets.items()}
        target_items = list(targets.values())
        for target in target_items:
            key = target['hub'], target['date']
            target['matched'] = key in covered
            target['google_note'] = google_status['recent'].get(key)
        # Give different airports a turn before repeating dates for one hub.
        # The free multi-airport batch still considers every eligible pair.
        seen_hubs = set()
        for target in target_items:
            key = target['matched'], target['hub']
            target['repeat_hub'] = key in seen_hubs
            seen_hubs.add(key)
        target_items.sort(key=lambda target: (target['matched'], target['repeat_hub']))
        hubs = sorted({(target['hub'], target['hub_name']) for target in target_items})
        missing = [target for target in target_items if not target['matched']]
        quick_hubs = _hub_batch(targets, covered, google_status, days)
        if quick_hubs and not matches:
            lead = {(item['hub'], item['date']) for item in quick_hubs}
            target_items = quick_hubs + [t for t in target_items if (t['hub'], t['date']) not in lead]
        hub_count = len({t['hub'] for t in target_items})
        quoted_count = sum(bool(t.get('quote')) for t in target_items)
        bundle = []
        page_size = 6
        page_count = max(1, (len(target_items) + page_size - 1) // page_size)
        try:
            page_number = min(page_count, max(1, int(request.args.get('page', '1'))))
        except ValueError:
            page_number = 1
        visible = target_items[(page_number - 1) * page_size:page_number * page_size]
        if api_key:
            statuses = store.search_statuses(targets)
            for target in visible:
                target['status'] = statuses[(target['hub'], target['date'])]
            # Offer the next useful group, not the same cached five after
            # an empty result. The reservation still rechecks under lock.
            stamp = datetime.now(timezone.utc).timestamp()
            groups = {}
            for target in missing:
                status = statuses[(target['hub'], target['date'])]
                ttl = CACHE_SECONDS if status['state'] == 'complete' else ERROR_COOLDOWN_SECONDS
                if status['state'] == 'running' and (status['lease_until'] or 0) > stamp:
                    continue
                if status['checked_epoch'] and stamp - status['checked_epoch'] < ttl:
                    continue
                groups.setdefault(target['date'], []).append(target)
            bundle = next((group[:5] for group in groups.values() if len(group) > 1), [])
        return render_template('feeder_trips.html', values=values, errors=errors, report=report,
                               matches=trip_cards, total_matches=len(matches), tiles=tiles,
                               requested_journey=preferred, chosen=chosen,
                               trip_page=trip_page, trip_pages=trip_pages,
                               manual=manual, invalid_field=invalid_field,
                               **fare_view, **_date_links(values),
                               targets=visible, google=google_status, bundle=bundle, missing_count=len(missing),
                               page_number=page_number, page_count=page_count,
                               hubs=hubs, countries=sorted(ONWARD_COUNTRIES), connected=bool(api_key),
                               priority_countries=DEFAULT_COUNTRIES, quick_hubs=quick_hubs,
                               other_day=other_day, hub_count=hub_count, quoted_count=quoted_count,
                               offers=offers, observation_count=observation_count,
                               observation_page=observation_page, observation_pages=observation_pages,
                               usage=store.usage(), automation=automation_status(store), board=board,
                               free_feed=free_feed.status(), free_plan=current_free_plan,
                               all_days=window if via else all_days, target_count=len(target_items),
                               via=via, lookup_days=window, lookup=lookup_status, airports=airports,
                               airlines=AIRLINES, board_codes=BOARD_CODES, kiwi_limit=kiwi.LIMIT), (400 if errors else 200)

    return bp
