"""Manchester cash feeders, isolated from Wizz scans and their availability."""
import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from decimal import Decimal, InvalidOperation

from flask import Blueprint, flash, jsonify, redirect, render_template, request, url_for

from feeder_account import check_serpapi_account
from feeder_catalog import AIRLINES, BOARD_CODES, fare_airports
from feeder_kiwi import KiwiChecks, lookup_days
from feeder_google import GooglePageChecks, search_url
from feeder_provider import ProviderError
from feeder_store import CACHE_SECONDS, ERROR_COOLDOWN_SECONDS, FeederStore
from feeder_automation import automation_status, set_automation_enabled
from manchester_planner import build_targets, fare_board, present_matches
from feeder_free_store import FreeFareFeed
from feeder_trips import DEFAULT_COUNTRIES, feeder_opportunities, manchester_days, match_feeders
from short_trips import UK_ZONE, airport_zone, local_datetime


def create_feeder_blueprint(current_scope_run, db, csrf_ok, store=None):
    bp = Blueprint('feeders', __name__)
    store = store or FeederStore(str(Path(db.path).with_name('feeder_quotes.sqlite3')))

    free_feed = FreeFareFeed(store)
    google = GooglePageChecks(store)
    kiwi = KiwiChecks(store)
    airports = fare_airports()

    def lookup_code(value):
        text = value.strip()
        if text.upper() in airports:
            return text.upper()
        names = [code for code, name in airports.items() if text.casefold() == name.casefold()]
        return names[0] if len(names) == 1 else ''

    @bp.app_template_global()
    def manchester_preview(run):
        from manchester_preview import cached_preview
        return cached_preview(store, run)

    @bp.app_template_filter('manchester_time')
    def display_time(value):
        try:
            return datetime.fromisoformat(value).strftime('%a %d %b, %H:%M')
        except (ValueError, TypeError):
            return str(value)

    def page_context():
        values = {name: request.args.get(name, default) for name, default in {
            'country': '', 'min_transfer': '180', 'max_layover': '1440', 'wizz_legs': '2', 'sort':'price', 'leave_on':'',
            'budget': 'under40',
        }.items()}
        errors = []
        via = lookup_code(request.args.get('via', ''))
        if via:
            values['via'] = via
        if values['country'] not in ('', *DEFAULT_COUNTRIES):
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
        if values['leave_on']:
            try:
                from datetime import date
                if date.fromisoformat(values['leave_on']).isoformat() != values['leave_on']:
                    raise ValueError
            except ValueError:
                errors.append('Choose a valid Manchester departure date.')
                values['leave_on'] = ''
        ctx = current_scope_run()
        report = feeder_opportunities(db, ctx.get('run_id'), ctx['scope'],
                                     countries=[values['country']] if values['country'] else DEFAULT_COUNTRIES,
                                     min_transfer_minutes=int(values['min_transfer']),
                                     max_layover_minutes=int(values['max_layover']),
                                     max_wizz_legs=int(values['wizz_legs']), limit=None)
        report.update(min_transfer_minutes=int(values['min_transfer']), max_layover_minutes=int(values['max_layover']))
        target_items = build_targets(report)
        all_days = manchester_days(report, target_items)
        targets = {(target['hub'], target['date']):target for target in target_items}
        return values, errors, report, all_days, targets

    def fallback_days(report, days, targets, plan):
        # Try Ryanair first, then check missing connections independently
        # even if the first source is cooling down.
        if not plan['enabled'] or plan['running'] or plan['due_dates'] or not targets:
            return []
        return google.due_days(report, targets.values(), days)

    def snapshot(report, days, targets, values):
        plan = free_feed.plan(days)
        offers = store.list_offers(from_day=datetime.now(UK_ZONE).date().isoformat())
        via = values.get('via')
        displayed = [offer for offer in offers if offer['destination'] == via] if via else offers
        board_days = lookup_days() if via else days
        board_targets = {key: item for key, item in targets.items() if not via or key[0] == via}
        matches = match_feeders(report, displayed, max_price_gbp=None,
                                min_transfer_minutes=report['min_transfer_minutes'],
                                max_layover_minutes=report['max_layover_minutes'])
        for trip in matches:
            offer = trip['feeder']
            offer['departure_local'] = datetime.fromisoformat(offer['departure']).astimezone(UK_ZONE).isoformat()
            offer['arrival_local'] = datetime.fromisoformat(offer['arrival']).astimezone(airport_zone(offer['destination'])).isoformat()
        matches = [trip for trip in matches if trip['feeder']['departure_local'][:10] in board_days]
        higher = [trip for trip in matches if Decimal(trip['feeder_price_gbp']) >= 40]
        if values['budget'] != 'all':
            matches = [trip for trip in matches if Decimal(trip['feeder_price_gbp']) < 40]
        board = fare_board(board_days, board_targets, displayed, matches, plan,
                           all_prices=values['budget'] == 'all', higher=higher)
        for day in board:
            day['higher_count'] = sum(trip['feeder']['departure_local'][:10] == day['date'] for trip in higher)
        plan['fallback_dates'] = fallback_days(report, days, targets, plan)
        google_status = google.status()
        selected = [values['leave_on']] if values['leave_on'] else board_days
        lookup_status = kiwi.status(via, selected or lookup_days()) if via else {}
        # A new scan, expiry or a price outside the budget can change the board
        # even with an unchanged airline check time and no priced journeys.
        revision = json.dumps([report, matches, board, plan['state'], plan['fallback_dates'],
                               google_status['pause'], google_status['usage'],
                               sorted(google_status['recent'].items()), lookup_status], sort_keys=True, separators=(',', ':'))
        plan['revision'] = hashlib.sha256(revision.encode()).hexdigest()[:24]
        return plan, offers, matches, board, google_status, lookup_status

    @bp.route('/feeder-trips/ryanair', methods=['GET', 'POST'])
    def ryanair():
        # Status reads never call an airline. Automatic work requires the same
        # session and CSRF token as the ordinary forms; dates come from AYCF.
        if request.method == 'POST' and not csrf_ok():
            return jsonify(message='Your session expired. Refresh this page to continue.'), 400
        values, errors, report, days, targets = page_context()
        if errors:
            return jsonify(message=errors[0]), 400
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
                due = fallback_days(report, days, targets, plan)
                if due:
                    changed = bool(google.fill_gaps(report, targets.values(), due[:1]))
            else:
                batch = plan['due_dates'][:1] if step == 'next' else days
                results = free_feed.check_dates(batch, automatic=True)
                changed = any(not item.get('cached', True) for item in results)
        response = jsonify(plan=snapshot(report, days, targets, values)[0], changed=changed)
        response.headers['Cache-Control'] = 'no-store'
        return response

    @bp.route('/feeder-trips', methods=['GET', 'POST'])
    def page():
        values, errors, report, all_days, all_targets = page_context()
        via = values.get('via')
        window = lookup_days()
        targets = {pair:item for pair, item in all_targets.items()
                   if (not values['leave_on'] or pair[1] == values['leave_on'])
                   and (not via or pair[0] == via)}
        days = all_days if not values['leave_on'] or values['leave_on'] in all_days else []
        api_key = os.environ.get('AYCF_SERPAPI_KEY', '').strip()
        if request.method == 'POST':
            if not csrf_ok():
                errors.append('Your form expired. Refresh this page and try again.')
            if not errors:
                action = request.form.get('action')
                if action == 'lookup':
                    hub = lookup_code(request.form.get('hub', ''))
                    day = request.form.get('date')
                    if not hub or day not in ('all', *window):
                        errors.append('Choose a listed airport and one of the next four Manchester dates.')
                    else:
                        selected = window if day == 'all' else [day]
                        try:
                            kiwi.check(hub, selected)
                        except ValueError as exc:
                            errors.append(str(exc))
                        else:
                            query = dict(values, via=hub, leave_on='' if day == 'all' else day)
                            return redirect(url_for('feeders.page', **query) + '#lookup-results')
                elif action in {'free_pause','free_resume'}:
                    free_feed.set_enabled(action == 'free_resume')
                    flash('Free automatic checks enabled.' if action == 'free_resume' else 'Free automatic checks paused.', 'info')
                    return redirect(url_for('feeders.page', **values) + '#ryanair-status')
                elif action in {'google_pause', 'google_resume'}:
                    free_feed.set_google_enabled(action == 'google_resume')
                    flash('Google fallback enabled.' if action == 'google_resume' else 'Google fallback paused.', 'info')
                    return redirect(url_for('feeders.page', **values) + '#google-source')
                elif action == 'refresh_free':
                    if not days:
                        errors.append('Run a current AYCF scan before checking Manchester fares.')
                    else:
                        results = free_feed.check_dates(days)
                        if not results:
                            flash(free_feed.plan(days)['message'], 'info')
                        for result in results:
                            flash(result['message'], 'warning' if result['state'] in {'error','blocked','cooling'} else 'info')
                        return redirect(url_for('feeders.page', **values))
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
                    try:
                        if request.form.get('checked_now') != 'yes':
                            raise ValueError('Confirm you have just checked the fare and flight times.')
                        hub = request.form.get('hub', '')
                        if hub not in {key[0] for key in targets}:
                            raise ValueError('Choose a hub with an onward flight in this scan.')
                        departure = local_datetime(request.form.get('departure', ''), UK_ZONE)
                        zone = airport_zone(hub)
                        if not zone:
                            raise ValueError('This hub has no reliable timezone.')
                        arrival = local_datetime(request.form.get('arrival', ''), zone)
                        if (hub, departure.date().isoformat()) not in targets:
                            raise ValueError('Choose one of the suggested Manchester departure dates.')
                        price = Decimal(request.form.get('price_gbp', ''))
                        if not price.is_finite() or not 0 < price <= 10000:
                            raise ValueError('Enter a positive GBP fare up to £10,000.')
                        if values['budget'] != 'all' and price >= 40:
                            raise ValueError('Enter a fare below £40 in GBP.')
                        if departure.astimezone(timezone.utc) <= datetime.now(timezone.utc):
                            raise ValueError('The Manchester flight has already departed.')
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
                        return redirect(url_for('feeders.page', **values))
                    except InvalidOperation:
                        errors.append('Enter a valid GBP fare.')
                    except (ValueError, TypeError) as exc:
                        errors.append(str(exc) or 'Enter valid flight details.')
                elif action == 'delete':
                    store.delete_offer(request.form.get('offer_id', ''))
                    flash('Saved fare removed.', 'info')
                    return redirect(url_for('feeders.page', **values))
                else:
                    errors.append('Choose a valid action.')
        current_free_plan, offers, matches, board, google_status, lookup_status = snapshot(report, days, all_targets, values)
        for offer in offers:
            offer['departure_local'] = datetime.fromisoformat(offer['departure']).astimezone(UK_ZONE).isoformat()
        matches = present_matches(matches, values['sort'], values['leave_on'])
        visible_days = [day for day in board if not values['leave_on'] or day['date'] == values['leave_on']]
        fare_count = sum(len(day['rows']) for day in visible_days)
        higher_count = sum(day['higher_count'] for day in visible_days)
        covered = {(row['hub'], row['feeder']['departure_local'][:10]) for row in matches}
        target_items = list(targets.values())
        for target in target_items:
            key = target['hub'], target['date']
            target['matched'] = key in covered
            target['google_note'] = google_status['recent'].get(key)
        target_items.sort(key=lambda target: target['matched'])
        hubs = sorted({(target['hub'], target['hub_name']) for target in target_items})
        missing = [target for target in target_items if not target['matched']]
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
                               matches=matches[:100], total_matches=len(matches), visible_days=visible_days,
                               fare_count=fare_count, higher_count=higher_count,
                               targets=visible, google=google_status, bundle=bundle, missing_count=len(missing),
                               page_number=page_number, page_count=page_count,
                               hubs=hubs, countries=DEFAULT_COUNTRIES, connected=bool(api_key),
                               offers=offers, usage=store.usage(), automation=automation_status(store), board=board,
                               free_feed=free_feed.status(), free_plan=current_free_plan,
                               all_days=window if via else all_days, target_count=len(target_items),
                               via=via, lookup_days=window, lookup=lookup_status, airports=airports,
                               airlines=AIRLINES, board_codes=BOARD_CODES, kiwi_limit=kiwi.LIMIT), (400 if errors else 200)

    return bp
