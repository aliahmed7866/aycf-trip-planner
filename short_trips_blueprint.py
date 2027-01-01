"""Read-only short-trip search using the app's current scan identity."""
from datetime import date, datetime, timedelta
from decimal import Decimal
import re
import sqlite3
from journey_coverage import date_coverage
from flask import Blueprint, render_template, request

from airport_catalog import airport_code, airport_labels, country_for
from feeder_trips import DEFAULT_COUNTRIES, ONWARD_COUNTRIES
from trip_filters import STAYS, BANDS
from inbound_coverage import inbound_coverage
from historical_trips import historical_trip_patterns
from scan_scope import endpoint_excluded, origin_options, endpoint_matches
from short_trips import UK_ZONE, local_datetime, released_short_trips
from planner_preferences import load_trip_preferences, save_trip_preferences, weekend_presets


def _manchester_filters(values, args, submitted):
    # A link from Connections is a one-off search. Carry both local dates
    # independently: the paid flight can leave a day before the Wizz flight.
    if not submitted:
        for key, source, choices in (
                ('min_transfer_minutes', 'min_transfer', ('180', '240', '360')),
                ('max_layover_minutes', 'max_layover', ('720', '1440', '2880')),
                ('country', 'country', (*ONWARD_COUNTRIES, 'priority'))):
            if args.get(source) in choices:
                values[key] = args[source]
        if args.get('wizz_legs') in ('1', '2'):
            values['max_stops'] = str(int(args['wizz_legs']) - 1)
        if args.get('sort') in ('price', 'duration'):
            values['sort_by'] = 'fare' if args['sort'] == 'price' else 'travel'
        if args.get('leave_on'):
            values['leave_after'] = args['leave_on'] + 'T00:00'
            values['leave_until'] = args['leave_on']
    values['budget'] = 'all' if args.get('try_all_prices') else args.get('budget', 'under40')
    for key in ('via', 'wizz_on', 'flight'):
        values[key] = args.get(key, '')


def create_short_trips_blueprint(current_scope_run, db, csrf_ok, fare_store=None):
    bp = Blueprint('short_trips', __name__)

    @bp.get('/route-directory')
    def directory():
        from route_directory import load_directory
        data = load_directory()
        captured = datetime.fromtimestamp(data['captured_at'], UK_ZONE).strftime('%d %b %Y, %H:%M UK time') if data else ''
        labels = {code: f'{name} ({code})' for code, name in airport_labels().items()}
        rows = sorted(((origin, sorted((code for code in destinations if code in labels), key=lambda code: labels[code]))
                       for origin, destinations in data.get('routes', {}).items() if origin in labels),
                      key=lambda row: labels[row[0]])
        return render_template('route_directory.html', directory=data, directory_rows=rows, captured=captured, airport_labels=labels)

    @bp.route('/short-trips', methods=['GET', 'POST'])
    def page():
        ctx = current_scope_run()
        scope = ctx['scope']
        # Partial runs can contain verified flights; global readiness stays unchanged.
        with db.connect() as conn:
            search_ready = bool(ctx.get('run_id') and conn.execute(
                'SELECT 1 FROM route_checks WHERE pdf_run_id=? LIMIT 1', (ctx['run_id'],)).fetchone())

        options = sorted({name for name in origin_options(ctx['origins'] + ctx.get('destinations', []) + scope['origins'])
                          if country_for(name) == 'United Kingdom' and not endpoint_excluded(name, scope)})
        defaults = [name for name in options if any(endpoint_matches(name, selected) for selected in scope['origins'])]
        submitted = request.method == 'POST'
        discover = submitted and request.form.get('discover') == '1'
        saved = {} if submitted and not discover else load_trip_preferences(options)
        selected_origins = request.form.getlist('origins') if submitted else saved.get('origins', defaults)
        selected_returns = request.form.getlist('returns') if submitted else saved.get('returns', defaults)
        if discover:
            selected_returns = list(selected_origins)
        source = request.form if submitted else saved
        values = {key: source.get(key, saved.get(key, default)) for key, default in {
            'country': '', 'change_cost': '',
            'leave_until': '', 'depart_band': '', 'arrive_band': '', 'overnight_mode': '',
            'avoid_via': '', 'nearby_km': '0', 'change_minutes': '0',
            'leave_after': '', 'return_by': '', 'destination': '', 'min_stay_hours': '24',
            'min_daytime_hours': '8', 'max_stops': '0', 'min_transfer_minutes': '150',
            'max_layover_minutes': '720', 'max_journey_minutes': '0', 'sort_by': 'daytime',
        }.items()}
        params = request.form if submitted else request.args
        manchester = not discover and params.get('mode') == 'manchester'
        if manchester:
            _manchester_filters(values, params, submitted)
            values.update(change_minutes='0', change_cost='')
        elif values['max_stops'] == '0':
            values['avoid_via'] = ''
        if values['change_minutes'] == '0':
            values['change_cost'] = ''
        airports = {}
        if fare_store is not None:
            # The first Wizz flight must leave the connecting airport for another
            # non-UK airport. A cash-only Manchester route cannot start this trip.
            hubs = origin_options(origin for origin, dest in ctx['pairs']
                                  if country_for(dest) != 'United Kingdom' and not endpoint_excluded(dest, scope))
            codes = {airport_code(hub) for hub in hubs}
            airports = {code: name for code, name in airport_labels().items()
                        if code in codes and country_for(code) in ONWARD_COUNTRIES and not endpoint_excluded(code, scope)}
            # A one-way lookup can be for a cash-only airport. Keep it explicitly
            # selected so an unsupported connection cannot broaden to every hub.
            if manchester and values['via'] and values['via'] not in airports:
                from feeder_catalog import fare_airports
                selected = fare_airports().get(values['via'])
                if selected:
                    airports[values['via']] = selected
        destinations = sorted({name for pair in ctx['pairs'] for name in pair
                               if country_for(name) != 'United Kingdom' and not endpoint_excluded(name, scope)})
        countries = sorted({country_for(name) for name in destinations} - {'Other / unmapped', ''})
        if manchester and values['country'] in ONWARD_COUNTRIES and values['country'] not in countries:
            countries = sorted(countries + [values['country']])
        if discover:
            values['leave_after'] = request.form.get('start_date', '') + 'T00:00'
            try:
                days = int(request.form.get('days', '4'))
                if not 1 <= days <= 4:
                    raise ValueError
                values['leave_until'] = (date.fromisoformat(request.form['start_date']) +
                                         timedelta(days=days - 1)).isoformat()
            except (KeyError, ValueError, OverflowError):
                values['leave_until'] = 'invalid'
        # This is a one-off return from an uncovered search. A normal new visit
        # must still reset the destination and dates.
        if not submitted and request.args.get('destination') in destinations:
            values['destination'] = request.args['destination']
        errors, result, historical = [], None, None
        date_errors = {}
        preferences_saved = None
        window = None
        run = ctx.get('run') or (db.get_pdf_run(ctx['run_id']) if ctx.get('run_id') else None)
        try:
            first, last = (date.fromisoformat(str(run[key])[:10]) for key in ('departure_start', 'departure_end'))
        except (TypeError, ValueError, KeyError):
            first = last = None
        if submitted:
            if not csrf_ok():
                errors.append('Your search form expired. Please submit it again.')
            if manchester:
                if not selected_returns:
                    errors.append('Select at least one UK return airport.')
                if (fare_store is None or values['budget'] not in ('under40', 'all')
                        or (values['via'] and values['via'] not in airports)
                        or (values['flight'] and not re.fullmatch('[a-f0-9]{24}', values['flight']))):
                    errors.append('Check the Manchester flight and fare filters.')
                if values['via'] and values['avoid_via'] and endpoint_matches(values['via'], values['avoid_via']):
                    errors.append('Choose a different connecting airport or remove the airport to avoid.')
                if values['wizz_on']:
                    try:
                        date.fromisoformat(values['wizz_on'])
                    except ValueError:
                        errors.append('Choose a valid first Wizz departure date.')
            elif not selected_origins or not selected_returns:
                errors.append('Select at least one UK departure airport and one UK return airport.')
            if any(name not in options for name in selected_origins + selected_returns):
                errors.append('Choose UK airports from the list.')
            if values['destination'] and values['destination'] not in destinations:
                errors.append('Choose a destination from the list, or Anywhere.')
            if values['country'] and values['country'] not in countries and values['country'] != 'priority':
                errors.append('Choose a country from the list.')
            elif values['country'] and values['destination'] in destinations and values['nearby_km'] == '0':
                allowed = DEFAULT_COUNTRIES if values['country'] == 'priority' else [values['country']]
                if country_for(values['destination']) not in allowed:
                    errors.append('The destination is outside the chosen country filter. Choose Any country or change the destination.')
            if values['change_cost']:
                if re.fullmatch(r'[0-9]{1,4}(?:[.][0-9]{1,2})?', values['change_cost']):
                    values['change_cost'] = format(Decimal(values['change_cost']), '.2f')
                else:
                    errors.append('Enter the ground transfer estimate in pounds.')
            if values['sort_by'] == 'fare' and not manchester:
                values['sort_by'] = 'daytime'
            if values['sort_by'] not in ('daytime', 'travel', 'fees', 'fare'):
                errors.append('Choose a sort order from the list.')
            if (values['depart_band'] not in BANDS or values['arrive_band'] not in BANDS
                    or values['overnight_mode'] not in ('', 'hide', 'only')
                    or values['nearby_km'] not in ('0', '50', '100', '150', '200')
                    or values['change_minutes'] not in ('0', '120', '180', '240', '360')
                    or (values['avoid_via'] and values['avoid_via'] not in destinations)):
                errors.append('Choose one of the listed travel filters.')
            if values['change_minutes'] != '0' and values['nearby_km'] == '0':
                errors.append('Choose a nearby airport radius to allow a different airport abroad.')

            def uk_time(field):
                if not values[field]:
                    return None
                try:
                    return local_datetime(values[field], UK_ZONE)
                except (ValueError, TypeError, OverflowError) as exc:
                    date_errors[field] = (str(exc) if str(exc).startswith('Choose an unambiguous')
                                          else 'Enter a valid UK date and time or clear this field.')
                    return None

            now = datetime.now(UK_ZONE)
            earliest, latest = uk_time('leave_after'), uk_time('return_by')
            if latest and latest <= now:
                date_errors['return_by'] = 'Choose a future UK arrival or clear the deadline.'
            elif latest and earliest and latest <= earliest:
                date_errors['return_by'] = 'Choose a UK arrival after your departure or clear the deadline.'
            try:
                until = date.fromisoformat(values['leave_until']) if values['leave_until'] else None
                if until and until < (earliest or now).date():
                    raise ValueError
            except ValueError:
                date_errors['leave_until'] = 'Choose a last departure date on or after the first.'
            nights = STAYS.get(values['min_stay_hours'])
            try:
                settings = {}
                for key, minimum, maximum in [('min_stay_hours', 24, 168), ('min_daytime_hours', 0, 72),
                                              ('max_stops', 0, 2), ('min_transfer_minutes', 120, 600),
                                              ('max_layover_minutes', 0, 2880), ('max_journey_minutes', 0, 5760)]:
                    value = 24 if key == 'min_stay_hours' and nights is not None else int(values[key])
                    if not minimum <= value <= maximum:
                        raise ValueError('Please choose valid stay and journey limits.')
                    settings[key] = value
                if nights == 0 and settings['min_daytime_hours'] > 12:
                    errors.append('A day trip allows up to 12 useful daytime hours. Reduce the minimum or choose an overnight stay.')
                if manchester and settings['min_transfer_minutes'] < 180:
                    values['min_transfer_minutes'] = '180'
                    settings['min_transfer_minutes'] = 180
                if settings['max_layover_minutes'] and settings['max_layover_minutes'] < settings['min_transfer_minutes']:
                    raise ValueError('Maximum layover must be at least the minimum connection time.')
            except (ValueError, TypeError) as exc:
                errors.append(str(exc) if str(exc).startswith(('Please', 'Maximum')) else 'Please enter valid whole-number limits.')
            if search_ready and not errors and not date_errors:
                try:
                    if not manchester and not discover and 'focus' not in request.form:
                        save_trip_preferences(selected_origins, selected_returns, values)
                        preferences_saved = True
                except OSError:
                    # A full disk must not prevent searching existing flights.
                    preferences_saved = False
                if earliest or latest:
                    start = max(now.date(), earliest.date()) if earliest else now.date()
                    finish = latest.date() if latest else max(start, last or start)
                    window = date_coverage(first, last, start, finish)
            connections = None
            ready = search_ready and not date_errors and (not window or window['covered'])
            if manchester and ready and not errors:
                connections = {key: values[key] for key in ('budget', 'via', 'wizz_on', 'flight')}
                try:
                    connections['offers'] = fare_store.list_offers(
                        from_day=now.date().isoformat(), include_past_manual=False)
                except (OSError, sqlite3.Error, ValueError, TypeError):
                    errors.append('Saved Manchester fares are unavailable. Try again shortly.')
            if ready and not errors:
                # Focus is a new local search, so the result cap of the overview never
                # restricts the number of combinations we evaluate for a destination.
                focus = request.form.get('focus', '')
                filters = {k: values[k] for k in ('depart_band', 'arrive_band', 'overnight_mode', 'avoid_via')}
                result = released_short_trips(db, ctx['run_id'], scope, selected_origins, selected_returns,
                    leave_after=earliest, return_by=latest, sort_by=values['sort_by'],
                    destinations=[values['destination']] if values['destination'] else [],
                    country=values['country'], change_cost=values['change_cost'],
                    nights=nights, leave_until=until, grouped=not focus, focus=focus,
                    nearby_km=int(values['nearby_km']), change_minutes=int(values['change_minutes']),
                    manchester=connections, **filters, **settings)
                result['focus'] = focus
                if manchester or focus or values['country'] or nights is not None or until or any(filters.values()) or int(values['nearby_km']):
                    # Old schedule suggestions cannot guarantee these constraints.
                    historical = None
                else:
                    historical = historical_trip_patterns(scope, selected_origins, selected_returns,
                        destinations=[values['destination']] if values['destination'] else [],
                        min_stay_hours=settings['min_stay_hours'], min_daytime_hours=settings['min_daytime_hours'],
                        max_journey_minutes=settings['max_journey_minutes'], leave_after=earliest, return_by=latest)
        coverage = inbound_coverage(db, ctx['run_id'], ctx['pairs'], scope, selected_returns, today=datetime.now(UK_ZONE).date()) if ctx.get('run_id') else None
        country_items = [(c, c) for c in countries]
        if values['country'] == 'priority':
            country_items.insert(0, ('priority', ', '.join(DEFAULT_COUNTRIES)))
        return render_template('short_trips.html', manchester=manchester, fare_airports=airports,
                               has_manchester=fare_store is not None,
                               bands=BANDS, country_items=country_items, airport_items=[(a,a) for a in destinations], window=window, scan_end=last, presets=weekend_presets(), preferences_saved=preferences_saved, coverage=coverage, search_ready=search_ready, scope_ctx=ctx, uk_options=options,
                               selected_origins=selected_origins, selected_returns=selected_returns,
                               destinations=destinations, values=values, errors=errors, date_errors=date_errors,
                               result=result, historical=historical), (400 if errors or date_errors or (submitted and not search_ready) else 200)

    return bp
