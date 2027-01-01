"""Authenticated, CSRF-protected local trip shortlist and downloads."""
import json
import sqlite3

from flask import Blueprint, Response, abort, flash, jsonify, redirect, render_template, request, url_for
from trip_notebook import (PAIR_MIN_HOURS, attach_current_fares, pair_routes, calendar_text,
                           itinerary_text, list_trips, remove_trip, save_trip, set_trip_alert,
                           snapshot_for_result, watchable)


def create_notebook_blueprint(csrf_ok, fare_store=None):
    bp = Blueprint('notebook', __name__)
    bp.add_app_template_global(snapshot_for_result, 'trip_snapshot')
    bp.add_app_template_global(watchable, 'trip_watchable')

    @bp.app_context_processor
    def pair_options():
        return {'pair_min_hours': PAIR_MIN_HOURS}

    @bp.after_request
    def private_response(response):
        response.headers['Cache-Control'] = 'no-store'
        response.headers['X-Content-Type-Options'] = 'nosniff'
        return response

    @bp.before_request
    def protect_writes():
        if request.method == 'POST':
            if (request.content_length or 0) > 65536:
                abort(413)
            if not csrf_ok():
                abort(400, description='Your form expired. Reload the page and try again.')

    @bp.get('/saved-trips')
    def page():
        error = None
        try:
            trips = list_trips()
            attach_current_fares(trips, fare_store)
        except (sqlite3.Error, OSError):
            trips = []
            error = 'Saved trips could not be opened. Your flight searches still work; try again shortly.'
        requested = list(dict.fromkeys(request.args.getlist('compare')))[:3]
        compare = [trip for identity in requested for trip in trips if trip['id'] == identity]
        return render_template('saved_trips.html', trips=trips, compare=compare, error=error), (503 if error else 200)

    @bp.post('/saved-trips/<identity>/watch')
    def watch_trip(identity):
        try:
            set_trip_alert(identity, request.form.get('enabled') == '1')
        except (ValueError, sqlite3.Error, OSError):
            flash('Could not update this trip alert.', 'warning')
        return redirect(url_for('notebook.page') + '#trip-' + identity)

    @bp.post('/saved-trips')
    def save():
        try:
            value = json.loads(request.form.get('snapshot', ''))
            if 'paired_outbound' in request.form:
                value = pair_routes(json.loads(request.form['paired_outbound']), value)
            watch = request.form.get('watch') == '1'
            identity, existed = save_trip(value, watch=True) if watch else save_trip(value)
        except (ValueError, TypeError) as exc:
            if request.accept_mimetypes.best == 'application/json':
                return jsonify(error=str(exc)), 400
            flash('Could not save this trip. ' + str(exc), 'warning')
            return redirect(url_for('notebook.page'))
        except (sqlite3.Error, OSError):
            if request.accept_mimetypes.best == 'application/json':
                return jsonify(error='Could not save this trip. Check free space and try again.'), 503
            flash('Could not save this trip. Check free space and try again.', 'warning')
            return redirect(url_for('notebook.page'))
        message = 'Saved trip updated.' if existed else 'Trip saved to your shortlist.'
        if watch:
            message += ' Watching the whole trip on this device.'
        if request.accept_mimetypes.best == 'application/json':
            return jsonify(id=identity, message=message, url=url_for('notebook.page'))
        flash(message, 'success')
        return redirect(url_for('notebook.page') + '#trip-' + identity)

    @bp.post('/saved-trips/<identity>/remove')
    def remove(identity):
        try:
            remove_trip(identity)
            flash('Trip removed from your shortlist.', 'success')
        except (sqlite3.Error, OSError):
            flash('Could not remove the trip. Try again shortly.', 'warning')
        return redirect(url_for('notebook.page'))

    @bp.get('/saved-trips/<identity>/download.<kind>')
    def download(identity, kind):
        if kind not in {'txt', 'ics'}:
            abort(404)
        try:
            trip = next((item for item in list_trips() if item['id'] == identity), None)
        except (sqlite3.Error, OSError):
            abort(503)
        if trip is None:
            abort(404)
        try:
            text = calendar_text(trip) if kind == 'ics' else itinerary_text(trip)
        except ValueError as exc:
            abort(400, description=str(exc))
        return Response(text, mimetype='text/calendar' if kind == 'ics' else 'text/plain',
                        headers={'Content-Disposition': f'attachment; filename="AYCF-trip-{trip["id"]}.{kind}"'})

    return bp
