import hmac
from datetime import date

from flask import Blueprint, flash, redirect, render_template, request, session, url_for

from airport_catalog import PDF_AIRPORT_GROUPS, airport_code
from cache_db import ScanCacheDB
from watch_service import (
    WatchInputError,
    add_watch,
    check_watches,
    delete_watch,
    list_watches,
    notification_status,
    recent_matches,
    send_test_notification,
    set_watch_enabled,
    watch_city_options,
)


def create_watch_blueprint(scan_db: ScanCacheDB | None = None):
    bp = Blueprint("watches", __name__)
    scan_db = scan_db or ScanCacheDB()

    def csrf_ok() -> bool:
        expected = session.get("csrf_token", "")
        supplied = request.form.get("csrf_token", "")
        return bool(expected and supplied and hmac.compare_digest(expected, supplied))

    def require_csrf():
        if not csrf_ok():
            flash("That form expired. Please try again.", "warning")
            return False
        return True

    def render_watches(values, error=None):
        # Re-display only travel choices, never a token or an arbitrary form key.
        form = {key: values.get(key, '').strip()[:120] for key in
                ('origin', 'destination', 'date_from', 'date_to', 'any_date')}
        cities = [(name, airport_code(name) if name.casefold() not in PDF_AIRPORT_GROUPS else 'All airports')
                  for name in watch_city_options(scan_db)]
        return render_template(
            "watches.html", watches=list_watches(), matches=recent_matches(limit=40),
            form=form, show_form=bool(error or any(form.values())), error=error,
            cities=cities, today=date.today().isoformat(), notification_status=notification_status(),
        )

    @bp.get("/watches")
    def watchlist():
        return render_watches(request.args)

    @bp.post("/watches/add")
    def add():
        if not require_csrf():
            return redirect(url_for("watches.watchlist"))
        origin = request.form.get("origin", "").strip()
        destination = request.form.get("destination", "").strip()
        any_date = request.form.get("any_date") == "1"
        date_from = request.form.get("date_from", "").strip()
        date_to = request.form.get("date_to", "").strip()
        try:
            add_watch(origin, destination, date_from, date_to, any_date=any_date)
        except WatchInputError as exc:
            return render_watches(request.form, exc), 422
        date_label = "any date" if any_date else (date_from if not date_to or date_from == date_to else f"{date_from} → {date_to}")
        flash(f"Watch added: {origin} → {destination} · {date_label}.", "success")
        return redirect(url_for("watches.watchlist"))

    @bp.post("/watches/<int:watch_id>/toggle")
    def toggle(watch_id: int):
        if not require_csrf():
            return redirect(url_for("watches.watchlist"))
        enabled=(request.form.get("enabled") or "0")=="1"
        if set_watch_enabled(watch_id,enabled):
            flash("Watch enabled." if enabled else "Watch paused.","success")
        return redirect(url_for("watches.watchlist"))

    @bp.post("/watches/<int:watch_id>/delete")
    def remove(watch_id: int):
        if not require_csrf():
            return redirect(url_for("watches.watchlist"))
        if delete_watch(watch_id): flash("Watch deleted.","success")
        return redirect(url_for("watches.watchlist"))

    @bp.post("/watches/check")
    def check_now():
        if not require_csrf():
            return redirect(url_for("watches.watchlist"))
        summary=check_watches(scan_db,notify=True)
        failures = int(summary.get("notification_failures") or 0)
        uncovered = int(summary.get("uncovered") or 0)
        message = f"Checked {summary['checked']} watch(es): {summary['new_matches']} new match(es), {summary['notifications']} notification(s), {uncovered} outside current scan coverage, {failures} notification failure(s), {summary['errors']} watch error(s)."
        flash(message, "success" if not failures and not uncovered and not summary["errors"] else "warning")
        return redirect(url_for("watches.watchlist"))

    @bp.post("/watches/test-notification")
    def test_notification():
        if not require_csrf():
            return redirect(url_for("watches.watchlist"))
        sent, detail = send_test_notification()
        flash((f"Notification test passed: {detail}" if sent else f"Notification test failed: {detail}"), "success" if sent else "warning")
        return redirect(url_for("watches.watchlist"))

    return bp
