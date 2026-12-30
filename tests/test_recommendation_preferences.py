import os
import stat
from unittest.mock import patch

from recommendation_preferences import load_preferred_destinations, save_preferred_destinations, scan_scope_with_preferences
from stability_blueprint import _destination_preferred, _route_matches_search


def test_preferred_destinations_persist_privately_and_can_be_cleared(tmp_path):
    with patch.dict(os.environ, {"AYCF_CONFIG_DIR": str(tmp_path)}, clear=False):
        saved = save_preferred_destinations(["Cairo", " Cairo ", "Dubai", ""])
        assert saved == ["Cairo", "Dubai"]
        assert load_preferred_destinations() == ["Cairo", "Dubai"]
        mode = stat.S_IMODE((tmp_path / "recommendation_preferences.json").stat().st_mode)
        assert mode == 0o600
        save_preferred_destinations([])
        assert load_preferred_destinations() == []


def test_saved_destinations_are_attached_to_a_scan_scope_copy(tmp_path):
    original = {"origins": ["Liverpool"], "connection_hubs": ["Budapest"]}
    with patch.dict(os.environ, {"AYCF_CONFIG_DIR": str(tmp_path)}, clear=False):
        save_preferred_destinations(["Cairo"])
        with patch("recommendation_preferences.load_active_watch_routes", return_value=[("Baku", "Budapest")]):
            enriched = scan_scope_with_preferences(original)
    assert enriched["preferred_destinations"] == ["Cairo"]
    assert enriched["watch_routes"] == [("Baku", "Budapest")]
    assert "preferred_destinations" not in original
    assert "watch_routes" not in original


def test_route_search_matches_city_and_airport_codes():
    row = {"origin": "London Luton", "destination": "Cairo"}
    assert _route_matches_search(row, "Cairo")
    assert _route_matches_search(row, "LTN")
    assert _route_matches_search(row, "ltn cai")
    assert not _route_matches_search(row, "Liverpool")


def test_preferred_destination_matching_keeps_airports_exact_but_includes_london_summary():
    preferred = {"London Luton", "Cairo"}
    assert _destination_preferred("London Luton", preferred)
    assert _destination_preferred("London", preferred)
    assert _destination_preferred("Cairo", preferred)
    assert not _destination_preferred("London Gatwick", preferred)


def test_history_preview_never_saves_without_explicit_action(monkeypatch):
    from pathlib import Path
    from flask import Flask
    import stability_blueprint as web

    app = Flask(__name__, template_folder=str(Path(__file__).resolve().parents[1] / "templates"))
    app.secret_key = "test"
    app.jinja_env.globals["csrf_token"] = lambda: "valid"
    app.register_blueprint(web.bp)
    app.add_url_rule("/", "index", lambda: "")
    app.add_url_rule("/flights", "all_flights", lambda: "")
    monkeypatch.setattr(web, "_cache", lambda: {"rows": []})
    monkeypatch.setattr(web, "snapshot_latest_run", lambda db: None)
    monkeypatch.setattr(web, "recommendation_destinations", lambda *a: ["Budapest", "Rome"])
    monkeypatch.setattr(web, "recommend_trips", lambda *a, **kw: [])
    save_preferred_destinations(["Rome"])
    client = app.test_client()
    empty = client.get("/stability").get_data(as_text=True)
    assert "No route history yet" in empty and 'href="/flights"' in empty
    assert "Archive days" not in empty and "Historical bootstrap" not in empty
    with client.session_transaction() as session:
        session["csrf_token"] = "valid"

    path = "/stability/recommendations"
    data = {"csrf_token": "valid", "mode": "month", "month": 8, "destination": "Budapest"}
    for submission in [data, dict(data, action="preview")]:
        html = client.post(path, data=submission).get_data(as_text=True)
        assert "Preview · August recommendations" in html
        assert "Final destinations: Budapest" in html
        assert load_preferred_destinations() == ["Rome"]
    client.post(path, data=dict(data, action="save", csrf_token="invalid"))
    assert load_preferred_destinations() == ["Rome"]
    saved = client.post(path, data=dict(data, action="save"), follow_redirects=True)
    assert "Scan priorities · Budapest" in saved.get_data(as_text=True)
    assert load_preferred_destinations() == ["Budapest"]
