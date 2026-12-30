from datetime import date
from scan_scope import scan_plan, scan_jobs, default_scope, route_requests, save_scope, load_scope


def scope(**changes):
    return dict(default_scope(), **dict({'origins': ['London Luton'],
        'connection_hubs': ['Rome'], 'excluded_airports': [],
        'destination_mode': 'only', 'destinations': ['Rome'],
        'connection_airports': ['Bilbao'], 'connection_budget': 100}, **changes))


PAIRS = [('Bilbao', 'London'), ('Rome', 'Bilbao'), ('Bilbao', 'Madrid')]


def test_complete_bundles_with_exact_budget_and_no_unrelated_edges():
    s = scope()
    p = scan_plan(PAIRS, s, days=3)
    assert p['connection_coverage']['extra_checks'] == 6
    assert set(p['routes']) == {('Bilbao', 'London'), ('Rome', 'Bilbao')}
    jobs = scan_jobs(p, s, [date(2026, 9, d) for d in (12, 13, 14)])
    assert sum(len(j[6]) for j in jobs) == 6
    assert ('Bilbao', 'Madrid') not in p['routes']
    assert scan_plan(PAIRS, s, days=3) == p  # no mutation accumulating coverage
    s = scope(connection_budget=5)
    p = scan_plan(PAIRS, s, days=3)
    assert not p['routes']
    assert p['connection_coverage']['deferred_bundles'] == 1


def test_no_override_of_country_route_or_disabled_transit():
    for changes in ({'excluded_airports': ['Bilbao']}, {'excluded_airports': ['BIO']},
                    {'excluded_countries': ['Spain']},
                    {'excluded_routes': [['Rome', 'Bilbao']]},
                    {'connection_airports': []}, {'connection_budget': 0}):
        assert not scan_plan(PAIRS, scope(**changes), days=3)['routes']


def test_directed_anchor_required_and_outbound_supported():
    assert not scan_plan([('Rome', 'Bilbao')], scope())['routes']
    pairs = [('London', 'Bilbao'), ('Bilbao', 'Rome')]
    assert set(scan_plan(pairs, scope())['routes']) == set(pairs)


def test_preferences_rank_before_hubs_and_deduplicate():
    s = scope(preferred_destinations=['Budapest'], connection_budget=6)
    p = scan_plan(PAIRS + [('Budapest', 'Bilbao')], s, days=3)
    assert set(p['routes']) == {('Budapest', 'Bilbao'), ('Bilbao', 'London')}
    assert p['connection_coverage']['extra_checks'] == 6


def test_settings_survive_other_scope_saves(tmp_path, monkeypatch):
    monkeypatch.setenv('AYCF_CONFIG_DIR', str(tmp_path))
    save_scope(['London Luton'], 'all', [], connection_airports=['Bilbao'], connection_budget=42)
    save_scope(['Liverpool'], 'all', [])
    assert load_scope()['connection_airports'] == ['Bilbao']
    assert load_scope()['connection_budget'] == 42


def test_connection_form_validates_budget_and_keeps_saved_options():
    import pytest
    from werkzeug.datastructures import MultiDict
    from scan_settings import submitted_exclusions, exclusion_catalog
    catalog = exclusion_catalog([], scope())
    result = submitted_exclusions(MultiDict([
        ('connection_airports', 'Bilbao'), ('connection_budget', '50')]), catalog)
    assert result['connection_airports'] == ['Bilbao']
    assert result['connection_budget'] == 50
    for value in ('101', '-1', 'abc'):
        with pytest.raises(ValueError):
            submitted_exclusions(MultiDict([('connection_budget', value)]), catalog)


def test_prepared_requests_still_obey_new_hard_vetoes_and_disabled_settings():
    s = scope()
    scan_plan(PAIRS, s, days=3)
    assert route_requests('Bilbao', 'London', s)
    for changes in ({'connection_budget': 0}, {'connection_airports': []},
                    {'excluded_airports': ['Bilbao']},
                    {'excluded_countries': ['Spain']},
                    {'excluded_routes': [['BIO', 'LTN']]}):
        assert not route_requests('Bilbao', 'London', dict(s, **changes))


def test_saved_iata_connection_remains_selected_under_readable_alias():
    from scan_settings import exclusion_catalog
    catalog = exclusion_catalog(PAIRS, scope(connection_airports=['BIO']))
    bilbao = next(a for a in catalog['countries']['Spain'] if a['code'] == 'BIO')
    assert bilbao['name'] == 'Bilbao' and bilbao['connection']


def test_web_reuses_only_route_work_and_keeps_fresh_pacing_and_isolated_plans(monkeypatch):
    from unittest.mock import Mock
    import scan_scope
    import wizz_rate_limit

    scan_scope._web_routes.cache_clear()
    expand = Mock(wraps=scan_scope.expand_scan_routes)
    monkeypatch.setattr(scan_scope, 'expand_scan_routes', expand)
    pacing = {'level': 0, 'effective_request_interval': 5}
    monkeypatch.setattr(wizz_rate_limit, 'rate_limit_status', lambda: pacing)
    settings = scope()
    first = scan_plan(PAIRS, settings, days=3, reuse_routes=True)
    first['routes'].clear()
    first['primary_routes'].clear()
    first['connection_coverage']['extra_checks'] = 0
    settings['_connection_requests'].clear()
    pacing['effective_request_interval'] = 60
    second = scan_plan(PAIRS, settings, days=3, reuse_routes=True)
    assert expand.call_count == 1
    assert second['estimated_seconds'] > first['estimated_seconds']
    assert second == scan_plan(PAIRS, scope(), days=3)
    assert settings['_connection_requests']
    assert route_requests('Bilbao', 'London', settings) == [('Bilbao', 'London Luton')]


def test_web_route_cache_tracks_the_entire_effective_scope_and_pdf():
    for pairs, days, changes in [
        (PAIRS, 3, {}),
        (PAIRS, 3, {'excluded_countries': ['Spain']}),
        (PAIRS, 3, {'watch_routes': [('Bilbao', 'Madrid')]}),
        (PAIRS, 3, {'preferred_destinations': ['Madrid']}),
        (PAIRS, 3, {'_route_directory': {'routes': {'BIO': ['MAD']}}}),
        (PAIRS, 3, {'_route_directory': {'routes': {'BIO': ['LTN']}}}),
        (PAIRS, 3, {'connection_budget': 6}),
        (PAIRS, 4, {'connection_budget': 6}),
        (PAIRS[:1], 3, {}),
    ]:
        web, worker = scope(**changes), scope(**changes)
        assert scan_plan(pairs, web, days, reuse_routes=True) == scan_plan(pairs, worker, days)
        assert web == worker
