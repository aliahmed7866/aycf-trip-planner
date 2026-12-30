"""Explain missed exact-airport connections from the current scan only."""
from datetime import datetime, timedelta

import pytest

from manchester_planner import fare_board


def option(onward, hub='PRG', destination='KUT'):
    return dict(first_departure=onward, hub=hub, destination=destination)


def quote(arrival, options, *, price=22, all_prices=True, **limits):
    start = datetime.fromisoformat(arrival) - timedelta(hours=2)
    day = start.date().isoformat()
    now = start - timedelta(hours=1)
    fare = dict(origin='MAN', destination='PRG', airline='Ryanair', flight_number='FR101',
                price_gbp=price, departure=start.isoformat(), arrival=arrival, observed_at=now.isoformat())
    report = dict(opportunities=options, scan_partial=True, **limits)
    board = fare_board([day], {}, [fare], [], dict(fresh_dates=[day], partial_dates=[]),
                       now=now, report=report, all_prices=all_prices)
    assert not board[0]['trips'] and not board[0]['featured']['fits']
    return board[0]['featured']


def test_missing_transfer_time_and_budget_are_distinct_from_no_flight():
    early = option('2027-01-02T11:30Z')
    row = quote('2027-01-02T09:15Z', [early], price=48, all_prices=False)
    assert row['reason'] == 'Over budget · 45m short'
    assert row['detail'] == 'PRG → KUT departs 02 Jan 12:30. Arrive by 09:30.'
    assert quote('2027-01-02T09:15Z', [early], price=48)['reason'] == '45m short'
    # The last Wizz departure can be earlier than the Manchester arrival.
    missed = quote('2027-01-02T12:00Z', [early])
    assert missed['reason'] == 'Wizz leaves first'
    assert missed['detail'] == row['detail']


def test_explanation_uses_closest_window_and_first_leg_of_a_longer_trip():
    early = option('2027-01-02T11:00Z')
    late = dict(option('2027-01-03T09:10Z'),
                legs=[dict(origin='PRG', destination='BUD'), dict(origin='BUD', destination='KUT')])
    row = quote('2027-01-02T09:00Z', [late, early, late])
    assert row['reason'] == '10m over limit'
    assert row['detail'] == 'PRG → BUD departs 03 Jan 10:10. Arrive no earlier than 02 Jan 10:10.'
    row = quote('2027-01-02T09:00Z', [early, late], min_transfer_minutes=240, max_layover_minutes=720)
    assert row['reason'] == '2h short'
    assert 'Arrive by 08:00.' in row['detail']


def test_midnight_and_daylight_saving_use_elapsed_time_then_airport_local_cutoff():
    row = quote('2027-01-01T22:15Z', [option('2027-01-02T00:00Z')])
    assert row['reason'] == '1h 15m short'
    assert row['detail'] == 'PRG → KUT departs 02 Jan 01:00. Arrive by 01 Jan 22:00.'
    spring = quote('2027-03-28T00:15Z', [option('2027-03-28T04:00+02:00')])
    assert spring['reason'] == '1h 15m short'
    assert spring['detail'] == 'PRG → KUT departs 28 Mar 04:00. Arrive by 00:00.'


@pytest.mark.parametrize('options', [
    [], [option('2027-01-02T10:30Z', hub='BUD')], [option('2027-01-02T10:30Z', destination='MAN')],
    [option('2027-01-02T12:00Z')],  # Exactly three hours. Another rule prevented the match.
    [option('2027-01-03T09:00Z')],  # Exactly 24 hours.
])
def test_empty_mismatched_or_excluded_routes_do_not_imply_a_timing_failure(options):
    row = quote('2027-01-02T09:00Z', options)
    assert row['reason'] == 'No onward match'
    assert not row['detail']
