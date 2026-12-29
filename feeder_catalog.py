"""Validated airlines and additional cash airports, separate from Wizz scan scope."""
from dateutil import tz

from airport_catalog import airport_labels
from short_trips import airport_zone

# Each alias has its own allowed marketing codes. Never infer the airline from
# a substring or let an unrelated flight number through as a codeshare.
AIRLINES = {
    'Ryanair': ('FR', 'RK', 'RR', 'AL', 'OE'),
    'easyJet': ('U2', 'EC', 'DS'),
    'Vueling': ('VY',),
    'Jet2': ('LS',),
    'Eurowings': ('EW',),
    'Norwegian': ('DY', 'D8'),
    'Transavia': ('HV', 'TO'),
    'Aer Lingus': ('EI',),
    'Pegasus': ('PC',),
}
# Common three-letter numbers on airport boards and flight tracker copies.
BOARD_CODES = {'EZY': 'U2', 'RYR': 'FR', 'VLG': 'VY', 'EXS': 'LS'}
BY_CODE = {code: name for name, codes in AIRLINES.items() for code in codes}
PROVIDER_NAMES = {name.casefold(): (name, codes) for name, codes in AIRLINES.items()}
PROVIDER_NAMES.update({
    'ryanair uk': ('Ryanair', ('FR', 'RK')),
    'malta air': ('Ryanair', ('FR', 'AL')),
    'buzz': ('Ryanair', ('FR', 'RR')),
    'lauda europe': ('Ryanair', ('FR', 'OE')),
    'laudamotion': ('Ryanair', ('FR', 'OE')),
    'easy jet': ('easyJet', AIRLINES['easyJet']),
    'easyjet uk': ('easyJet', ('U2',)),
    'easyjet europe': ('easyJet', ('U2', 'EC')),
    'easyjet switzerland': ('easyJet', ('U2', 'DS')),
    'vueling airlines': ('Vueling', ('VY',)),
    'jet2.com': ('Jet2', ('LS',)),
    'norwegian air shuttle': ('Norwegian', ('DY',)),
    'norwegian air sweden': ('Norwegian', ('D8',)),
    'transavia france': ('Transavia', ('TO',)),
    'pegasus airlines': ('Pegasus', ('PC',)),
})

# A flight to CDG cannot stand in for BVA or ORY. These airports may appear in
# cash searches even if they have no entry in the AYCF station picker.
CASH_ONLY = {
    'AMS': ('Amsterdam', 'Europe/Amsterdam'), 'BRU': ('Brussels', 'Europe/Brussels'),
    'CDG': ('Paris Charles de Gaulle', 'Europe/Paris'), 'DUB': ('Dublin', 'Europe/Dublin'),
    'ORK': ('Cork', 'Europe/Dublin'), 'SNN': ('Shannon', 'Europe/Dublin'),
    'NOC': ('Ireland West Knock', 'Europe/Dublin'), 'BFS': ('Belfast International', 'Europe/London'),
    'BHD': ('Belfast City', 'Europe/London'), 'EDI': ('Edinburgh', 'Europe/London'),
    'VIE': ('Vienna', 'Europe/Vienna'), 'SZG': ('Salzburg', 'Europe/Vienna'),
    'INN': ('Innsbruck', 'Europe/Vienna'), 'GVA': ('Geneva', 'Europe/Zurich'),
    'ZRH': ('Zurich', 'Europe/Zurich'), 'DUS': ('Düsseldorf', 'Europe/Berlin'),
    'MUC': ('Munich', 'Europe/Berlin'), 'FRA': ('Frankfurt', 'Europe/Berlin'),
    'GRO': ('Girona', 'Europe/Madrid'), 'REU': ('Reus', 'Europe/Madrid'),
    'EAS': ('San Sebastián', 'Europe/Madrid'), 'MRS': ('Marseille', 'Europe/Paris'),
    'TLS': ('Toulouse', 'Europe/Paris'), 'NTE': ('Nantes', 'Europe/Paris'),
    'LIN': ('Milan Linate', 'Europe/Rome'),
    'SAW': ('Istanbul Sabiha Gökçen', 'Europe/Istanbul'), 'BJV': ('Bodrum', 'Europe/Istanbul'),
    'ADB': ('Izmir', 'Europe/Istanbul'), 'RIX': ('Riga', 'Europe/Riga'),
    'HEL': ('Helsinki', 'Europe/Helsinki'), 'RBA': ('Rabat', 'Africa/Casablanca'),
}


def fare_zone(code):
    return tz.gettz(CASH_ONLY[code][1]) if code in CASH_ONLY else airport_zone(code)


def fare_airports():
    return {**{code: value[0] for code, value in CASH_ONLY.items()}, **airport_labels()}
