# Free technology improvements — 28 November 2026

The goal is to reduce repeated setup and make useful scan results easier to keep,
compare and take away. These additions introduce no paid services, API keys,
provider calls, accounts, subscriptions or Python dependencies.

## Research and decisions

| Finding | Source | Decision for AYCF |
| --- | --- | --- |
| Wizz distinguishes AYCF seat inventory from ordinary tickets; a seat offered in normal booking does not establish pass availability. | [Wizz membership FAQ](https://multipass.wizzair.com/) and [terms, section 6](https://multipass.wizzair.com/aycf-terms-en.pdf) | Use existing AYCF scan results. Label saved trips as snapshots, with a separate Wizz booking check. Do not infer pass seats from a generic flight or cash-fare API. |
| Google Flights presents convenience trade-offs such as duration, stops and airport changes. | [Google Flights help](https://support.google.com/travel/answer/7664728) | Make the app's existing trip evidence comparable: departure, final arrival, flight count, travel time, time at destination and useful daytime. This is a UX inference, not a Google data integration or ranking claim. |
| Web Storage persists small preferences, but access/writes can fail and changes can arrive from other tabs. | [MDN Web Storage guide](https://developer.mozilla.org/en-US/docs/Web/API/Web_Storage_API/Using_the_Web_Storage_API) | Use bounded, versioned browser storage for up to eight saved searches and one last search. Catch unavailable/corrupt storage, validate input, update other tabs, and keep ordinary searching working. |
| SQLite is suited to local application/device storage without a database administrator. | [SQLite appropriate uses](https://sqlite.org/whentouse.html) | Keep up to 100 saved trip snapshots in a small separate SQLite database. Scan refreshes and browser-data clearing do not erase the shortlist. |
| iCalendar represents calendar events independently of a particular calendar service. UTC timestamps avoid floating-time ambiguity; text escaping and byte-based line folding are defined by the standard. | [RFC 5545, sections 3.1, 3.3.5, 3.3.11 and 3.6.1](https://www.rfc-editor.org/rfc/rfc5545.html) | Generate downloadable `.ics` files with Python's standard library. Use resolved airport offsets, UTC instants, stable event IDs, tentative status, escaped text, and 75-octet line folding. |

These sources support the technical choices; they do not establish that any
particular future seat will be available or that a self-transfer is guaranteed.

## Shipped behavior

- **Search → Saved searches:** save a named set of starting airports, destinations,
  date offsets, search window, stops, connection comfort and return options.
  Reuse fills the form for review; it never launches a scan or changes coverage.
  A search saved one day ahead of today remains one day ahead when reused later.
  Missing airports cause a clear message instead of silently widening the query.
  Saving under the same name updates that search. Remove and forget controls are
  explicit. No session tokens, passwords or Wizz credentials are stored here.
- **Save trip:** route results and complete short-trip results can be saved.
  Identical flights update their existing snapshot rather than create duplicates.
  The capacity limit refuses an extra item instead of silently deleting a plan.
- **More → Saved trips:** compare two or three options, inspect flight details,
  download an itinerary, download calendar entries, open Wizz, or remove a plan.
  One-way outbound and return route results remain separate plans; a complete
  short trip keeps all outbound and return legs together.
- **Portable downloads:** `.txt` files can be read without AYCF running. `.ics`
  files contain a tentative event for every flight, not invitations or bookings.
  Calendar import behavior depends on the user's calendar app. The app does not
  log in to a calendar account or create reminders remotely.

Saved plans use `saved-trips.sqlite3` under `AYCF_STATE_DIR` (default
`~/.local/share/aycf`). Browser searches use the key `aycf.saved-searches.v1`,
limited to 32 KiB, eight named entries and up to 16 origins/destinations each.
They are specific to the browser and site address; clearing that site's data
removes them. The shortlist belongs to the AYCF instance and follows its existing
login/access model; it is not a multi-user private-vault feature.

Legacy flights with unknown airports, grouped airports or ambiguous local times
remain saveable as displayed text. Calendar export is withheld for those records
rather than guessing the time zone. Exact clocks use the existing short-trip
conversion, including UK/European daylight-saving transitions. Saved timestamps
include a year, and past plans are labelled explicitly.

## Validation and scope

Automated coverage exercises actual rendered result forms, save/update/remove,
capacity and storage errors, CSRF and app authentication, comparison, itinerary
and calendar responses, UTC conversion, daylight-saving ambiguity, escaping,
UTF-8 line folding, and browser downloads. Responsive browser tests cover
320px, 390px and desktop screens. Saved-search checks cover shifted dates,
multiple airports/destinations, full return options and blocked/corrupt storage.
Tests use fixtures and loopback servers; they do not query airline accounts.

Existing optional cash-fare integrations retain their existing behavior. This
change does not add another provider, scraping service, paid AI feature, hosted
database, push subscription, background worker or Android schedule. It requires
only the existing Termux app update and restart.
