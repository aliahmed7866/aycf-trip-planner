# AYCF Live Trip Scanner

## Find a trip with a way home

In **Search**, choose UK departure airports and dates, leave the destination
empty and tap **Anywhere with a return**. The dates bound the outbound search.
**Change search** lets you set a separate UK arrival deadline and return
airports. This reads the current scan. It never starts a new provider search.

**Short trips** defaults to more than 24 hours unless you have saved another
preference. Select a day trip, one night, two nights or three or more nights.
Nights count local dates at the arrival airport. Useful daylight counts
09:00–21:00 after allowing 90 minutes to get out and two hours before flying
back. For shorter stays, adjust the daytime minimum under **Edit limits**.
Each destination gets a lead trip before the display limit. Open alternatives
to search that airport again. A calculation limit or partial scan is flagged.

Choose **Short trips → From Manchester** to start with a paid flight from
MAN, connect to Wizz and fly back on AYCF to one of your selected UK airports.
**Edit airports** changes the connecting airport, return airports and first
flight budget (under £40 or all prices). The search uses current saved fares
and the local Wizz scan. It makes no airline requests. **AYCF only** remains
the default. A Manchester search leaves your usual airport and limit settings
alone.

The paid flight adds one transfer. **Direct only** for AYCF means one Wizz
flight onward and one Wizz flight back. Allowing connections permits up to two
Wizz flights onward and up to three on the return. Transfers require the exact
airport and at least three hours. Leave from the airport where you arrived for
the return. The stay starts at the final destination. Check the UK arrival
airport and allow for travel home. The price in pounds covers the first flight.
The estimated fees in euros cover all pass flights in both directions.

**Edit limits → Flight times and nearby airports** filters UK start and end
times, country, overnight travel and one connection airport to avoid.
A radius expands the selected airports within the scan. Switching airports
abroad is a separate choice and requires a ground time allowance. Check
the actual journey and enter its cost if known. Distances are straight-line
estimates from the bundled [airport coordinates](airport_positions.csv)
([airportsdata licence](airportsdata-LICENSE)). Air connections always stay
at the same airport. No airport pair is inferred from an unknown distance.

Open **Route history → Flight number history and recent sightings**, or
select a flight number on **Flights**, to see first and last observations.
A reused check counts once. Partial scans can miss flights.

**Save and watch** adds a single Android alert for the exact round trip.
Use **Saved trips** to start or remove it. The existing watch check compares
both directions with the latest completed scan. A flight number, airports,
departure and arrival must all match, and each pass flight needs a recent,
complete check in its booking window. Manchester fares must still be fresh
and at or below their saved prices. Manual return fares use the existing
manual fare lifetime. A sent alert stays recorded across restarts. No new
background requests, bookings or notification services are enabled.

## Saved searches and trips

Open **Search → Saved searches** to keep up to eight reusable searches in your
browser. Names, airports, destinations, stops, connection comfort and return
options are remembered. Dates move forward from today when reused; review the
filled form before searching. **Reuse last search** restores your most recent
submitted search. These controls never start a scan automatically.

Use **Save trip** on a route or short trip. For a return search, you can browse
both lists independently or use **Choose outbound** to match return flights.
Matches return between the same two endpoints, allow at least two hours after arrival
and respect the limit of three AYCF flights per day. **Save round trip** keeps
both directions in one plan. **Clear outbound** restores independent browsing.
If you used a flight number to find the outbound, choosing it clears the text
filter so you can see the returns. Clearing that choice restores the text
unless you edited or reset the filters. Short trips uses its own stay limits.

When the requested dates extend past the scan, **Use scanned dates** adjusts
the dates and window while keeping your airports. You can leave later dates
in place and create a watch. Each matched return shows the time at your
destination and estimated AYCF fees for both directions. Estimates use
€9.99 per pass flight per person and exclude bags, transfers and hotels.

In **More → Saved trips**, select two or three cards and use the comparison
button beside your latest selection. Download a text itinerary for offline reading or
an `.ics` file to import tentative flight plans into your calendar. Calendar
export is available only when the app can establish exact airport timezones.
The saved flight details stay in place as booking windows and check ages change.
Confirm seats and fares with the airlines before paying.

The shortlist survives scan refreshes and is stored in `saved-trips.sqlite3`
under `AYCF_STATE_DIR` (normally `~/.local/share/aycf`). It is shared by users of
that AYCF instance and protected by the app's existing access controls. Browser
searches stay in the browser/site address where they were saved. Both have
explicit remove controls; no new paid service, key or dependency is needed.

Read the [research and implementation notes](docs/FREE_TECH_ENHANCEMENTS.md).

## Manchester connections

The **Manchester connections** shortcut on Search can reopen a recently
matched connection. If it says **Onward connection unconfirmed**, the link
opens the advertised first flight's airport and date. The price in pounds
covers the Manchester flight only.

Use **Short trips with a return** to carry the Manchester and Wizz dates,
selected first flight, connecting airport, country, budget and transfer limits
into Short trips. To explore one-way journeys, choose a day and open a
connection. **Flight details and booking links** contains the airline links,
**Save outbound** and a separate route search for other returns.

Open **Find fares via a specific airport** for a new price check.
**Find fares** checks one exact airport for one day or all four
Manchester dates. Type an airport code such as BCN or choose an airport
from the list. **Compare airlines · free** on a connecting airport fills in
the date for you. Results appear in AYCF even with no current Wizz scan.
Use **Clear search** to see all airports again.

The new comparison uses [Kiwi.com flight search](https://www.kiwi.com/en/pages/mcp/)
only when requested. It sends the airports, dates and flight preferences for
one adult in economy. No account, API key, installation or SerpApi credit is
needed. It covers direct flights on Ryanair, easyJet, Vueling, Jet2, Eurowings,
Norwegian, Transavia, Aer Lingus and Pegasus when returned. A listed airport
does not guarantee a route. Only exact airports can form a connection.

Kiwi.com prices come from a travel agent. Check the included bags and the
price at checkout. AYCF keeps one row per departure with the lower current
quote and shows the other source when it has one. A higher price from the
same seller replaces its older price. A partial search can miss flights.
An empty search cannot establish that a flight has sold out.

The default search pairs Manchester flights **under £40 per adult**
with up to two AYCF flights to any known overseas destination in your
current scan. Any exact airport with a suitable Wizz departure can be the
first connection. A second Wizz flight still needs an approved transfer
airport. In **Filters → Final destination**, select an individual country or
the original group of Egypt, Saudi Arabia, Georgia and Armenia. Choose
**All prices** to compare higher fares that meet the same airport and timing
rules. **All prices** also accepts manual quotes at £40 and above. The automated
budget and SerpApi allowance stay the same.
Cards show airport-local times and separate the first flight in pounds from
AYCF fees in euros. Use **Filters** to change the country, travel date,
transfer limits, number of AYCF flights or sorting. If a cheaper quote moves
a journey down the list, its open details stay with the same flights.

**Every current scan covers today and the next three Manchester dates.**
Once Wizz preflight succeeds, Termux starts a separate no-key Ryanair lookup
alongside live scanning. One request per day covers destinations across the
airline's indicative fare finder. It works even if the Wizz scan has yet to
find any onward flights. On completion, partial results or a current scan,
AYCF checks for gaps and rematches all fresh prices. The existing Termux
scheduler can catch up with the page closed. Android must allow Termux to run.

Choose **Leave MAN** or **First Wizz flight** above the date tiles, then tap
a day. **First Wizz flight** uses the local day at the connecting airport
and includes earlier Manchester departures
within your transfer limits. Both dates can also be set separately in
**Filters**. Each page shows up to eight connections. Changing the Manchester
date releases the previous flight selection so you can compare other departures.

Use **Fly via** for the connecting airport. **Filter direct fares only**
searches all saved departures by name, code, airline or flight number.
Open the journeys for a specific departure to narrow the connections too.
For a £40 fare, select **All prices** to include it.

**Save outbound** keeps the quoted fare, AYCF fees, check times and
self-transfer details. New quotes appear separately in Saved trips.
**Search other returns** starts a separate search from the final airport at least
two hours after arrival. The saved outbound does not include a return.

**Plan the journey home** compares direct AYCF returns from that exact airport
with paid flights to Manchester. Set a UK home-by time, onward ground minutes,
an optional paid return cap and other expenses in pounds. Use a manual quote or
request one Kiwi.com check for one foreign airport and local day. This shares
the existing search quota and cooldown. Quotes expire after 15 minutes and
are kept separate from Manchester departures. **Save round trip** keeps the
whole plan and its prices for comparison and export. Check every airline
before buying. No combination protects a self-transfer.

- The first pass for a scan plan each UTC day can refresh a Ryanair date
  after an hour if at least eight checks remain. Restarts, post-scan matching
  and routine checks reuse fresh quotes for six hours and fill missing dates.
  Up to 12 requests per rolling day are shared across the
  phone, including failures. New dates go first. After a failure the source
  waits 15 minutes, or six hours after a refusal or rate limit.
- For missing connections the worker tries public Google Flights pages
  without signing in, up to five airports per date. This can find easyJet
  or another Ryanair flight. Google may show only a consent screen. Checks
  then pause for six hours. A route and date are cached for two hours.
  At most six of the eight daily page checks run automatically.
- **Pause free checks** stops both automatic sources. To disable only the
  Google fallback use **Fare sources → Google Flights**. Pauses survive updates.
  While visible, the page checks due Ryanair dates one at a time, then tries
  eligible gaps through the same Google checks used by Termux. Prices and
  connections appear in place as each date finishes. Opening the page uses
  no SerpApi credit.
- **SerpApi** remains optional. If already configured, a batch can check up
  to four dates every six hours, one request per date with up to five
  airports. It skips matching pairs and prioritises gaps in public page
  coverage. The existing caps are six automatic searches within eight daily
  searches, and 220 per rolling 31 days. SerpApi can be paused independently.

**Check hubs** shows missing connections first, with the local arrival window.
The ranking favours distinct onward destinations, direct options and evidence
of a Manchester route. Previous departure dates from the past 28 days can
guide that ranking but cannot supply a current price. A suggested hub still
needs a matching flight from Manchester. For a missed connection the fare
list shows the time shortfall or excess and the relevant local deadline.

Where available, **Check hubs · free** looks up to five suggested airports
on one Manchester date in a single Google Flights check. It shares the
existing Google allowance and reuses recent checks. Automatic checks favour
the selected day and dates with fewer connections within the same limits.
Ryanair has a separate allowance. These checks do not start a Wizz scan.
Open **Arrival windows and booking links** to check Google or use a dated
Google Flights or Skyscanner link. To save a flight from another page, use **Add a fare** and **Fill in
details**. Pasted text stays in the browser. Review the times, dates, flight
number and price before confirming.

If you have not configured SerpApi, the free Ryanair feed and manual entry still
work. To add SerpApi, put `export AYCF_SERPAPI_KEY='your-own-free-key'` in the
existing `$HOME/.config/aycf/env` (or your `AYCF_CONFIG_DIR` environment file),
then restart AYCF. **Fare sources → SerpApi → Test SerpApi connection** checks the
loaded key and account allowance without spending a flight-search credit or
showing the key. No credential migration or re-entry is needed for existing users.

Missing-fare hub cards show the local arrival window a Manchester flight must
meet, with an external search link and an optional SerpApi check. You can also
save a fare you have checked yourself. The planner keeps provider observations
in `feeder_quotes.sqlite3`, separate from Wizz scan data; it accepts only exact
airport matches and recent observations. Kiwi.com quotes expire after 15 minutes.
AYCF allows up to 24 of these searches per rolling day, including failures,
with one search at a time and a six-hour pause after blocking. The default
age limits for other fares and AYCF records are six and 24 hours respectively.

These are outbound separate-ticket opportunities. Recheck fares and every AYCF
seat before buying. AYCF fees, bags, hotels, ground travel and the return journey
are separate; no protected connection is implied. History guides useful checks
but cannot create availability or guarantee a connection.

See [the updated free-data research and live validation](docs/FREE_FLIGHT_DATA_RESEARCH.md)
for Ryanair's free feed, Google Flights scrapers, easyJet, SerpApi and limitations.

## Scan exclusions

Use **Planner → Choose scan exclusions** to tick countries, cities/airports or
individual airport pairs you do not want scanned. Each exclusion applies in both
directions, including hub legs, automatic priority-region coverage and watched
routes. Airport codes and aliases match the same airport; excluding Gatwick does
not exclude Luton. Country rules apply to the offline mapped airport catalogue;
unknown names remain available under **Other / unmapped** for individual exclusion.

The page previews airport/date request counts and approximate time for the PDF's
actual departure window, without making Wizz requests. If the window is unavailable,
it labels a four-day estimate. Save, or untick and save to re-enable later.
Saved exclusions remain editable if an airport or route disappears from today's
PDF. Existing “All except selected” choices are included in this editor.

Airport aliases share one checkbox. Inherited country and city exclusions are shown
beside affected airports and routes; use **Show excluded places and routes only**
to review them quickly. Unsaved choices survive a failed save, and a stale form
cannot overwrite exclusions saved since that page was opened.

Changes apply to the **next scan**; a running scan keeps its starting settings.
Changing exclusions gives the scan a new cache identity, so resume a scan before
using the updated flight results. Watches pause instead of reporting excluded or
stale coverage. Recommendations filter every leg; Stability hides excluded routes
by default with an option to view their retained history. Preferred destinations
and historical observations are never deleted by exclusion changes.

Both morning workers now queue by departure date, selected/watched priority,
regional priority, then base/hub tier and route name. Preferred hub legs for today
no longer wait behind all future-day base checks. Estimates and workers share the
same concrete airport requests. Settings are stored in the existing local
`scan_scope.json`, alongside origins, hubs and worker count.

A personal Flask scanner for Wizz Air All You Can Fly (AYCF). The normal user-facing search is database-first: shortly after Wizz publishes the official daily AYCF PDF, a scheduled worker checks the configured route/date scope against your authenticated Multipass session and stores the normalized results in SQLite. Interactive searches then build direct, one-stop and two-stop itineraries from that morning cache instead of repeating hundreds of Wizz requests.

## Morning architecture

1. The Termux runtime runs `tiered_morning.py`; the standalone worker is `morning_scan.py`. Both download Wizz's official `https://multipass.wizzair.com/aycf-availability.pdf` directly.
2. `direct_pdf.py` extracts the PDF's `Last run`, departure window and advertised route table.
3. The PDF publication is fingerprinted. If that exact run was already scanned, the worker exits immediately.
4. Both workers share the route plan, exclusions and priorities. Termux uses bounded parallel workers with global throttling; the standalone worker checks sequentially.
5. Both positive results and zero-flight checks are stored in SQLite.
6. The Flask UI uses the completed cache for the selected PDF and scope. Interactive search makes no live Wizz requests.

Wizz's PDF normally identifies a 07:00 CET publication and a four-day departure period. Do not rely only on a single exact cron minute: run the lightweight worker repeatedly around the publication window. Once it sees and completes a new PDF run, later invocations skip automatically.

## Railway setup

Mount a persistent volume at `/data`, then configure:

```bash
FLASK_SECRET_KEY=<random-long-secret>
AYCF_APP_PASSWORD=<password-for-the-personal-web-ui>
AYCF_ADMIN_TOKEN=<random-long-admin-token-used-only-by-login_wizz.py>
AYCF_SESSION_ENCRYPTION_KEY=<fernet-key>
SESSION_COOKIE_SECURE=true
WIZZ_SESSION_FILE=/data/wizz_session.enc
AYCF_CACHE_DIR=/data/aycf-cache
AYCF_DB_PATH=/data/aycf.sqlite3
```

Generate a Fernet key:

```bash
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

### Scheduled worker

Create a separate Railway Cron service from the same repository/branch with command:

```bash
python morning_scan.py
```

Use this UTC cron expression:

```text
*/15 6-8 * * *
```

That invokes the worker every 15 minutes from 06:00 through 08:59 UTC. It is intentionally safe to run repeatedly: once the current PDF publication has `scanned_at` recorded in the database, subsequent runs return without calling Wizz. This also gives the system multiple chances if Wizz publishes late or the first attempt encounters a temporary network problem.

A full sweep can contain thousands of route/date checks. Keep the worker sequential and use a persistent service/runtime that allows a long-running cron execution. If your hosting plan imposes short job timeouts, split the worker into resumable batches before increasing concurrency.

## Database cache

SQLite is used by default because this is a personal single-user tool. The database stores:

- `pdf_runs`: Wizz PDF publication timestamp/window and completion state.
- `scan_runs`: morning job status, counts and errors.
- `route_checks`: proof that a route/date was checked, including zero-flight results.
- `route_flights`: normalized flights returned by Multipass.

For a multi-instance deployment, replace SQLite with Postgres rather than sharing a SQLite file over multiple writers.

## Connect your Wizz account

Run the connector on your own computer. Your password and MFA/CAPTCHA are entered only on Wizz's website.

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

export AYCF_APP_URL="https://your-deployed-app.example"
export AYCF_ADMIN_TOKEN="the-same-admin-token-configured-on-the-server"
python login_wizz.py
```

`login_wizz.py` requires HTTPS for remote deployments. The server validates the resulting authenticated session before encrypting it with Fernet. Your Wizz username/password are never stored by this app unless you explicitly opt into the Termux encrypted credential vault described below.

## Interactive search

Open **Start from** to choose one or more airports from the current scan.
The list includes checked departures outside the UK, reverse routes and
transfer airports. Search by airport name, code or country. A completed
check can have no seats, so selecting an airport does not guarantee a flight.
Choose **Anywhere** to explore from an airport, or leave the start empty and
enter a destination to search all scanned departures. Tap the arrows between
the fields to **Swap airports**. For example, Liverpool → Anywhere becomes
Anywhere → Liverpool. You can swap a typed airport code without pressing
**Add**. Dates and stop settings stay in place. If the scan lacks an airport
in the new direction, the planner explains why and keeps the original search.

Set your travel date and search window. **Stops & return** contains stops,
connection comfort and return search. Choose **Find routes** to search the
saved scan. Open **Your flight scan** for refresh controls and coverage settings.

Use **Browse flights** to see how many saved flights match each date.
Filter by departure, destination or flight number. The same arrows swap the
departure and destination filters before you apply them. An airport code such as
WMI selects Warsaw Modlin specifically. Choose **Plan** to fill in the
airports and day for a direct search. When local times are known,
Flights and Search hide departed flights and flights leaving in under three
hours. Later booking windows and stale checks stay labelled. Search shows
which dates the scan covers and distinguishes missing checks from checks
that found no seats. Always confirm availability in Wizz before booking.

In **Watches**, enter an airport name or code. A flight can trigger an alert
only with a complete check, known airports and times, an observation no more
than 24 hours old and a departure 3 to 72 hours away. Watches retain prior
evidence while a new scan is pending.

Use **Open & recently checked** in Flights or in the route result filters to
focus on these flights. Route filters apply to the loaded journeys and check
every leg. **Watch route** on a flight fills in the airports and date. From
a match in Watches, **View flights** opens the corresponding filtered list.
Overlapping watches for the same airport pair share one alert per date.
Ended watches stay in the list for reuse and no longer influence scan priorities.

On route results, type an airport, code or flight number to narrow the
loaded journeys. **Filters** contains the transfer, duration and stop
options. **Edit search** reopens that search with its dates and airports
even after another search in a separate tab.

Search, Short trips, Flights and Watches stay visible in the navigation.
Open **More → Route history** to explore past departures. In **Recommended trips**,
**Preview trips**
leaves future scans unchanged. **Save scan priorities** applies your chosen
destinations to future scans.

The web UI normally uses the latest morning database snapshot, so searches should make **zero live Wizz requests**. It supports:

- direct routes;
- one-stop and two-stop self-transfer combinations;
- multiple starts/destinations, Anywhere, and destination-only discovery in the full Termux console;
- a separate return start date;
- default 48-hour maximum individual layover and any total journey duration;
- results filters that narrow loaded journeys without rescanning; Reset restores the defaults.

Search requires usable cached flights matching the current scope. Partial scans remain searchable, with a reminder that availability may have changed. Changing exclusions, watches or preferred destinations can require a new scan. Result and path limits still bound discovery; the results page warns when its loaded result limit is reached.

## Optional tuning

```bash
AYCF_PDF_URL=https://multipass.wizzair.com/aycf-availability.pdf
AYCF_REFRESH_SECONDS=21600
AYCF_LIVE_CACHE_SECONDS=300
AYCF_MIN_REQUEST_DELAY=1.0
AYCF_MAX_RESULTS=100
AYCF_MAX_PATHS_PER_DAY=250
```

## Run locally

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

export FLASK_SECRET_KEY="dev-secret"
export AYCF_APP_PASSWORD="dev-web-password"
export AYCF_ADMIN_TOKEN="dev-admin-token"
export AYCF_SESSION_ENCRYPTION_KEY="<generated-fernet-key>"
python app.py
```

To run the morning job manually:

```bash
python morning_scan.py
```

To force rescanning the same PDF while testing:

```bash
AYCF_FORCE_MORNING_SCAN=true python morning_scan.py
```

## Streamlined Termux operation

The Android/Termux deployment is designed to be low-touch and resilient. Normal scans use the encrypted Wizz session and official AYCF PDF route catalogue. When authentication or a captured Wizz availability endpoint expires, the runtime attempts automatic repair before requiring browser attention.

Inbound checks run before equivalent outbound checks within each released date and destination priority. Return routes retain their scan priority while successful checks are reused for the UTC day. The Short trips return-coverage panel separates successful empty checks from unverified checks, by date, before trip-time filters. Malformed availability responses and wallet redirects remain unknown instead of being saved as empty results. Wallet redirects first warm the authenticated session and rediscover the endpoint, then retry once. Session repair requires a validated availability response; a wallet-only response is insufficient. Before a full scan, up to three distinct scoped routes are probed. If none yields validated availability, the app requests a fresh successful browser search through `bash termux/connect-wizz-chrome.sh` and does not start the full workload; persistent route redirects leave checks pending while the scan continues, and the run is reported as partial rather than complete. Login redirects still require authentication recovery. Grouped routes attempt every configured airport and retain successful flight results even when another airport remains unknown. Partial groups remain eligible for retry, and Short trips can use their verified flights with an incomplete-coverage notice. Existing cache rows migrate as complete; this update does not reset the scan identity. Auth preflight validates flight data and uses today for an undated probe; workers inherit the endpoint and cookies recovered by preflight.

Common commands:

```bash
source ~/.config/aycf/env
python termux/runtime.py morning
python termux/runtime.py status
python termux/runtime.py repair
python termux/runtime.py web
```

A convenience wrapper is also available without relying on executable file permissions:

```bash
bash termux/aycf run
bash termux/aycf status
bash termux/aycf repair
bash termux/aycf logs
```

AYCF checks the saved session and repairs a rotated endpoint before renewing expired access from the encrypted vault. Scheduled checks never launch Chrome or restart ADB. Sign-in rejections and verification challenges stop unattended attempts across restarts. To check a saved login, verify a replacement or import an existing Chrome session, open **More → System status → Wizz sign-in**. See [phone recovery](TERMUX.md#if-the-planner-shows-a-sign-in-pause).

All Termux scan entry points share a single-run lock and persistent status. Scheduled, manual, and web-triggered scans cannot overlap; duplicate launches return cleanly instead of spawning more workers. Runtime state is written under `~/.local/share/aycf/`, including `scan-status.json`, `wizz-session-status.json`, the SQLite cache, and logs. See `TERMUX.md` for details.

## Tests

```bash
python -m pip install -r requirements-dev.txt
python -m pytest -q
```

GitHub Actions runs the regression suite on pull requests and pushes to main or deploy/termux. See [the application review](docs/APPLICATION_REVIEW.md) for findings and remaining opportunities.

## Security model

The app stores Wizz browser/session state encrypted with Fernet. The optional Termux unattended-login path may also store Wizz credentials in a separate encrypted credential vault when explicitly configured. The web UI is password protected, login/scan forms use CSRF protection, redirects are restricted to local paths, and sensitive files are written with restrictive permissions. Never commit your Fernet key, app password, admin token, database, encrypted credentials, or encrypted Wizz session.

## Important limitations

- The official PDF itself warns that its information is correct at publication time and availability may change later; the morning database is therefore a fast snapshot, not a booking guarantee.
- Wizz may require CAPTCHA, MFA, passkeys, or another interactive security challenge; automation deliberately stops rather than bypassing those controls.
- The full morning scan is intentionally throttled to reduce rate-limit pressure and can take a substantial amount of time.
- One-stop itineraries are self-transfers; baggage, immigration, delays and missed connections remain your responsibility.
- Journey discovery supports at most two stops and uses only flights in the selected scan cache.
- This project is not affiliated with Wizz Air.

## Install AYCF and the Admin Hub as phone apps

The Termux deployment can now be installed as two standalone Android apps while the existing services continue to run in Termux:

1. Open the AYCF local URL in Chrome and choose **More → Install AYCF** (or Chrome's **Install app / Add to Home screen** menu).
2. Open the Admin Hub local URL and repeat the same step.

No extra install command is required after auto-deploy. The icons are launchers for the existing Flask services; ports, passwords, scan data, service controls and the deploy/termux workflow are unchanged. If a backend is stopped, its installed app shows a short offline message. Start it from the installed Admin Hub, then reopen it. Private pages and live scan responses are not cached.

## Standalone Places

Open **Places** from the Personal Hub. The old My Places page and API are no
longer included in AYCF. Existing `travel-journal.sqlite3` files are preserved;
removing the page does not delete or modify your travel records.

The Hub's Places installer can migrate the old database into the separate app.
For a custom source, run `places migrate --source /path/to/travel-journal.sqlite3`.
Migration is read-only on the source and safe to repeat. Keep your original
backup until you have checked the records in Places.

### Bounded UK connection coverage

In Scan exclusions, nominate **connection airports** and set an extra-check budget
from 0 to 100 (default 100; no extra coverage until airports are selected). Airport, country and route exclusions always take precedence, including for
connection airports. Remove an airport exclusion to allow its connections.
Saved connection selections are retained while excluded, but generate no requests.

Extra candidates require two directed edges in the current PDF: a selected UK
airport to/from the connection airport, and a link to a preferred destination or
configured hub. Preferred destinations rank first, then inbound before outbound.
The planner adds complete candidate pairs, counts concrete airport requests across
the released dates, reuses routes already in the base plan, and defers candidates
that do not fit. The budget counts checks, not HTTP retries or login requests.
The preview and worker log report extra checks and deferred candidates.

This version plans a bounded set across the released window in the same scan;
it does not yet schedule connector checks dynamically after a UK flight response.
Flight times are validated by Short trips, including transfer limits and a stay
longer than 24 hours. Select at least one stop to see connections. Excluded
connection-only airports cannot become the trip's destination.

### Airport route directory and scan progress

AYCF uses your saved Wizz session to refresh directed airport pairs from the Multipass route menu. Open **Airport routes** from Short trips to inspect the snapshot. For a manual refresh, run `bash termux/connect-wizz-chrome.sh` and perform the requested successful Wizz search.

A valid snapshot narrows current-PDF route variants for departure airports with complete, non-empty route-menu rows. For a generic PDF city such as London, departure expansion uses only directory-covered members when at least one selected member is covered. This avoids inventing Stansted routes from a London label. Missing members are unconfirmed, not verified unavailable. Explicitly named departure airports and wholly uncovered cities retain fallback checks. Missing origins and malformed rows do not establish exclusions for explicit airport requests. A successful snapshot is persistent structural data: it remains active regardless of age and failed maintenance refreshes preserve it. A later successful capture replaces it only with validated route-menu data. Return directions are evaluated independently; the directory never proves seat availability or adds unrelated PDF routes. Route mappings and the planning policy participate in scan identity so changed coverage cannot reuse an incompatible completed scan. Each topology has a fingerprint and revision; capturing identical mappings refreshes maintenance metadata without resetting the scan.

The offline airport catalog mirrors the physical departure airports in Wizz's station picker captured on 12 September 2026. City-wide entries labelled **All Airports** are deliberately excluded. A resolved airport removed from that picker is not expanded into scan requests; an unknown PDF label remains eligible so a catalog gap cannot silently discard it. The authenticated directed route snapshot remains the finer source for deciding which pairs exist.

Parallel progress reports processed route/date groups, complete and partial groups, verified and unknown airport checks, and actual HTTP requests separately. A partial group counts as processed, and throughput measures processed groups. Pending messages include route/date context. After a worker has already recovered its wallet session, further wallet redirects remain pending without repeating the identical request immediately; later scans can retry them.

### Wizz rate limits and automatic recovery

An HTTP 429 pauses Wizz work immediately and saves a `rate_limited` status with
the earliest retry time. The first cooldown is at least 15 minutes, or longer
when Wizz supplies a longer `Retry-After`. Further rate-limit episodes increase
the local wait to 30 minutes, one hour and onwards up to six hours; a longer
server deadline is never shortened. Responses from requests already in flight
can extend the deadline without counting as separate retry episodes.

Three workers share a minimum gap of five seconds and a rolling budget of
12 managed attempts per minute across processes and restarts. Repeated 429s
can increase spacing to 10, 20 or 30 seconds. Recovery settings remain in
effect until 24 hours pass without a new 429 and the cooldown ends. Slower
user settings still apply.

Flight checks, session preflight, authentication, retries, the Wizz PDF and
station-map downloads share this budget. Workers wait for a free slot and
recheck the cooldown each second. A local wait does not count as a 429.
Wizz may still throttle traffic because these safeguards are local settings
and Wizz sets its own limits.

System health shows managed attempts over 1 minute, 15 minutes and 24 hours;
the Hub shows the current request budget. Logs and cooldown guidance distinguish
valid numeric/date `Retry-After`, missing/invalid headers, and whether the wait
came from Wizz, our backoff, both, or a retained earlier deadline. The last 20
429 diagnostics are retained in the same SQLite file. Only operation labels,
parsed timing and counters are saved, never URLs, request bodies, credentials,
cookies or raw headers. History starts after this update and excludes browser
traffic. An admission reserved immediately before dispatch counts conservatively
even if another process records a cooldown before the HTTP send. Request history
is pruned to 24 hours on admission; expired rows are always excluded from counts.

To keep the phone on three workers even when an older saved scope selected more,
add `export AYCF_SCAN_WORKERS='3'` to `~/.config/aycf/env` (or the `env` file in
your configured `AYCF_CONFIG_DIR`). It applies when the next scan process starts.
An existing cooldown is retained; no scan cache or rate-limit state reset is
needed to adopt the new recovery spacing after updating. Three workers overlap
response handling; they do not each receive a separate request allowance.

The Hub and System health show the retry time. Scheduled/manual scans, saved
session probes and automatic browser renewal all wait during the cooldown.
Throttling does not mark the saved login as expired. The next eligible supervisor
wake resumes unfinished work, including outside the morning window. Completed
checks and known flights stay in SQLite; cached planning and separate SerpApi
fare checks remain available. Android can delay the next wake.

The shared state is `wizz-rate-limit.sqlite3` in `AYCF_STATE_DIR` (default
`~/.local/share/aycf`). Advanced deployments may set `AYCF_WIZZ_RATE_LIMIT_PATH`;
every AYCF process must use the same path. No scheduler reinstallation is needed.
Fixture tests verify recovery without sending live Wizz requests; these waits
cannot guarantee that Wizz will accept the next request.


### Personal Hub and standalone Places on Termux

The phone's integration branch is `deploy/termux`. The Hub provides an Apps launcher at `/` and service controls, custom actions and device summaries at `/manage`. Local loopback access, password overrides and the installed Hub PWA remain supported. `/health` checks the Hub itself without waiting for downstream apps.

Places is a separate app. Its Start action installs the current Places `main`, migrates the existing AYCF journal when present, and starts the service. Merge the Places runtime/migration fixes before using this handoff. Existing AYCF journal data remains available in AYCF; the two journals are not continuously synchronized.

The Hub adds missing default apps while preserving local registry entries and custom actions. If Media Hub or another app already uses port 8084, install Places with a free port (`PLACES_PORT=8094 bash termux/install.sh` from the Places checkout); Places registers the selected port with the Hub.

### Admin Hub app controls and manual updates

Open **System management** to start, stop, restart or update an app. Reloading the dashboard checks status without issuing power commands. Admin Hub checks for shared service names, checkout paths and ports before dispatching a change. A conflict appears on the affected cards. The default Places port is 8094 and saved custom ports take precedence.

Only one Hub operation can change apps at a time. A detached worker holds the app and workspace locks until it finishes checking the result. An overlapping request is declined without changing the second app. Current versions of the AYCF, Media Hub, Sunscape, Pocketwise and Notes automatic updaters also use `~/.local/state/termux-apps/change.lock`. A busy automatic check retries on the next normal cycle. The OS releases the lock when the holder exits. Leave the lock file in place. Each watcher needs to be running the updated code for coordination to apply.

The panel manages AYCF, Sunscape, Pocketwise, Media Hub, Places, Notes, Muso and Akhlaq. Start and Restart verify the launcher and the app's own health endpoint. Stop persists across the built-in recovery and update hooks, and confirms the app is down. The panel stays available when AYCF is off. Switching AYCF off also stops its planner jobs and holds scheduled scans. Notes starts and stops its reminder worker with the web app. Repeated starts of an already-running app reuse the existing instance.

When you switch on Places, Muso or Akhlaq through the panel, the Hub remembers the choice. Hub startup and the periodic Termux job can recover an exited app. Android must allow Termux or its scheduled job to run. **Update while stopped** keeps a switched-off built-in app down. **Pull latest & restart** checks the registered branch and preserves tracked local edits. The Termux branches are `deploy/termux` for AYCF, `master` for Media Hub and `main` for the other six apps. Existing app registrations keep their saved addresses. New Notes installations use port 8086.

**Check for updates** keeps current healthy AYCF and Admin Hub processes running. An Admin-only change leaves the planner running and a planner-only change leaves Admin Hub running. For changes to both, the updater verifies Admin Hub before replacing the planner. An explicit `bash termux/auto-deploy.sh --restart` still requests a restart on an unchanged checkout. If the planner is switched off, it stays off. If installation or startup fails after Git advances, retry the update to finish that revision. The app card identifies the failed step, and **View update log** shows the command output.

Runit-managed apps use supervisor status and explicit service directory paths for their controls, avoiding stale process-name detection. Places uses its installed launcher, which loads its saved configuration. Local authentication and CSRF protection apply to update actions, just as they do to start/stop.

To reconcile the installed apps after updating the Hub, run `bash termux/repair-apps.sh --apply` from the AYCF checkout. Without `--apply`, it prints the proposed dedicated ports. The repair preserves working custom ports, assigns a free port to collisions, synchronizes saved launcher settings and Hub links, updates installed app checkouts using fast-forward only, and verifies each saved On/Off setting. It preserves app data, backs up changed settings, and refuses to overwrite local source edits. A failed app stays listed for attention; inspect `~/.local/share/aycf/logs/repair-<app>.log`. The Hub also blocks Start on conflicting ports and records confirmed power changes in `power-events.jsonl`.

On Termux, the repair installs separate `aycf-web` and `aycf-admin` supervisors, adds an `akhlaq-hub` service, and migrates older Muso background launches to its native supervisor. The planner can stay Off while the Hub remains available. Crashed enabled servers restart while Termux is running; a saved Stop survives recovery, updates, and startup hooks. Android force-stopping Termux still stops every local app; reopen Termux to resume enabled services.

An `aycf-admin` service left by the older main-branch installer is recognized during restart and migrated automatically. Its original launcher is saved as `run.before-hub-migration`; the matching old `aycf` service is backed up and retired so it cannot compete with `aycf-web`. Unrecognized custom launchers are preserved.

### Scan reliability and diagnostics

The home page shows scan progress, time remaining and the app's recent
request count. It reads the local status file while a scan is active. Search
fields stay in place. A new PDF can change the list of available airports,
so reload the planner to pick up a new publication.

The time estimate counts each outstanding airport pair and departure date
once, even when several city routes share it. A verified airport in a partial
group needs no new request. A failed airport remains pending for a later
pass. A full rescan saves its successful preflight check after the local
backup and reset, so the first airport is checked only once.

Automatic Termux scanning stops after one successful scan per UTC calendar day
(the same timezone as the publication window). A manual completion also satisfies
that day's automatic scan. This survives restarts, status changes, expired cache
entries and changes to the PDF or scope; those changes wait for tomorrow unless
you request a manual rerun. Failed, partial or interrupted scans normally retry
outside the morning window. Explicit manual/fresh reruns remain
available after success and can resume after failures or provider cooldowns.

Normal manual and automatic scans reuse successful airport/date checks for the
UTC verification day, including confirmed empty results. Short freshness timers
and the legacy `AYCF_MANUAL_REFRESH_TTL_SECONDS` setting do not override this rule.
An additive SQLite ledger retains each concrete airport check immediately, so a
restart or a partial city-group retry requests only unfinished airports. Existing
complete checks with proven physical coverage seed the ledger without changing
observation timestamps. Current-PDF membership and exclusions still decide which
pairs are eligible; matching verified pairs can be reused after a scope or PDF
change. Yesterday's observations, failed requests and unknown responses cannot
establish today's availability. Old partial rows without per-airport proof must
be verified once; the new ledger preserves successes thereafter.

**Retry stuck checks** backs up the database and clears stale scheduling
records. It keeps today’s incomplete attempts for retry ordering along with
all verification markers and saved flights. During a cooldown
it queues the resume without changing Wizz's deadline. The legacy clear-button
URL also uses this safe behavior. CLI: `python termux/runtime.py pending`.
**Repeat all checks** requires a confirmation checkbox before a full rescan.
Its CLI equivalent is `python termux/runtime.py fresh`. Only this deliberate action
invalidates current/future verification, once, while retaining saved flights and
creating a backup. It does not bypass cooldowns or active scan locks.

When Wizz returns HTTP 500 during a scan, AYCF leaves that airport and date
pending. It avoids repeating the same request immediately. A later pass gives
three untouched route groups a chance before each previously attempted group,
where available. Untouched nearer dates precede later retries. For scheduling,
AYCF groups both directions and all dates of the same physical airport pair.
It queues repeat attempts behind unrelated work, rotates between affected routes
and tries untested dates before repeating the most recent failures. Each airport,
direction and date still needs its own check. Saved results remain searchable.

Preflight can try up to three distinct routes. Other 5xx responses keep their
bounded retries. A Wizz backend error with HTTP 400, code `PASS-0000`, key
`wallet.error.generic` and message `cyf.flights.FlightSearchException:` also
leaves the airport pending. A dropped connection, timeout or incomplete
transfer during an airport check also leaves it pending. These interruptions
and server errors share one limit. Three consecutive failures or five in the
last ten live checks pause all workers. Requests already underway can finish.
The scanner never converts unknown availability into a verified empty result.

When at least 95% of route/date groups are verified and at most 20 groups and
20 airport/date checks remain, AYCF normally retries the gaps once. If a
finished partial pass for today's PDF and scope already exists and the same
airport checks remain unresolved after that retry, automatic scanning waits
for the next configured publication window. This also avoids restarting an
entire scan when a small retry would cross midnight UTC. Search stays available.
The planner and System status show the pending routes and the next scan time.
Use **Refresh scan** to try again sooner. An unknown check stays unknown and
the scan remains partial until every group is verified.

On a retry confined to those gaps, repeated HTTP 500 responses still stop the
workers but do not trigger another login. A cached airport in the same city
keeps its original flight observation time and cannot reset the live failure
counter. Provider cooldowns, request rejections and explicit authentication
errors still take precedence.

The retry time shown on the home page and in System status is the earliest
time the supervisor can resume. For service and partial-scan retries, a
scheduled wake up to four minutes early waits for the deadline without
holding the scan lock, then checks the latest status and cooldowns again.
This excludes deferrals to the next publication. Android can still delay
or interrupt a wake. System status
shows the current issue and retry time in UK local time. Open **Diagnostics**
for the last HTTP 429 and individual logs. Only expanded logs refresh.

Three consecutive HTTP 500 checks allow one check of the saved Wizz wallet.
Only explicit rejection of the saved session can lead to a new sign-in on
this path. A healthy or inconclusive response keeps the usual service pause
(15 minutes by default). A verification challenge stops automatic sign-in.
Two other scan attempts ending with HTTP 500 within six hours can also
trigger the existing saved-session diagnostic. Both paths share a limit of
one diagnostic per hour across restarts and respect the normal request
budget, HTTP 418 stops and HTTP 429 cooldowns. Neither launches Chrome or ADB.
Set `AYCF_AUTO_REFRESH_WIZZ_SESSION=false` to disable automatic renewal.

Use **Run scan** to resume unfinished work manually.
**Retry stuck checks** also clears stale retry records without repeating successful checks.
System status shows live airport-based ETA,
completed groups and flight counts. Diagnostic exports include the latest run's
ID, worker revision, start/end state, progress and effective pacing, separately
from the installed revision and historical logs.

When the airport directory is missing or 30 days old, the next scan or scheduled
session check tries to refresh it from the authenticated Wizz wallet. The scan
checks before planning routes, even when no login renewal is due. Changes found
during a session check take effect at the next scan. Automatic maintenance uses
the saved session and the normal request budget. It honours provider stops and
makes at most one extra wallet request per 24 hours after a failed attempt.

If the menu is unavailable, malformed or loses more than 20% of departure
airports or directed routes, AYCF keeps the last good directory. System status
and diagnostics show the age and when another attempt is due. A manual Chrome
capture can confirm a larger change. Normal login and bootstrap responses can
also supply a new directory without an extra request.
