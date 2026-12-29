# Manchester connections and fare coverage

## On-demand airline comparison on 29 December 2026

[Kiwi.com's public flight search](https://www.kiwi.com/en/pages/mcp/) returned
structured flight offers in GBP without a login or key. Its [October update](https://media.kiwi.com/company-news/from-chat-to-boarding-pass-kiwi-com-expands-ai-native-flight-search/)
describes live pricing and the handoff to Kiwi.com. Treat this as a selection
of agency quotes. The service can change, and the price or seats may change
before checkout.

### What worked in a personal, read-only check

- MAN to BCN on 31 December returned four direct flights across easyJet,
  Vueling and Ryanair. The four-day search covering 29 December through
  1 January returned twelve departures, including multiple flights by the
  same airline. A second identical search reused the saved response.
- MAN to BUD from 30 December through 1 January returned six Ryanair
  departures. A separate MAN to LTN query returned an explicit empty list.
- The existing Ryanair feed and Kiwi.com quoted different prices for the same
  BCN flight. AYCF compares the newest Kiwi.com quote with the newest eligible
  observation from its existing sources. The lower current fare leads and a
  second seller remains visible without duplicating a connection.
- No Wizz account, phone database, SerpApi key or paid credit was used.
  The onward joins, rate limits and phone layout use controlled test data.

### Why use a separate lookup

The [Ryanair API documentation](https://services-api.ryanair.com/mcp-server/docs)
describes an exact flight search. The live tool list available to this
client exposed airport and route lookups only, and a search returned
“tool not found”. Keep the existing indicative fare finder. The public Google
Flights reader also stopped at a browser requirement during the BCN check.

[easyJet offers a ChatGPT integration](https://www.easyjet.com/en/news/airline/story/easyjet-chatgpt-flights-package-holidays).
[Vueling's Manchester deals page](https://www.vueling.com/en-gb/flights-from-manchester-to-barcelona)
lists previous prices without the exact flights needed for a transfer.
Neither was used as a source of bookable seats in the planner.

### Local controls

Only an explicit form submission can send a search to Kiwi.com. A search
uses one protocol handshake and one read-only flight query. The phone
allows one in progress, three seconds between starts, a 15-minute cache
and at most 24 searches in a rolling day. These are local limits. Requests
never retry automatically. Rate limits or access refusals pause the source
for six hours. Other failures pause it for five minutes. Existing automatic
jobs, pauses, Wizz requests and SerpApi allowances are unchanged.

Only a one-way, single-segment GBP result for one adult on the requested
airport pair and Manchester departure dates can qualify. Airport timezones
must agree with the flight duration. The extra cash airports do not add
Wizz routes. The manual form recognises VY and LS alongside the previously
supported codes. It also recognises common three-letter flight board codes.
A dated quote is evidence of a price when checked. Check every separate
ticket again before paying.

## Four-day scan follow-up on 24 December 2026

The Termux worker now searches Ryanair across destinations for each of four
Manchester calendar dates and applies the budget locally. A previous batch
could miss the fourth day and required an eligible Wizz path first. At scan
completion the worker uses the newest qualifying observations to match the
current AYCF results. Partial or failed pages preserve earlier observations.
A price increase on the same flight can disqualify an old cheap quote.

An anonymous check from the development environment returned 6, 0, 37 and
41 usable observations respectively for 24–27 December. One of those 84
observations was under £40. These are indicative prices at the time of the
check. A repeat immediately reused the four results without another request.
No user Wizz session, Google account or SerpApi credit was used.

The public Google Flights reader now also runs automatically on gaps in the
saved scan. It groups up to five exact airports per date, rotating airports
before repeats. Manual and automatic reads share the same refusals, cache
and eight-check rolling allowance. Up to six can be automatic. Grouped
parsing, blocked pages and optional SerpApi coverage were tested with fixtures.
Live UK results from Google remain unverified. The Google fallback has a
separate switch and also respects a pause of all free checks.

## Earlier checks on 24 December 2026

- The on-demand reader checks the public Google Flights page for one exact
  airport pair and date. It reads inline JSON without executing scripts. The
  [fli search-page notes](https://github.com/punitarani/fli/blob/main/CLAUDE.md)
  and its [captured public page data](https://github.com/punitarani/fli/blob/main/tests/search/fixtures/search_page_jfk_lhr_nonstop_ds1.html)
  helped verify the layout. The adapter checks the price block for GBP and
  pence, so rounded prices alone cannot create a match. No additional runtime
  dependencies, login cookies, proxies or challenge handling are used.
- On a MAN–BUD request for 27 December the service redirected to Google
  consent. The check stopped. Live UK public-page pricing remains unverified.
  The reader shares a two-hour cache per route and date, one concurrent
  request, eight requests per rolling day and a six-hour pause after refusal.
  Missing or unreadable results preserve existing fares.
- [SerpApi's Google Flights parameters](https://serpapi.com/google-flights-api)
  support multiple arrival airports. The existing key can cover up to five
  useful airports per day query. Each airport is matched separately. A
  partial combined response cannot clear a missing airport's previous quote.
  No account credits were used for validation.
- [Skyscanner's partner criteria](https://www.partners.skyscanner.net/contact/travel-api)
  restrict its API. Its dated links are for manual comparison. Use **Add a
  fare** on a hub to select the date and paste a result into the local form.
- Anonymous Ryanair checks for 26, 27 and 28 December returned valid JSON.
  The original reader recognised seven fares across the three dates before
  applying the new individual price-update timestamps. This is a transport
  and parsing check only. No personal Wizz scan or live connection was verified.
- The page now leads with journeys. Local times, separate ticket prices,
  transfer limits, later Wizz windows and missing fares are shown together.
  Six airport cards are shown per page. Existing stored settings are retained.

## Original research

Checked **29 November 2026**. The requirement remains a Ryanair/easyJet flight
from Manchester for one adult **strictly below £40**, followed by up to two
currently observed AYCF flights to Egypt, Saudi Arabia, Georgia or Armenia.
These are outbound separate-ticket plans; return availability is a separate check.

## Decision

Use **Ryanair's no-key indicative fare feed first**, retain **SerpApi for broader
Ryanair/easyJet results**, and keep manual entry for fares found elsewhere. This
is a source mix: the free Ryanair feed alone cannot cover every flight time or
easyJet. Existing SerpApi credentials, request reservations, automation settings
and observations are preserved. No additional package, account, API key, paid
proxy or hosted scraping service is introduced.

The rebuilt screen leads with automatic free-fare status and complete journeys.
Saved results appear immediately; due Ryanair checks run in the background while
the page is visible and update the results without a full-page reload. Preferences,
provider settings and saved observations are expandable. Results show the cash
fare separately from AYCF fees, each flight's airport-local times, transfer time,
whole-journey duration and overnight transfers. Missing-fare cards explain the
exact hub arrival windows. Country/date filters and price/duration/departure
sorting use saved data; any due free check is a separate CSRF-protected POST.
Page and status GET requests never contact a fare provider.

## Sources examined

| Source | What is available | Decision |
| --- | --- | --- |
| [Ryanair fare finder / ryanair-py](https://github.com/cohaolain/ryanair-py) | Anonymous fare queries with airport codes, dated flight times, flight number, amount and currency; selected cheapest fares rather than all flights | Implement a small independent `requests` adapter. Validate every field and label prices indicative. One day query can cover multiple useful hubs. |
| [ryanair-mcp](https://github.com/adambenhassen/ryanair-mcp) | Unofficial tools for fares, calendars, timetables and airport network; warns endpoints can change or rate-limit | Confirms the public endpoint family is useful, but no MCP server, Go runtime, session priming or user-agent rotation is needed in AYCF. |
| [fast-flights](https://github.com/AWeirdDev/flights) | Open-source Google Flights extraction using encoded queries and website data; optional browser/commercial integrations | Viable experimental alternative, not bundled. It introduces another website-format dependency; retain the existing SerpApi integration for Google coverage. |
| [fli](https://github.com/punitarani/fli) | Open-source Google Flights library/CLI; current transport parses inline page data; documents reduced result sets, unsupported booking-option calls and missing-result cases | Possible future adapter, not a complete guaranteed feed. Its CLI JSON contract is experimental. Not added to the phone's runtime. |
| [easyJet scraper investigation](https://github.com/teatimedev/splitfare/blob/main/docs/easyjet-api.md) | Maintainer reports old endpoints dead and current fare surfaces behind browser challenges | Do not build the default Termux flow around a browser challenge. Use SerpApi or manually checked fares for easyJet. This is a third-party implementation report, not an official API commitment. |
| [SerpApi](https://serpapi.com/pricing) | Free tier advertises 250 searches/month, 50/hour; [Google Flights adapter](https://serpapi.com/google-flights-api) already integrated | Preserve the user's setup and the existing conservative local 8/day, 220/31-day caps. No purchase or upgrade path is invoked. |
| [Skyscanner](https://www.partners.skyscanner.net/contact/travel-api) | Partnership API, restricted to qualifying commercial businesses with substantial traffic | Not a self-service option for this personal Termux app. |

These are availability/engineering findings, not permission to bypass access
controls. The new reader uses one ordinary HTTPS GET per selected day. It follows
no redirects or pagination URLs, performs no retries or challenge solving, and
stops when a source blocks or rate-limits it.

## Live check

On 29 November 2026, the anonymous endpoint
`https://services-api.ryanair.com/farfnd/v4/oneWayFares` returned HTTP 200 JSON for
MAN departures on 30 November, GBP and a £40 upper filter. It included an exact
MAN–ACE flight, both local timestamps, a flight number and a £26.63 GBP fare.
The implemented adapter was then checked separately and successfully parsed one
valid offer. No credentials were supplied and no SerpApi credit was used.

This validates transport and parsing from the development environment at that
moment. It does **not** establish a useful AYCF connection, full flight coverage,
continued access from every network, or a fare available at checkout. The
application still verifies exact airport, dates, currency, flight duration,
freshness and actual connection buffers before showing a priced journey.

## Collection and storage

- Automatic checks query up to four due Manchester departure dates per batch,
  sharing each day's result across hubs and destination filters. Fresh dates,
  dates already being checked and dates in cooldown do not use a batch slot.
  The manual fallback uses the same cache and request allowance.
- The local free-feed limit is **12 requests per rolling 24 hours**, counting
  failures too. Scans reuse the last hour of checks and routine wakes reuse six hours. Ordinary errors
  pause the entire free source for 15 minutes; HTTP 403/429 pauses it for six
  hours. This shared cooldown also covers other dates, tabs and manual checks.
- Request reservations and per-date leases are committed before I/O. Parallel
  workers cannot duplicate the same check. Expired leases can be recovered;
  an older worker cannot overwrite a newer result.
- HTTP cache age is preserved. Quotes are labelled as received observations,
  not live seat guarantees. Unknown schemas, wrong currencies and impossible
  clocks fail safely without clearing previous observations.
- A successful complete empty response replaces only that free source/date's
  previous quotes. Partial pages retain absent observations with their original
  timestamps; no arbitrary next-page URL is fetched. SerpApi and manual entries
  are unaffected.
- Free checks are **automatic by default**. A one-time migration activates them
  when upgrading from the initial default-off release; subsequent explicit pauses
  survive restarts and future initialization. Pause/resume and a manual fallback
  remain available in Manchester connections.
- Background checks reuse the existing Termux supervisor and post-scan hook.
  The visible Manchester page can also request due checks and update results
  without reloading. Both paths share reservations, cache and limits; no new
  daemon, Android schedule or paid service is installed. SerpApi background
  settings remain independent. Android must allow Termux to run; force-stopping
  Termux prevents scheduled checks until it is reopened.
- Status is calculated from saved data and reports cache coverage, checks in
  progress, the latest completion and next eligible check. New dates outside a
  completed batch remain eligible for a later batch. Changes to the onward AYCF
  snapshot and expired quotes refresh the visible journeys even while the
  Ryanair date cache is fresh. Identical journey quotes are deduplicated by
  latest received observation so an older, cheaper quote
  does not take precedence in the displayed shortlist.

The new `free_fare_*` tables are additive in the existing `feeder_quotes.sqlite3`.
Cash observations never enter Wizz's availability cache. The existing six-hour
fare and 24-hour AYCF age limits still apply to matching. City aliases cannot
substitute for exact airports, and ambiguous daylight-saving clocks are rejected.

## Verification

Tests cover live-response-shaped payloads, GBP enforcement, exact dates/airports,
DST, cache timestamps, blocking, failures, partial pages, duplicate reservations,
quota isolation, source-specific replacement, default-on keyless background
checks, one-time upgrade activation, persistent pauses, due-date scheduling,
CSRF, date filtering, sorting, preserved key privacy and mobile browser flows.
Automated regression tests use fixtures and loopback servers, never live airline
accounts. The separate live smoke check above is explicitly distinguished from
fixture coverage.
