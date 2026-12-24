# AYCF Termux deployment

This deployment is designed to run unattended on Android/Termux using the `deploy/termux` branch.

## Normal operation

Direct runtime commands load the private environment automatically. To expose it to other shell commands:

```bash
source ~/.config/aycf/env
```

Then use the unified runtime commands:

```bash
python termux/runtime.py morning   # normal scheduled/manual scan
python termux/runtime.py status    # current scan + Wizz session state
python termux/runtime.py repair    # check saved access once, then resume pending work
python termux/runtime.py browser   # import an already signed-in Chrome session
python termux/runtime.py web       # launch the local web UI
```

A forced manual refresh scan is still available with:

```bash
AYCF_FORCE_MORNING_SCAN=true python termux/runtime.py morning
```

The scan process now owns a single-run file lock. Repeated web clicks, scheduled launches, and manual launches cannot create overlapping scans; duplicates return `already_running` and exit cleanly.

## Wizz authentication lifecycle

The scanner is intentionally browser-independent during normal operation.

1. A normal scan uses the encrypted saved Wizz session.
2. If the saved availability endpoint has rotated, the scanner first tries to rediscover it using the saved authenticated session.
3. If authentication has actually expired, `termux/refresh_wizz_direct.py` follows the live Wizz login redirects/forms using the encrypted credential vault and saves a newly validated encrypted cookie session.
4. Scheduled repairs never start ADB or launch Chrome. If Wizz declines the login or requests verification, AYCF pauses unattended sign-in across restarts. Two unconfirmed sign-ins also pause renewal. A network failure keeps the scan pending with increasing delays from 15 minutes to six hours. Android may delay a wake further.
5. A successful repair resumes unfinished work, even outside the morning window. A completed daily scan stays complete. The existing HTTP 418 pause and HTTP 429 cooldown take priority.

### If the planner shows a sign-in pause

Open **More → System status → Wizz sign-in** on the phone. The latest reason and the last successful check are shown separately. Cached flight searches stay available.

- If the account details still work on Wizz, choose **Repair Wizz authentication** once. AYCF checks the encrypted session before attempting a new sign-in.
- If the details changed, use **Change saved Wizz login → Verify and save** on the local phone. The encrypted login is replaced only after a flight access check succeeds. The app never displays the stored password.
- If Wizz requires verification, complete it on the Wizz Multipass page in Android Chrome. Leave the page open and choose **Use signed-in Chrome session**. Only this import needs the paired wireless debugging connection. If setting up a phone with no captured request, use `bash termux/connect-wizz-chrome.sh` for the initial capture.
- If a retry time is shown, let the supervisor retry. A full rescan is unnecessary for sign-in or connectivity problems.

## Persistent status

Runtime status lives under:

```text
~/.local/share/aycf/scan-status.json
~/.local/share/aycf/wizz-session-status.json
~/.local/share/aycf/login-recovery.json
~/.local/share/aycf/supervisor-status.json
```

Typical scan states are:

```text
running
renewing_auth
auth_failed
attention_required
complete
failed
```

Use `python termux/runtime.py status` instead of inspecting these files manually.

## Credentials and encrypted session

Secrets stay outside the repository. The deployment expects:

```text
~/.config/aycf/env
~/.config/aycf/wizz_credentials.enc
```

The saved Wizz browser/session state is encrypted using `AYCF_SESSION_ENCRYPTION_KEY` and the configured `WIZZ_SESSION_FILE` path.

Do not commit environment files, credential vaults, or encrypted session files.

## Local database and logs

Default Termux state paths:

```text
~/.local/share/aycf/aycf.sqlite3
~/.local/share/aycf/logs/morning.log
~/.local/share/aycf/logs/manual-morning.log
```

The scanner uses the current official AYCF PDF catalogue. The Wizz sitemap may be used as reference data but is not allowed to expand the live AYCF scan scope beyond the official PDF.

## Web-triggered scans

The local Flask UI can launch the same `termux/runtime.py morning` path. The same file lock applies, so multiple button presses are safe. Web-triggered and scheduled scans therefore share authentication repair, route scope, database storage, and scan status rather than maintaining separate execution paths.

## Updating the deployment

The live deployment branch is `deploy/termux`:

```bash
cd ~/aycf-trip-planner
git checkout deploy/termux
git pull --ff-only origin deploy/termux
bash termux/finish-full-deployment.sh
```

The handoff launches AYCF and Admin Hub directly and disables the legacy
`aycf`, `aycf-admin`, and `aycf-deploy` runit services. Use
`bash termux/finish-full-deployment.sh` (or `bash termux/aycf restart`) for subsequent restarts too;
`sv restart aycf` does not restart this deployment. The handoff checks the configured planner and Admin Hub health URLs.

Validate proposed changes with isolated test databases before merging. Repository
CI cannot confirm the phone's checked-out commit, Wizz authentication, runtime,
live database readiness, or Android notifications.

## Refinement notes

Both `python termux/runtime.py web` and `bash termux/run-web.sh` launch the full
console. The planner's **System** tab reports AYCF health; the separate Admin Hub
manages the collection of local apps.

The deployment check reads the configured planner/admin ports, verifies both
services, and restarts a missing planner even when the checkout is already current.
Permission-only changes to executable scripts do not block updates; content edits
still do. Deployment and supervisor locks are released automatically when their
process exits. Failed scan results now return a nonzero exit to the scheduler.

See [the application review](docs/APPLICATION_REVIEW.md) for the remaining scan-time,
settings and backup opportunities.
