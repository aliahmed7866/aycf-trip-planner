"""Renew the Wizz Multipass session without Android Chrome/CDP.

This follows Wizz's real HTTP login redirects and HTML forms dynamically using
stored encrypted credentials. It deliberately stops for CAPTCHA/MFA/passkey or
other interactive security challenges rather than attempting to bypass them.
"""

from __future__ import annotations

import html
import json
import os
import re
import sys
import time
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import urljoin, urlsplit

import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from credential_vault import CredentialVault  # noqa: E402
from session_vault import SessionVault  # noqa: E402
from termux.refresh_wizz_from_chrome import (  # noqa: E402
    CONFIG_DIR,
    PRIVATE_PAGE,
    RUNTIME_FILE,
    _status,
    _validate_candidate,
    _try_saved_session,
    _verified_state,
    SessionCheckUnavailable,
    _auth_request,
    _rate_limited,
)
from wizz_rate_limit import WizzRateLimited, check_cooldown
from scanner import WizzAYCFClient, WizzRequestRejected

CHALLENGE_RE = re.compile(
    r"captcha|verify you are human|security check|verification code|one[- ]time|"
    r"passkey|two[- ]factor|multi[- ]factor|authenticator|enter (?:your |the )?(?:security )?code",
    re.I,
)
AUTH_ERROR_RE = re.compile(
    r"\b(?:incorrect|invalid|wrong) (?:password|user ?name|e-?mail(?: address)?|credentials)\b|"
    r"\b(?:password|user ?name|e-?mail(?: address)?|credentials) (?:is |are )?(?:incorrect|invalid|wrong)\b|"
    r"\b(?:invalid login credentials|account (?:is |has been )?(?:temporarily )?(?:locked|disabled)|"
    r"too many (?:failed |login |sign-in )?attempts)\b",
    re.I,
)


class LoginFormParser(HTMLParser):
    def __init__(self):
        super().__init__()
        self.forms: list[dict] = []
        self.current: dict | None = None

    def handle_starttag(self, tag, attrs):
        data = {str(k): str(v or "") for k, v in attrs}
        if tag.lower() == "form":
            self.current = {
                "action": html.unescape(data.get("action", "")),
                "method": data.get("method", "post").lower(),
                "inputs": [],
            }
            self.forms.append(self.current)
        elif tag.lower() == "input" and self.current is not None:
            self.current["inputs"].append(data)

    def handle_endtag(self, tag):
        if tag.lower() == "form":
            self.current = None


class VisibleTextParser(HTMLParser):
    """Extract user-visible page text, excluding scripts/styles/templates."""

    HIDDEN = {"script", "style", "template", "noscript", "svg"}

    def __init__(self):
        super().__init__()
        self.hidden_tags = []
        self.parts: list[str] = []

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag in {'area', 'base', 'br', 'col', 'embed', 'hr', 'img', 'input', 'link',
                   'meta', 'param', 'source', 'track', 'wbr'}:
            return
        style = re.sub(r'\s+', '', attrs.get('style') or '').lower()
        if (tag in self.HIDDEN or 'hidden' in attrs or attrs.get('aria-hidden') == 'true'
                or 'display:none' in style or 'visibility:hidden' in style
                or (self.hidden_tags and tag == self.hidden_tags[-1])):
            self.hidden_tags.append(tag)

    def handle_endtag(self, tag):
        if self.hidden_tags and self.hidden_tags[-1] == tag:
            self.hidden_tags.pop()

    def handle_data(self, data):
        if not self.hidden_tags and str(data or "").strip():
            self.parts.append(str(data))


def _visible_text(value: str) -> str:
    parser = VisibleTextParser()
    try:
        parser.feed(str(value or ""))
        return " ".join(" ".join(parser.parts).split())
    except Exception:
        return ""


def _login_form(response: requests.Response) -> dict | None:
    parser = LoginFormParser()
    try:
        parser.feed(response.text or "")
    except Exception:
        return None
    for form in parser.forms:
        inputs = form.get("inputs") or []
        has_password = any((x.get("type") or "").lower() == "password" for x in inputs)
        if has_password:
            return form
    return None


def _looks_authenticated(response: requests.Response) -> bool:
    url = str(response.url or "").lower()
    text = _visible_text(response.text or "")
    if CHALLENGE_RE.search(text):
        return False
    if "private-page" in urlsplit(url).path and not _login_form(response):
        return response.status_code == 200
    return False


def _field_name(inputs: list[dict], kind: str) -> str | None:
    if kind == "password":
        for item in inputs:
            if (item.get("type") or "").lower() == "password" and item.get("name"):
                return item["name"]
        return None
    candidates = []
    for item in inputs:
        typ = (item.get("type") or "text").lower()
        if typ not in {"email", "text", "username"} or not item.get("name"):
            continue
        haystack = " ".join(
            str(item.get(k) or "") for k in ("name", "id", "placeholder", "autocomplete")
        ).lower()
        score = sum(token in haystack for token in ("email", "user", "login", "identifier"))
        candidates.append((score, item["name"]))
    if not candidates:
        return None
    candidates.sort(reverse=True)
    return candidates[0][1]


def _cookie_state(session: requests.Session) -> dict:
    cookies = []
    for cookie in session.cookies:
        domain = str(cookie.domain or "").lstrip(".").lower()
        if domain != "wizzair.com" and not domain.endswith(".wizzair.com"):
            continue
        item = {
            "name": str(cookie.name),
            "value": str(cookie.value),
            "domain": str(cookie.domain or ".wizzair.com"),
            "path": str(cookie.path or "/"),
            "expires": int(cookie.expires) if cookie.expires else -1,
            "httpOnly": bool(cookie.has_nonstandard_attr("HttpOnly")),
            "secure": bool(cookie.secure),
            "sameSite": "Lax",
        }
        cookies.append(item)
    return {"cookies": cookies, "origins": []}


def _save_runtime(runtime: dict) -> None:
    CONFIG_DIR.mkdir(parents=True, exist_ok=True)
    tmp = RUNTIME_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(runtime, indent=2) + "\n", encoding="utf-8")
    os.chmod(tmp, 0o600)
    tmp.replace(RUNTIME_FILE)
    os.chmod(RUNTIME_FILE, 0o600)


def _trusted_page(url):
    try:
        parsed = urlsplit(url)
        host = parsed.hostname or ''
        return (parsed.scheme == 'https' and parsed.port in (None, 443)
                and parsed.username is None and (host == 'wizzair.com' or host.endswith('.wizzair.com')))
    except ValueError:
        return False


def _wallet_check():
    """Return a stop code, or None only if the saved wallet rejects access.

    After a group of failed airport requests, avoid testing the same flight
    endpoint again. This one paced GET never follows a login redirect.
    """
    try:
        saved = SessionVault().load()
        if not saved or not saved.get("cookies"):
            return 19
        client = WizzAYCFClient(saved)
    except (OSError, RuntimeError, ValueError, TypeError, AttributeError, KeyError):
        return 19
    try:
        response = _auth_request(client.http.get, PRIVATE_PAGE, timeout=25, allow_redirects=False)
    except requests.RequestException:
        return 19
    finally:
        client.http.close()

    code = response.status_code
    if code >= 500 or code == 408:
        return 19
    if CHALLENGE_RE.search(_visible_text(response.text)):
        print('[AYCF] Wallet requires verification. No automatic sign-in attempted.')
        return 12
    if code in (401, 403):
        return None
    if 300 <= code < 400:
        target = urljoin(PRIVATE_PAGE, response.headers.get('Location') or '')
        if _trusted_page(target):
            path = urlsplit(target).path.casefold()
            if any(marker in path for marker in ('/login', '/openid-connect/auth', '/keycloak/')):
                return None
        return 19
    if code == 200 and _login_form(response):
        return None
    return 18 if _looks_authenticated(response) else 19


def _main() -> int:
    saved_first = os.environ.get('AYCF_CHECK_SAVED_FIRST')
    if saved_first == 'wallet':
        if os.environ.get('AYCF_VERIFY_LOGIN') or not RUNTIME_FILE.exists():
            return 19
        stop = _wallet_check()
        if stop is not None:
            return stop
        print('[AYCF] Wizz rejected the saved wallet session. Checking for a saved login.')
    if not os.environ.get('AYCF_VERIFY_LOGIN') and saved_first in {'manual', 'outage'} and RUNTIME_FILE.exists():
        try:
            saved_runtime = json.loads(RUNTIME_FILE.read_text(encoding='utf-8'))
            if not isinstance(saved_runtime, dict):
                return 2
            if _try_saved_session(saved_runtime):
                return 18 if saved_first == 'outage' else 0
        except SessionCheckUnavailable:
            return 20
        except (ValueError, OSError):
            return 2
    verifying = os.environ.get('AYCF_VERIFY_LOGIN') == '1'
    try:
        credentials = CredentialVault()
        if verifying:
            # The local form sends these through an anonymous pipe. Never use
            # arguments, environment variables, temporary files or log text.
            creds = json.loads(sys.stdin.buffer.read(8193))
            if not isinstance(creds, dict) or not all(
                    isinstance(creds.get(k), str) and creds[k] for k in ('username', 'password')):
                return 25
        else:
            creds = credentials.load()
    except (RuntimeError, ValueError, OSError):
        print('[AYCF] Encrypted login unavailable. Stored data was left untouched.')
        return 11
    if not creds:
        print("[AYCF] Direct Wizz renewal unavailable: no encrypted login credentials configured.")
        return 10
    if not RUNTIME_FILE.exists():
        print("[AYCF] Direct Wizz renewal unavailable: no verified runtime template exists.")
        return 2

    try:
        runtime = json.loads(RUNTIME_FILE.read_text(encoding="utf-8"))
    except (ValueError, OSError):
        return 2
    if not isinstance(runtime, dict) or not _trusted_page(runtime.get('availability_url') or ''):
        return 2
    session = requests.Session()
    session.headers.update(
        {
            "User-Agent": (
                "Mozilla/5.0 (Linux; Android 16) AppleWebKit/537.36 "
                "(KHTML, like Gecko) Chrome/140.0 Mobile Safari/537.36"
            ),
            "Accept-Language": "en-GB,en;q=0.9",
        }
    )

    try:
        response = _auth_request(session.get, PRIVATE_PAGE, timeout=30, allow_redirects=True)
    except requests.RequestException:
        print("[AYCF] Could not reach Wizz to check the login.")
        return 20

    if response.status_code >= 500 or response.status_code == 408:
        return 20
    if not _trusted_page(response.url):
        return 13
    if not _looks_authenticated(response):
        text = _visible_text(response.text or "")
        if CHALLENGE_RE.search(text):
            print("[AYCF] Wizz requires an interactive security challenge; Chrome/manual attention is required.")
            return 12
        form = _login_form(response)
        if not form:
            print("[AYCF] Direct Wizz login form was not found.")
            return 13

        inputs = form.get("inputs") or []
        username_name = _field_name(inputs, "username")
        password_name = _field_name(inputs, "password")
        if not username_name or not password_name:
            print("[AYCF] Direct Wizz login form fields could not be identified safely.")
            return 13

        payload = {}
        for item in inputs:
            name = item.get("name")
            typ = (item.get("type") or "").lower()
            if name and typ in {"hidden", "submit"}:
                payload[name] = item.get("value", "")
        payload[username_name] = creds["username"]
        payload[password_name] = creds["password"]
        action = urljoin(response.url, form.get("action") or response.url)

        if form['method'] != 'post' or not _trusted_page(action):
            print('[AYCF] Unsupported login form. No credentials submitted.')
            return 13
        try:
            # A 307/308 redirect must never replay a password. Follow ordinary
            # redirects as GET requests with the same shared request budget.
            response = _auth_request(session.post, action, data=payload, timeout=30, allow_redirects=False)
            if response.status_code in (301, 302, 303):
                target = urljoin(action, response.headers.get('Location', ''))
                if not response.headers.get('Location') or not _trusted_page(target):
                    return 13
                response = _auth_request(session.get, target, timeout=30, allow_redirects=True)
            elif response.status_code in (307, 308):
                return 13
        except requests.RequestException:
            print("[AYCF] Sign-in response interrupted. The saved session is unchanged.")
            return 20

        for check in range(2):
            if response.status_code >= 500 or response.status_code == 408:
                return 20
            if not _trusted_page(response.url):
                return 13
            text = _visible_text(response.text or "")
            if CHALLENGE_RE.search(text):
                print("[AYCF] Wizz requires interactive verification.")
                return 12
            if _looks_authenticated(response):
                break
            if (AUTH_ERROR_RE.search(text) or response.status_code == 401 or
                    (_login_form(response) and re.search(r'\b(?:login|sign[- ]in) failed\b', text, re.I))):
                print("[AYCF] Wizz declined sign-in. Automatic password attempts paused.")
                return 14
            if check or _login_form(response) or response.status_code in (401, 403):
                print("[AYCF] Wizz did not confirm sign-in. Keeping the encrypted login.")
                return 15
            try:
                response = _auth_request(session.get, PRIVATE_PAGE, timeout=30, allow_redirects=True)
            except requests.RequestException:
                return 20

    candidate = _cookie_state(session)
    if not candidate["cookies"]:
        print("[AYCF] Direct Wizz login succeeded but no reusable Wizz cookies were returned.")
        return 16

    try:
        client, preflight = _validate_candidate(candidate, runtime)
    except (WizzRateLimited, WizzRequestRejected):
        raise
    except Exception:
        print("[AYCF] The new Wizz session could not verify flight access.")
        return 17

    SessionVault().save(_verified_state(candidate, client))
    if verifying:
        credentials.save(creds['username'], creds['password'])
    from route_directory import capture_from_html
    capture_from_html(response.text)
    runtime["availability_url"] = client.dynamic_url
    runtime["session_refreshed_at"] = int(time.time())
    runtime["session_refreshed_from"] = "direct-http-login"
    _save_runtime(runtime)
    _status(True, "refreshed_direct", f"Validated {len(candidate['cookies'])} Wizz cookies without Chrome/CDP.")
    print(
        f"[AYCF] Wizz session renewed directly without Chrome/CDP "
        f"({len(candidate['cookies'])} encrypted cookies; {preflight.get('response')})."
    )
    return 0


def main() -> int:
    try:
        check_cooldown()
        return _main()
    except WizzRateLimited as exc:
        return _rate_limited(exc)
    except WizzRequestRejected as exc:
        _status(False, 'request_rejected', str(exc))
        from termux.run_state import write_status
        write_status('request_rejected', str(exc), scan_performed=False, http_status=418)
        print(f'[AYCF] {exc}', flush=True)
        return 5


if __name__ == "__main__":
    raise SystemExit(main())
