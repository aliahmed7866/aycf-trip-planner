"""Robust station-name -> IATA preparation for AYCF scans."""

import os
import re
import unicodedata
from typing import Iterable

import requests

from wizz_rate_limit import get_metadata

FALLBACK_IATA = {
    "abu dhabi": "AUH", "agadir": "AGA", "alghero": "AHO", "alicante": "ALC",
    "amman": "AMM", "amsterdam": "AMS", "antalya": "AYT", "athens": "ATH",
    "baku": "GYD", "bari": "BRI", "barcelona": "BCN", "basel": "BSL", "batumi": "BUS",
    "belgrade": "BEG", "berlin": "BER", "bilbao": "BIO", "birmingham": "BHX",
    "bodrum": "BJV", "bologna": "BLQ", "bratislava": "BTS", "brno": "BRQ",
    "brussels": "CRL", "brussels charleroi": "CRL", "bucharest": "OTP",
    "bucharest otopeni": "OTP", "budapest": "BUD", "burgas": "BOJ",
    "cairo": "CAI", "catania": "CTA", "chisinau": "RMO", "cluj napoca": "CLJ",
    "cluj-napoca": "CLJ", "cologne": "CGN", "cologne bonn": "CGN",
    "copenhagen": "CPH", "corfu": "CFU", "craiova": "CRA", "dalaman": "DLM",
    "debrecen": "DEB", "dortmund": "DTM", "dubai": "DWC", "dubai world central": "DWC",
    "dubrovnik": "DBV", "eindhoven": "EIN", "faro": "FAO", "frankfurt": "HHN",
    "frankfurt hahn": "HHN", "funchal": "FNC", "gdansk": "GDN", "geneva": "GVA",
    "giza": "SPX", "giza sphinx": "SPX", "sphinx": "SPX", "gothenburg": "GOT",
    "gran canaria": "LPA", "hamburg": "HAM", "helsinki": "HEL",
    "heraklion": "HER", "hurghada": "HRG", "iasi": "IAS", "istanbul": "IST",
    "istanbul sabiha gokcen": "SAW", "izmir": "ADB", "kaunas": "KUN", "katowice": "KTW",
    "krakow": "KRK", "kutaisi": "KUT", "larnaca": "LCA", "leeds bradford": "LBA",
    "leeds/bradford": "LBA", "lisbon": "LIS", "liverpool": "LPL", "ljubljana": "LJU",
    "lodz": "LCJ", "london": "LTN", "london luton": "LTN", "london gatwick": "LGW",
    "london stansted": "STN", "gatwick": "LGW", "luton": "LTN", "stansted": "STN",
    "lyon": "LYS", "madrid": "MAD", "malaga": "AGP", "malmo": "MMX", "malta": "MLA",
    "marrakech": "RAK", "marrakesh": "RAK", "memmingen": "FMM", "milan": "MXP",
    "milan malpensa": "MXP", "munich": "MUC", "naples": "NAP", "nice": "NCE",
    "nuremberg": "NUE", "oslo": "OSL", "oslo torp": "TRF", "palermo": "PMO",
    "paphos": "PFO", "paris": "BVA", "paris beauvais": "BVA", "pisa": "PSA",
    "podgorica": "TGD", "porto": "OPO", "poznan": "POZ", "prague": "PRG",
    "pristina": "PRN", "reykjavik": "KEF", "reykjavik keflavik": "KEF", "rhodes": "RHO",
    "riga": "RIX", "rome": "FCO", "rome fiumicino": "FCO", "rzeszow": "RZE",
    "sarajevo": "SJJ", "satu mare": "SUJ", "seville": "SVQ", "sharm el sheikh": "SSH",
    "sharm el-sheikh": "SSH", "sibiu": "SBZ", "skopje": "SKP", "sofia": "SOF",
    "split": "SPU", "stockholm": "ARN", "stockholm arlanda": "ARN", "suceava": "SCV",
    "tallinn": "TLL", "tbilisi": "TBS", "tenerife": "TFS", "tenerife south": "TFS",
    "thessaloniki": "SKG", "timisoara": "TSR", "tirana": "TIA", "turin": "TRN",
    "valencia": "VLC", "varna": "VAR", "venice": "VCE", "verona": "VRN", "vienna": "VIE",
    "vilnius": "VNO", "warsaw": "WAW", "warsaw chopin": "WAW", "wroclaw": "WRO",
    "yerevan": "EVN", "zagreb": "ZAG", "zakinthos": "ZTH", "zakinthos island": "ZTH",
    "zakynthos": "ZTH", "zakynthos island": "ZTH",
}


def normalize_name(value) -> str:
    text = str(value or "").strip().casefold()
    text = unicodedata.normalize("NFKD", text)
    text = "".join(ch for ch in text if not unicodedata.combining(ch))
    text = text.replace("&", " and ")
    text = re.sub(r"\([^)]*\)", " ", text)
    text = re.sub(r"[^a-z0-9]+", " ", text)
    return re.sub(r"\s+", " ", text).strip()


def _valid_iata(value) -> str | None:
    code = str(value or "").strip().upper()
    return code if len(code) == 3 and code.isalpha() else None


def _install_alias(client, label, iata: str) -> None:
    code = _valid_iata(iata)
    label_text = str(label or "").strip()
    if not code or not label_text:
        return
    client.station_ids.setdefault(label_text.casefold(), code)
    normalized = normalize_name(label_text)
    if normalized:
        client.station_ids.setdefault(normalized, code)
    for separator in ("(", ",", " - ", " – ", " — "):
        if separator in label_text:
            prefix = label_text.split(separator, 1)[0].strip()
            if prefix:
                client.station_ids.setdefault(prefix.casefold(), code)
                norm_prefix = normalize_name(prefix)
                if norm_prefix:
                    client.station_ids.setdefault(norm_prefix, code)


def _normalize_existing(client) -> int:
    from airport_catalog import ALIASES, RAW_ALIASES
    before = len(client.station_ids)
    for label, iata in list(client.station_ids.items()):
        _install_alias(client, label, iata)
    for label, iata in ALIASES.items():
        _install_alias(client, label, iata)
    # Keep qualifiers that distinguish physical airports (Alexandria/HBE,
    # Cairo/SPX); the general normalizer intentionally strips parentheses.
    for label, iata in RAW_ALIASES.items():
        client.station_ids.setdefault(label, iata)
    return len(client.station_ids) - before


def _lookup(client, name: str) -> str | None:
    from airport_catalog import airport_code, CURRENT_WIZZ_IATA
    raw = str(name or "").strip()
    canonical = airport_code(raw)
    if canonical in CURRENT_WIZZ_IATA:
        return canonical
    if len(raw) == 3 and raw.isalpha():
        return raw.upper()
    for key in (raw.casefold(), normalize_name(raw)):
        code = _valid_iata(client.station_ids.get(key))
        if code:
            return code
    return None


def _load_public_wizz_map(client) -> int:
    before = len(client.station_ids)
    session = requests.Session()
    session.headers.update({"User-Agent": os.environ.get("WIZZ_USER_AGENT", "Mozilla/5.0 (Linux; Android 14) AppleWebKit/537.36 Chrome/124 Safari/537.36"), "Accept": "application/json,text/plain,*/*", "Origin": "https://www.wizzair.com", "Referer": "https://www.wizzair.com/"})
    try:
        home = get_metadata(session.get, "https://www.wizzair.com/", operation='stations', timeout=20)
        versions = re.findall(r"be\.wizzair\.com/(\d+\.\d+\.\d+)", home.text) if home.ok else []
    except requests.RequestException:
        versions = []
    candidates = []
    for version in versions[:4] + ["12.2.0"]:
        if version not in candidates:
            candidates.append(version)
    payload = None
    for version in candidates:
        for path in ("Api/asset/MapData", "Api/asset/map"):
            try:
                response = get_metadata(session.get, f"https://be.wizzair.com/{version}/{path}?languageCode=en-gb",
                                        operation='stations', timeout=20)
                if response.status_code != 200:
                    continue
                data = response.json()
                if isinstance(data, dict) and isinstance(data.get("cities"), list):
                    payload = data
                    break
            except (requests.RequestException, ValueError):
                continue
        if payload:
            break
    if payload:
        for city in payload.get("cities") or []:
            if not isinstance(city, dict):
                continue
            iata = _valid_iata(city.get("iata") or city.get("iataCode"))
            if not iata:
                continue
            _install_alias(client, iata, iata)
            for key in ("name", "shortName", "city", "cityName", "airportName", "displayName", "nameWithCountry", "fullName"):
                _install_alias(client, city.get(key), iata)
    return len(client.station_ids) - before


def prepare_required_stations(client, required_names: Iterable[str]) -> dict:
    required = sorted({str(x).strip() for x in required_names if str(x).strip()})
    normalized_added = _normalize_existing(client)
    unresolved = [name for name in required if not _lookup(client, name)]
    public_added = 0
    if unresolved and os.environ.get("AYCF_DISABLE_PUBLIC_STATION_MAP", "false").lower() != "true":
        public_added = _load_public_wizz_map(client)
        unresolved = [name for name in required if not _lookup(client, name)]
    resolved = 0
    for name in required:
        code = _lookup(client, name)
        if code:
            client.station_ids[name.casefold()] = code
            resolved += 1
    return {"required": len(required), "resolved": resolved, "unresolved": unresolved, "normalized_added": normalized_added, "public_added": public_added, "aliases": len(client.station_ids)}
