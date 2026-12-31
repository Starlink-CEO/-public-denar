#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
============================================================
 PUBLIC DENAR — daily ingestion pipeline (production)
============================================================
Turns North Macedonia's open procurement data into the
feed.json consumed by the Public Denar app.

DATA FLOW (runs once a day via cron):

  1. EXTRACT   ESPP / e-nabavki Open Data module (CSV export)
               + data.gov.mk procurement datasets (CSV/JSON)
  2. ENRICH    Central Registry cross-reference:
               company age, founders, beneficial owners
  3. DETECT    red-flag engine (mirrors the indicator families
               of the official ESPP Red Flags system)
  4. EXPLAIN   Claude writes neutral trilingual summaries
               (MK / SQ / EN) — patterns, never accusations
  5. PUBLISH   feed.json  →  static hosting / CDN
               The app polls this file. That's the whole API.

DEPLOYMENT NOTES
  * ESPP open data: e-nabavki.gov.mk exposes a public
    "Отворени податоци" module with contract search and a
    "Преземи во CSV" (download CSV) export. Capture the export
    URL for signed contracts + notices from the browser's
    network tab once, set it in ESPP_CSV_URL below. Fields vary
    slightly between releases — adjust COLUMN_MAP, nothing else.
  * data.gov.mk mirrors several procurement datasets in CSV/JSON
    and can serve as a fallback source (DATA_GOV_URL).
  * Central Registry (ЦРМ): full firmographics are behind the
    paid distribution service; the beneficial-ownership register
    and the BO data attached to awarded contracts (OGP
    commitment on BO transparency in procurement) are the
    open path. Point REGISTRY_CSV at whichever export you have;
    the enrichment degrades gracefully if fields are missing.
  * LEGAL POSTURE (do not weaken): the pipeline publishes only
    facts already public, computes indicator patterns, and the
    AI prompt hard-forbids accusatory language. Every item
    carries source URLs so every claim is checkable.

  cron:  15 6 * * *  /usr/bin/python3 /opt/public-denar/pipeline.py

  env:   ANTHROPIC_API_KEY   (required for summaries)
         FEED_OUT            (default ./feed.json)
"""

import csv
import io
import json
import os
import re
import sys
import statistics
import urllib.request
from datetime import datetime, timedelta, timezone

# ------------------------------------------------------------
# CONFIG
# ------------------------------------------------------------

ESPP_CSV_URL = os.environ.get("ESPP_CSV_URL", "").strip()
DATA_GOV_URL = os.environ.get("DATA_GOV_URL", "")      # optional fallback
REGISTRY_CSV = os.environ.get("REGISTRY_CSV", "")      # CR / BO export, optional
FEED_OUT = os.environ.get("FEED_OUT", "feed.json")
COMPANY_OUT = os.environ.get("COMPANY_OUT", os.path.join(os.path.dirname(FEED_OUT) or ".", "companies.json"))
ANTHROPIC_API_KEY = os.environ.get("ANTHROPIC_API_KEY", "")
ANTHROPIC_URL = "https://api.anthropic.com/v1/messages"
MODEL = "claude-sonnet-4-6"
AI_MAX_ITEMS = int(os.environ.get("AI_MAX_ITEMS", "0"))  # 0 = deterministic summaries only
LOOKBACK_DAYS = int(os.environ.get("LOOKBACK_DAYS", "0"))

# Map ESPP CSV headers -> canonical field names.
# Left side: canonical. Right side: candidate header substrings
# (Macedonian headers as exported by the module; adjust on first run).
COLUMN_MAP = {
    # Exact English headers from the supplied ESPP export, followed by
    # Macedonian/English variants found in other export versions.
    "notice_id": ["processnumber", "број на постапка", "број на оглас", "broj na oglas", "notice"],
    "authority": ["contractinginstitutionname", "договорен орган", "institution", "орган"],
    "subject": ["subject", "предмет"],
    "procurement_name": ["procurementname", "назив на набавка"],
    "estimated_value": ["estimatedprice", "проценета вредност", "estimated value"],
    "price_without_vat": ["contractpricewithoutvat", "contract price without vat", "вредност без ддв"],
    "contract_price": ["contractprice", "договорена вредност", "contract value", "вредност на договор"],
    "highest_offer": ["highestoffervalue", "highest offer"],
    "lowest_offer": ["lowestoffervalue", "lowest offer"],
    "final_value": ["конечна вредност", "реализирана", "final value"],
    "contractor": ["vendorname", "носител", "добитник", "економски оператор", "winner", "contractor"],
    "vendor_address": ["vendoraddress"],
    "vendor_city": ["vendorcity"],
    "vendor_state": ["vendorstate"],
    "beneficial_owners": ["beneficialowners", "вистински сопственици"],
    "beneficial_owner_stage": ["beneficialownerstages", "статус на вистински сопственици"],
    "bidders": ["numberofoffers", "број на понуди", "понудувачи", "bids", "bidders"],
    "procedure": ["procedurename", "вид на постапка", "postapka", "procedure"],
    "published": ["датум на објав", "published"],
    "deadline": ["краен рок", "рок за поднесување", "deadline"],
    "contract_date": ["contractdate", "датум на склучување", "датум на договор", "contract date", "awarded"],
    "contract_number": ["contractnumber", "број на договор", "contract no"],
    "agreement_start": ["agreementstartdate", "датум на почеток"],
    "agreement_end": ["agreementenddate", "датум на завршување"],
    "duration": ["agreeementdurationmonthsdays", "agreementduration", "duration"],
    "cpv": ["цпв", "cpv"],
    "municipality": ["општина", "место", "municipality", "город", "cicity"],
    "url": ["линк", "url", "врска"],
    "termination": ["contracttermination"],
    "group_procurement": ["groupprocurement"],
    "group_bid": ["groupbid"],
    "vat": ["vat"],
    "dispatch_date": ["dateofdispatchbjn"],
}

# risk weights per indicator (sum capped at 100)
WEIGHTS = {
    "single_bidder": 25,
    "republished_single": 30,  # closed without winner, republished, one bidder
    "repeat_single": 15,    # same purchase bought before, now one bidder
    "new_company": 20,
    "price_above": 25,      # scaled by severity
    "same_owner": 30,
    "short_ad": 15,
    "repeat_winner": 20,
    "annex_increase": 25,   # scaled by severity
    "tailored_specs": 15,   # requires notice-text heuristics
    "negotiated_no_pub": 25,
}

NEW_COMPANY_WEEKS = 26      # younger than ~6 months => flag
SHORT_AD_DAYS = 8           # notice open fewer days => flag
PRICE_DELTA_FLAG = 20       # % above CPV-category median => flag
REPEAT_WINNER_MIN = 6       # wins out of last 10 at same authority


# ------------------------------------------------------------
# 1. EXTRACT
# ------------------------------------------------------------

def http_get(url: str) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": "PublicDenar/1.0"})
    with urllib.request.urlopen(req, timeout=60) as r:
        return r.read()


def normalize_headers(fieldnames):
    """Resolve exact headers first, then fall back to substring aliases."""
    def clean(value):
        return re.sub(r"[^a-z0-9]", "", (value or "").lower())
    headers = list(fieldnames or [])
    cleaned = {h: clean(h) for h in headers}
    resolved = {}
    for canon, candidates in COLUMN_MAP.items():
        aliases = [clean(c) for c in candidates]
        for alias in aliases:
            match = next((h for h in headers if cleaned[h] == alias), None)
            if match:
                resolved[canon] = match
                break
        if canon not in resolved:
            for alias in aliases:
                match = next((h for h in headers if alias and alias in cleaned[h]), None)
                if match:
                    resolved[canon] = match
                    break
    return resolved


def parse_number(s):
    """Parse common Macedonian/European and invariant numeric formats."""
    if s is None:
        return None
    raw = str(s).replace("\\xa0", " ").strip()
    if not raw or raw.lower() in {"null", "none", "n/a", "-", "\\x00"}:
        return None
    raw = re.sub(r"[^0-9,.-]", "", raw)
    if not raw or raw in {"-", ".", ","}:
        return None
    # If both separators exist, the last separator is treated as decimal.
    if "," in raw and "." in raw:
        if raw.rfind(",") > raw.rfind("."):
            raw = raw.replace(".", "").replace(",", ".")
        else:
            raw = raw.replace(",", "")
    elif "," in raw:
        tail = raw.rsplit(",", 1)[-1]
        raw = raw.replace(",", ".") if len(tail) in (1, 2) else raw.replace(",", "")
    try:
        return float(raw)
    except ValueError:
        return None


def parse_date(s):
    if s is None:
        return None
    value = str(s).replace("\\x00", "").strip()
    if not value or value.lower() in {"null", "none", "n/a", "-"}:
        return None
    value = value[:25]
    for fmt in ("%Y-%m-%d", "%Y-%m-%d %H:%M:%S", "%d.%m.%Y",
                "%d.%m.%Y %H:%M", "%m/%d/%Y", "%d/%m/%Y",
                "%Y/%m/%d", "%d-%m-%Y"):
        try:
            return datetime.strptime(value, fmt)
        except (ValueError, TypeError):
            continue
    return None


def decode_csv(raw: bytes) -> str:
    """Handle real-world government exports: UTF-16 or UTF-8 encodings,
    NUL bytes, Windows/Mac line endings — and detect when the 'CSV'
    is actually a webpage (temporary/expired download link)."""
    if raw.startswith(b"\xff\xfe") or raw.startswith(b"\xfe\xff"):
        text = raw.decode("utf-16", errors="replace")
    else:
        text = raw.decode("utf-8-sig", errors="replace")
        if "\x00" in text:  # UTF-16 without BOM, misread as UTF-8
            text = raw.decode("utf-16", errors="replace")
    text = text.replace("\x00", "")
    head = text.lstrip()[:500].lower()
    if head.startswith("<!doctype") or head.startswith("<html") or "<html" in head:
        raise ValueError(
            "The configured data address returned HTML instead of CSV; "
            "the pipeline will try the bundled CSV fallback."
        )
    return text.replace("\r\n", "\n").replace("\r", "\n")


def sniff_delimiter(text: str) -> str:
    """European exports often use ';' instead of ','. Pick whichever
    separator actually appears most in the header line."""
    first_line = text.split("\n", 1)[0]
    counts = {d: first_line.count(d) for d in (";", ",", "\t", "|")}
    best = max(counts, key=counts.get)
    return best if counts[best] > 0 else ","


def fetch_contracts():
    """Load ESPP CSV, preferring configured URL and then bundled CSV."""
    raw = None
    candidates = [ESPP_CSV_URL, DATA_GOV_URL]
    for url in candidates:
        if not url:
            continue
        try:
            raw = http_get(url)
            text = decode_csv(raw)
            print(f"[extract] loaded remote source: {url}")
            break
        except Exception as e:
            raw = None
            text = None
            print(f"[extract] {url} failed: {e}", file=sys.stderr)

    if raw is None:
        local_csv = os.path.join(os.path.dirname(__file__), "data", "Contracts.csv")
        if os.path.isfile(local_csv):
            raw = open(local_csv, "rb").read()
            try:
                text = decode_csv(raw)
                print(f"[extract] using bundled source: {local_csv}")
            except Exception as e:
                sys.exit(f"[extract] bundled CSV is invalid: {e}")
    if text is None:
        sys.exit("[extract] no valid data source reachable and data/Contracts.csv is missing")

    delim = sniff_delimiter(text)
    reader = csv.DictReader(io.StringIO(text), delimiter=delim)
    print(f"[extract] delimiter: '{delim}' · columns found: {reader.fieldnames}")
    cols = normalize_headers(reader.fieldnames)
    required = {"notice_id", "authority", "subject", "contractor"}
    missing = required - set(cols)
    if missing:
        sys.exit("[extract] missing essential columns: " + ", ".join(sorted(missing)))

    cutoff = datetime.now() - timedelta(days=LOOKBACK_DAYS) if LOOKBACK_DAYS > 0 else None
    rows, bad = [], 0
    for r in reader:
        try:
            g = lambda k: (r.get(cols.get(k, "")) or "").replace("\\x00", "").strip()
            contract_date = parse_date(g("contract_date"))
            start_date = parse_date(g("agreement_start"))
            end_date = parse_date(g("agreement_end"))
            dispatch_date = parse_date(g("dispatch_date"))
            if cutoff and contract_date and contract_date < cutoff:
                continue

            contract_price = parse_number(g("contract_price"))
            price_without_vat = parse_number(g("price_without_vat"))
            estimated = parse_number(g("estimated_value"))
            # Prefer signed total contract price; do not substitute an offer
            # maximum or an estimated amount without retaining its own field.
            display_value = contract_price if contract_price is not None else price_without_vat
            if display_value is None:
                display_value = estimated or 0
            offers = parse_number(g("bidders"))
            record_id = g("notice_id") or g("contract_number") or f"ESPP-ROW-{len(rows)+1:06d}"
            rows.append({
                "id": record_id,
                "notice_id": g("notice_id"),
                "contract_number": g("contract_number"),
                "authority": g("authority"),
                "municipality": g("municipality") or g("authority"),
                "subject": g("subject") or g("procurement_name"),
                "procurement_name": g("procurement_name"),
                "value": display_value,
                "estimated_value": estimated,
                "price_without_vat": price_without_vat,
                "contract_price": contract_price,
                "final_value": parse_number(g("final_value")),
                "vat": g("vat"),
                "highest_offer": parse_number(g("highest_offer")),
                "lowest_offer": parse_number(g("lowest_offer")),
                "contractor": g("contractor"),
                "vendor_address": g("vendor_address"),
                "vendor_city": g("vendor_city"),
                "vendor_state": g("vendor_state"),
                "beneficial_owners": g("beneficial_owners").replace("\x00", "").strip(),
                "beneficial_owner_stage": g("beneficial_owner_stage"),
                "bidders": int(offers) if offers is not None and offers >= 0 else None,
                "procedure": g("procedure"),
                "published": parse_date(g("published")),
                "dispatch_date": dispatch_date,
                "deadline": parse_date(g("deadline")),
                "awarded": contract_date,
                "contract_date": contract_date,
                "agreement_start": start_date,
                "agreement_end": end_date,
                "duration": g("duration"),
                "cpv": (g("cpv") or "")[:8],
                "url": g("url"),
                "termination": g("termination"),
                "group_procurement": g("group_procurement"),
                "group_bid": g("group_bid"),
            })
        except Exception as e:
            bad += 1
            print(f"[extract] skipped malformed row: {e}", file=sys.stderr)
    print(f"[extract] {len(rows)} contracts loaded" +
          (f" · {bad} malformed rows skipped" if bad else ""))
    return rows


# ------------------------------------------------------------
# 2. ENRICH — Central Registry / beneficial ownership
# ------------------------------------------------------------

def load_registry():
    """
    Expected columns (any subset): company_name, embs,
    registered_date, founders, beneficial_owner, address.
    Sources: CR distribution export, BO register export, or the
    BO data attached to contract notices per the OGP commitment.
    """
    if not REGISTRY_CSV:
        print("[enrich] no registry export configured — company-age and "
              "ownership flags will be skipped")
        return {}
    try:
        raw = http_get(REGISTRY_CSV) if REGISTRY_CSV.startswith("http") \
            else open(REGISTRY_CSV, "rb").read()
    except Exception as e:
        print(f"[enrich] registry load failed: {e}", file=sys.stderr)
        return {}
    reg = {}
    for r in csv.DictReader(io.StringIO(raw.decode("utf-8-sig", "replace"))):
        name = (r.get("company_name") or "").strip().lower()
        if name:
            reg[name] = {
                "registered": parse_date(r.get("registered_date")),
                "founders": [f.strip().lower() for f in
                             re.split(r"[;,]", r.get("founders") or "") if f.strip()],
                "owner": (r.get("beneficial_owner") or "").strip().lower(),
                "address": (r.get("address") or "").strip().lower(),
            }
    print(f"[enrich] registry entries: {len(reg)}")
    return reg


# ------------------------------------------------------------
# 3. DETECT — red-flag engine
# ------------------------------------------------------------

def category_medians(rows):
    """Median contract value per CPV prefix, for price benchmarking."""
    buckets = {}
    for r in rows:
        if r["value"] > 0:
            buckets.setdefault(r["cpv"][:4] or "none", []).append(r["value"])
    return {k: statistics.median(v) for k, v in buckets.items() if len(v) >= 5}


def winner_history(rows):
    """Count vendor wins across the latest 10 distinct procurement processes.

    The export can contain multiple rows/lots for one ProcessNumber. Those
    rows must not inflate a vendor's repeat-win count.
    """
    by_authority = {}
    for row in rows:
        vendor = (row.get("contractor") or "").strip().casefold()
        tender_id = (row.get("notice_id") or row.get("contract_number") or "").strip()
        if not vendor or not tender_id:
            continue
        authority = row.get("authority", "")
        by_authority.setdefault(authority, {}).setdefault(tender_id, {
            "date": row.get("contract_date") or datetime.min,
            "vendors": set(),
            "rows": [],
        })
        tender = by_authority[authority][tender_id]
        tender["vendors"].add(vendor)
        tender["rows"].append(row)

    counts = {}
    for authority, tender_map in by_authority.items():
        tenders = sorted(tender_map.values(), key=lambda x: x["date"])
        for i, tender in enumerate(tenders):
            recent = tenders[max(0, i - 9):i + 1]
            for row in tender["rows"]:
                vendor = (row.get("contractor") or "").strip().casefold()
                counts[id(row)] = sum(1 for item in recent if vendor in item["vendors"])
    return counts


def repeat_key(row):
    """Same institution + same subject (years ignored) + same CPV code."""
    text = re.sub(r"\b20\d\d\b", " ", (row.get("subject") or "").casefold())
    text = " ".join(re.findall(r"\w+", text))
    who = (row.get("authority") or "").casefold().strip()
    return (who, text, (row.get("cpv") or "")[:8]) if who and text else None


def repeat_history(rows):
    """Map id(row) -> (group number, count of relevant earlier procedures)."""
    groups = {}
    for row in rows:
        key = repeat_key(row)
        if key and row.get("notice_id") and row.get("contract_date"):
            groups.setdefault(key, []).append(row)
    result = {}
    for number, items in enumerate(groups.values(), 1):
        procs = {}
        for r in items:
            procs.setdefault(r["notice_id"], []).append(r)
        if len(procs) < 2:
            continue
        for r in items:
            earlier = 0
            for pid, old in procs.items():
                if pid == r["notice_id"] or max(o["contract_date"] for o in old) >= r["contract_date"]:
                    continue
                competed = any((o.get("bidders") or 0) >= 2 for o in old)
                same = any(o.get("bidders") == 1 and o.get("contractor") == r.get("contractor") for o in old)
                earlier += bool(competed or same)
            result[id(r)] = (number, earlier)
    return result


def load_rounds(path=None):
    """data/Rounds.csv: one line per publication of a tender.
    Returns {process_number: earlier and awarded rounds of the same case}."""
    path = path or os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "Rounds.csv")
    if not os.path.isfile(path):
        return {}
    with open(path, encoding="utf-8-sig", newline="") as f:
        head = f.readline()
        f.seek(0)
        lines = list(csv.DictReader(f, delimiter=";" if ";" in head else ","))
    cases = {}
    for line in lines:
        r = {k: (v or "").strip() for k, v in line.items() if k}
        day = parse_date(r.get("published"))
        if r.get("case_id") and day:
            r["bidders"] = [n.strip() for n in r.get("bidders", "").split("|") if n.strip()]
            r["outcome"] = r.get("outcome", "").lower()
            cases.setdefault(r["case_id"], []).append((day, r))
    result = {}
    for items in cases.values():
        ordered = [r for _, r in sorted(items, key=lambda x: x[0])]
        for i, r in enumerate(ordered):
            earlier = ordered[:i]
            if r["outcome"] == "awarded" and any(e["outcome"] == "cancelled" for e in earlier):
                result[r["process_number"]] = ordered[:i + 1]
    return result


def detect_flags(row, medians, history, registry):
    flags = []
    if row.get("bidders") is not None and row["bidders"] == 1:
        flags.append({"id": "single_bidder"})

    proc = (row.get("procedure") or "").lower()
    # A negotiated procedure alone is not proof that no notice was published.
    no_notice_terms = ("без објавување", "без објавен", "without publication",
                       "without a notice", "no publication")
    if any(term in proc for term in no_notice_terms):
        flags.append({"id": "negotiated_no_pub"})

    if row.get("published") and row.get("deadline"):
        days = (row["deadline"] - row["published"]).days
        if 0 < days < SHORT_AD_DAYS:
            flags.append({"id": "short_ad", "p": days})

    med = medians.get((row.get("cpv") or "")[:4])
    if med and row.get("value", 0) > med:
        delta = round((row["value"] - med) / med * 100)
        if delta >= PRICE_DELTA_FLAG:
            flags.append({"id": "price_above", "p": delta})

    base = row.get("contract_price") or row.get("price_without_vat") or row.get("value")
    final = row.get("final_value")
    if final is not None and base and final > base:
        inc = round((final - base) / base * 100)
        if inc >= 10:
            flags.append({"id": "annex_increase", "p": inc})

    vendor = (row.get("contractor") or "").strip()
    wins = history.get(id(row), 0) if vendor else 0
    if vendor and wins >= REPEAT_WINNER_MIN:
        flags.append({"id": "repeat_winner", "p": wins})

    reg = registry.get(vendor.casefold()) if vendor else None
    if reg and reg["registered"] and row.get("contract_date"):
        weeks = (row["contract_date"] - reg["registered"]).days // 7
        if 0 <= weeks < NEW_COMPANY_WEEKS:
            flags.append({"id": "new_company", "p": weeks})
    return flags


def risk_score(flags):
    """Transparent additive indicator score; never a probability of wrongdoing."""
    score = 0
    for flag in flags:
        weight = WEIGHTS.get(flag["id"], 0)
        if flag["id"] in ("price_above", "annex_increase"):
            weight = min(weight + max(0, (flag.get("p", 0) - 20)) // 5, weight + 10)
        flag["points"] = weight
        score += weight
    return min(score, 100)


def evidence_coverage(row):
    """Share of key evidence fields present; separate from the risk score."""
    keys = ("contract_number", "contract_date", "agreement_start",
            "agreement_end", "contractor", "bidders", "contract_price",
            "procedure", "subject")
    present = sum(1 for key in keys if row.get(key) not in (None, "", 0))
    return round(100 * present / len(keys))


# ------------------------------------------------------------
# 4. EXPLAIN — AI summaries (neutral, trilingual)
# ------------------------------------------------------------

def claude(prompt: str) -> str:
    body = json.dumps({
        "model": MODEL,
        "max_tokens": 2000,
        "messages": [{"role": "user", "content": prompt}],
    }).encode()
    req = urllib.request.Request(
        ANTHROPIC_URL, data=body, method="POST",
        headers={
            "Content-Type": "application/json",
            "x-api-key": ANTHROPIC_API_KEY,
            "anthropic-version": "2023-06-01",
        })
    with urllib.request.urlopen(req, timeout=120) as r:
        data = json.loads(r.read())
    return "".join(b.get("text", "") for b in data.get("content", [])).strip()


def extract_json(txt: str) -> str:
    """Strip code fences and anything outside the outermost {...}."""
    txt = re.sub(r"```(json)?", "", txt).strip()
    start, end = txt.find("{"), txt.rfind("}")
    return txt[start:end + 1] if start >= 0 and end > start else txt


def ai_package(item) -> dict:
    """One call per contract: trilingual subject + trilingual summary.
    If the returned JSON is malformed, ask Claude once to repair it."""
    prompt = (
        "You write for a civic procurement-transparency app in North "
        "Macedonia. From the JSON below produce STRICT JSON only:\n"
        '{"subject":{"mk":"…","sq":"…","en":"…"},'
        '"summary":{"mk":"…","sq":"…","en":"…"}}\n'
        "subject: a short noun phrase naming what was bought.\n"
        "summary: 2–4 sentences per language, plain words, describing the "
        "contract facts and any flagged patterns. HARD RULES: describe "
        "patterns, never intent; no accusations, no words like corruption, "
        "fraud, guilty; state numbers exactly as given; if flags is empty, "
        "say no risk indicators were recorded. Inside the text values NEVER "
        "use the ASCII double-quote character — use „…“ or «…» for any "
        "quotation. Output must start with { and end with }. No markdown, "
        "no preamble, no trailing text.\n\n"
        + json.dumps(item, ensure_ascii=False, default=str)
    )
    txt = extract_json(claude(prompt))
    try:
        return json.loads(txt)
    except json.JSONDecodeError:
        repaired = extract_json(claude(
            "The following text was meant to be valid JSON but is broken "
            "(unescaped quotes or truncation). Return ONLY the corrected, "
            "complete, valid JSON — same content, nothing else:\n\n" + txt
        ))
        return json.loads(repaired)


# ------------------------------------------------------------
# 5. PUBLISH
# ------------------------------------------------------------


def _company_key(name):
    """Conservative name key; no fuzzy company identity merging."""
    import unicodedata
    value = unicodedata.normalize("NFKC", str(name or "")).casefold()
    return re.sub(r"\s+", " ", re.sub(r"[^\w]+", " ", value, flags=re.UNICODE)).strip()


def _owner_names(raw, stage):
    """Return source-disclosed owner names only when the source says the BO data exists."""
    stage_text = str(stage or "").casefold()
    if not raw or "\x00" in str(raw):
        return []
    if "вистински сопственици" not in stage_text:
        return []
    if any(term in stage_text for term in ("пред имплементација", "нема информација", "нема согласност")):
        return []
    values = []
    for part in re.split(r"[,;|]+", str(raw)):
        name = re.sub(r"\s+", " ", part.strip(" \t\r\n,;|"))
        if name and name.casefold() not in {"null", "none", "n/a", "-"}:
            values.append(name)
    # Preserve original spelling while removing exact duplicate names.
    seen, out = set(), []
    for name in values:
        key = _company_key(name)
        if key and key not in seen:
            seen.add(key); out.append(name)
    return out


def build_company_index(feed):
    """Build an evidence-led company directory and exact-name ownership links.

    The source export has no stable company registration identifier. Therefore
    company records are grouped by normalized legal name only, and repeated
    owner names are described as name matches, not verified identity matches.
    """
    companies = {}
    owner_companies = {}
    for item in feed:
        name = str(item.get("contractor") or "").strip()
        key = _company_key(name)
        if not key:
            continue
        company = companies.setdefault(key, {
            "id": "co-" + __import__("hashlib").sha256(key.encode("utf-8")).hexdigest()[:16],
            "name": name, "contracts_count": 0, "total_recorded_value": 0,
            "institutions": set(), "owners": {}, "owner_statuses": {}, "contracts": [],
        })
        # Keep the longest supplied display name, without attempting fuzzy merges.
        if len(name) > len(company["name"]):
            company["name"] = name
        company["contracts_count"] += 1
        company["total_recorded_value"] += int(item.get("value") or 0)
        if item.get("authority"):
            company["institutions"].add(item["authority"])
        contract = {
            "id": item.get("id", ""), "contract_number": item.get("contract_number", ""),
            "institution": item.get("authority", ""), "city": item.get("muni", ""),
            "subject": item.get("subject", ""), "value": int(item.get("value") or 0),
            "date": item.get("contract_date") or item.get("awarded", ""),
            "source_url": item.get("source_url", ""),
        }
        company["contracts"].append(contract)
        stage_label = str(item.get("beneficial_owner_stage") or "").strip()
        if stage_label:
            company["owner_statuses"][stage_label] = company["owner_statuses"].get(stage_label, 0) + 1
        for owner in _owner_names(item.get("beneficial_owners"), stage_label):
            owner_key = _company_key(owner)
            if not owner_key:
                continue
            company["owners"][owner_key] = owner
            owner_companies.setdefault(owner_key, {"name": owner, "company_keys": set()})["company_keys"].add(key)

    # Only create a relationship edge when the exact normalized owner name
    # occurs against at least two distinct company-name groups.
    shared = {}
    for owner_key, entry in owner_companies.items():
        if len(entry["company_keys"]) >= 2:
            shared[owner_key] = entry

    result = []
    for key, company in companies.items():
        related = []
        for owner_key, owner_name in company["owners"].items():
            entry = shared.get(owner_key)
            if entry:
                others = sorted(entry["company_keys"] - {key})
                for other_key in others:
                    other = companies[other_key]
                    related.append({"owner": owner_name, "company_id": other["id"], "company_name": other["name"]})
        # Keep the contract preview useful and bounded; full count/value remain aggregated.
        company["contracts"].sort(key=lambda c: parse_date(c.get("date")) or datetime.min, reverse=True)
        result.append({
            "id": company["id"], "name": company["name"],
            "contracts_count": company["contracts_count"],
            "total_recorded_value": company["total_recorded_value"],
            "institutions_count": len(company["institutions"]),
            "institutions": sorted(company["institutions"]),
            "owners": sorted(company["owners"].values(), key=str.casefold),
            "owner_statuses": company["owner_statuses"],
            "shared_owner_links": related,
            "contracts": company["contracts"][:12],
        })
    result.sort(key=lambda c: (-c["contracts_count"], c["name"].casefold()))
    return {
        "generated_at": datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z"),
        "company_count": len(result),
        "companies_with_owner_data": sum(1 for c in result if c["owners"]),
        "shared_owner_name_groups": len(shared),
        "companies": result,
        "methodology": {
            "company_identity": "Grouped by normalized legal name because this source export does not provide a stable company registration identifier.",
            "ownership_matching": "Exact normalized owner-name matches only; same-name matches are leads for verification, not proof that the entries refer to the same natural person.",
            "source_scope": "Only beneficial-owner names supplied in records whose source status indicates beneficial-owner information is present are included.",
            "value_metric": "Sum of recorded contract values in the source rows; it is not a verified payment total and may reflect the export's row/lot structure.",
        },
    }


def main():
    rows = fetch_contracts()
    registry = load_registry()
    medians = category_medians(rows)
    history = winner_history(rows)

    feed = []
    seen_ids = {}
    repeats = repeat_history(rows)
    rounds_by_process = load_rounds()
    for index, row in enumerate(rows):
        flags = detect_flags(row, medians, history, registry)
        group, earlier = repeats.get(id(row), (None, 0))
        cancelled = [r for r in rounds_by_process.get(row.get("notice_id"), []) if r["outcome"] == "cancelled"]
        if row.get("bidders") == 1 and cancelled:
            flags.append({"id": "republished_single", "p": len(cancelled), "points": WEIGHTS["republished_single"]})
        if row.get("bidders") == 1 and earlier:
            flags.append({"id": "repeat_single", "p": earlier, "points": WEIGHTS["repeat_single"]})
        base_id = row["id"] or f"ESPP-ROW-{index + 1:06d}"
        seen_ids[base_id] = seen_ids.get(base_id, 0) + 1
        unique_id = base_id if seen_ids[base_id] == 1 else f"{base_id}#{seen_ids[base_id]}"
        item = {
            "id": unique_id,
            "notice_id": row["notice_id"],
            "contract_number": row["contract_number"],
            "authority": row["authority"],
            "value": int(round(row["value"] or 0)),
            "estimated_value": row["estimated_value"],
            "price_without_vat": row["price_without_vat"],
            "contract_price": row["contract_price"],
            "final_value": row["final_value"],
            "vat": row["vat"],
            "highest_offer": row["highest_offer"],
            "lowest_offer": row["lowest_offer"],
            "contractor": row["contractor"],
            "vendor_address": row["vendor_address"],
            "vendor_city": row["vendor_city"],
            "vendor_state": row["vendor_state"],
            "beneficial_owners": row["beneficial_owners"],
            "beneficial_owner_stage": row.get("beneficial_owner_stage", ""),
            "bidders": row["bidders"],
            "procedure": ("neg" if ("прегов" in row["procedure"].lower() or "negoti" in row["procedure"].lower())
                          else "open" if row["procedure"] else "unknown"),
            "procedure_name": row["procedure"],
            "published": row["published"].strftime("%d.%m.%Y") if row["published"] else "",
            "dispatch_date": row["dispatch_date"].strftime("%d.%m.%Y") if row["dispatch_date"] else "",
            "awarded": row["contract_date"].strftime("%d.%m.%Y") if row["contract_date"] else "",
            "contract_date": row["contract_date"].strftime("%d.%m.%Y") if row["contract_date"] else "",
            "agreement_start": row["agreement_start"].strftime("%d.%m.%Y") if row["agreement_start"] else "",
            "agreement_end": row["agreement_end"].strftime("%d.%m.%Y") if row["agreement_end"] else "",
            "duration": row["duration"],
            "termination": row["termination"],
            "group_procurement": row["group_procurement"],
            "group_bid": row["group_bid"],
            "flags": flags,
            "repeat_group": group,
            "rounds": rounds_by_process.get(row.get("notice_id")) if row.get("bidders") == 1 else None,
            "risk": risk_score(flags),
            "evidence_coverage": evidence_coverage(row),
            "source_url": row["url"],
            "subject": row["subject"],
            "muni": row["municipality"],
        }

        # AI enrichment is opt-in and capped: a daily 16k-row feed must not
        # trigger thousands of paid API calls. Without AI, the UI uses its
        # deterministic, properly localized template instead of labeling
        # a Macedonian fallback as an AI-generated trilingual summary.
        if ANTHROPIC_API_KEY and index < AI_MAX_ITEMS:
            try:
                pkg = ai_package({**item, "raw_subject": row["subject"],
                                  "municipality": row["municipality"]})
                if isinstance(pkg.get("subject"), dict) and isinstance(pkg.get("summary"), dict):
                    item["subject"] = pkg["subject"]
                    item["summary"] = pkg["summary"]
            except Exception as e:
                print(f"[explain] AI failed for {item['id']}: {e}", file=sys.stderr)

        # Keep the static feed compact: omit unavailable optional values.
        item = {key: value for key, value in item.items()
                if value is not None and value != ""}
        feed.append(item)

    feed.sort(key=lambda x: (-x["risk"], x["id"]))
    os.makedirs(os.path.dirname(os.path.abspath(FEED_OUT)), exist_ok=True)
    temp_out = FEED_OUT + ".tmp"
    with open(temp_out, "w", encoding="utf-8") as f:
        json.dump(feed, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(temp_out, FEED_OUT)
    company_index = build_company_index(feed)
    os.makedirs(os.path.dirname(os.path.abspath(COMPANY_OUT)), exist_ok=True)
    company_temp = COMPANY_OUT + ".tmp"
    with open(company_temp, "w", encoding="utf-8") as f:
        json.dump(company_index, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(company_temp, COMPANY_OUT)
    print(f"[publish] {company_index['company_count']} companies → {COMPANY_OUT} "
          f"({company_index['companies_with_owner_data']} with owner data; "
          f"{company_index['shared_owner_name_groups']} exact-name shared-owner groups)")
    print(f"[publish] {len(feed)} items → {FEED_OUT} "
          f"({sum(1 for i in feed if i['risk'] >= 70)} high-risk; "
          f"mean evidence coverage {round(statistics.mean(i['evidence_coverage'] for i in feed)) if feed else 0}%)")


if __name__ == "__main__":
    main()
