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
import gzip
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
ESPP_LIVE = os.environ.get("ESPP_LIVE", "0") == "1"
LIVE_MONTHS = int(os.environ.get("LIVE_MONTHS", "2"))  # daily incremental window
CANCEL_MONTHS = int(os.environ.get("CANCEL_MONTHS", "3"))
BACKFILL = os.environ.get("BACKFILL", "0") == "1"  # fetch ALL years into the archive
ARCHIVE_DIR = os.environ.get("ARCHIVE_DIR", os.path.join(os.path.dirname(__file__), "data", "archive"))
LIVE_STATUS = {"live": ESPP_LIVE, "backfill": BACKFILL, "contracts_source": "bundled_csv",
               "cancellations": 0, "matched_single_bidder": 0, "error": ""}
LIVE_DETAIL_MAX = int(os.environ.get("LIVE_DETAIL_MAX", "40"))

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
    "above_estimate": 25,       # signed price above estimated value
    "price_at_estimate": 15,    # >=98% of estimate: no real discount
    "identical_bids": 30,       # highest == lowest with several bidders
    "split_purchase": 20,       # cluster of similar contracts, same pair
    "authority_capture": 20,    # one winner takes >50% of authority spend
    "authority_single_rate": 10,# authority mostly single-bidder
    "owner_opacity": 10,        # large contract, no beneficial-owner data
    "year_end_single": 10,      # signed late December, one bidder
    "plan_missing": 10,         # no annual plan for authority+year
    "plan_versions": 10,        # plan changed many times
    "short_window": 15,         # notice submission window <10 days
    "complaint": 10,            # procedure was complained/appealed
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
    """Load contracts: live ESPP (ESPP_LIVE=1), configured URL, bundled CSV."""
    if ESPP_LIVE:
        try:
            fresh = (fetch_live_contracts_all_years() if BACKFILL
                     else fetch_live_contracts(LIVE_MONTHS))
            LIVE_STATUS["contracts_source"] = "live_espp"
            LIVE_STATUS["fresh_contracts"] = len(fresh)
            return merge_contract_archive(fresh)
        except Exception as e:
            LIVE_STATUS["error"] = f"contracts: {e}"
            print(f"[live] live contracts failed ({e}); falling back", file=sys.stderr)
            archived = [_row_from_archive(r) for r in _load_archive("contracts.json.gz")]
            if archived:
                print(f"[archive] using {len(archived)} archived contracts")
                return archived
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

    return parse_contracts_text(text)


def parse_contracts_text(text):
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
            value_source = "signed" if display_value is not None else "estimated"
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
                "value_source": value_source,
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
            competitive = 0
            for pid, old in procs.items():
                earlier_date = max(o["contract_date"] for o in old)
                # Only a recent earlier procedure is a meaningful comparison;
                # a competitive award many years ago does not show that
                # competition has now disappeared for the same purchase.
                if pid == r["notice_id"] or not (0 < (r["contract_date"] - earlier_date).days <= 1095):
                    continue
                competed = any((o.get("bidders") or 0) >= 2 for o in old)
                same = any(o.get("bidders") == 1 and o.get("contractor") == r.get("contractor") for o in old)
                earlier += bool(competed or same)
                competitive += bool(competed)
            result[id(r)] = (number, earlier, competitive)
    return result


_CANCELLED = {"cancelled", "canceled", "annulled", "no_winner",
              "closed_without_winner", "поништен", "поништена", "без добитник"}
_AWARDED = {"awarded", "contracted", "доделен", "доделена", "склучен"}


def _norm_outcome(value):
    v = (value or "").strip().lower()
    if v in _CANCELLED:
        return "cancelled"
    if v in _AWARDED:
        return "awarded"
    return v


def load_rounds(path=None):
    """data/Rounds.csv: one line per publication of the same tender case.

    Columns: case_id;process_number;authority;subject;published;deadline;
    outcome (cancelled|awarded);cancel_reason;bidders (names separated by |);
    winner;estimated_value;procedure;requirements;source_url

    This is the ONLY verified source for the republication indicator.
    The awarded-contracts export (Contracts.csv) contains no cancelled
    procedures, no losing bidders and no tender requirements, so those
    facts must never be inferred from it. Populate Rounds.csv from the
    ESPP notice/dossier records (or a future notices export) and keep
    source_url on every row so each round is checkable.
    Returns {awarded process_number: [rounds in publication order]}.
    """
    path = path or os.environ.get("ROUNDS_CSV") or os.path.join(
        os.path.dirname(os.path.abspath(__file__)), "data", "Rounds.csv")
    if not os.path.isfile(path):
        return {}
    with open(path, encoding="utf-8-sig", newline="") as f:
        head = f.readline()
        f.seek(0)
        lines = list(csv.DictReader(f, delimiter=";" if ";" in head else ","))
    cases = {}
    for line in lines:
        r = {k.strip(): (v or "").strip() for k, v in line.items() if k}
        day = parse_date(r.get("published"))
        if r.get("case_id") and day:
            r["bidders"] = [n.strip() for n in r.get("bidders", "").split("|") if n.strip()]
            r["outcome"] = _norm_outcome(r.get("outcome"))
            cases.setdefault(r["case_id"], []).append((day, r))
    result = {}
    for items in cases.values():
        ordered = [r for _, r in sorted(items, key=lambda x: x[0])]
        for i, r in enumerate(ordered):
            earlier = ordered[:i]
            if r["outcome"] == "awarded" and any(e["outcome"] == "cancelled" for e in earlier):
                result[r["process_number"]] = ordered[:i + 1]
    return result


def _days_to_bid(round_):
    start, end = parse_date(round_.get("published")), parse_date(round_.get("deadline"))
    return (end - start).days if start and end else None


def republication_summary(rounds, winner=""):
    """Summarise a verified cancelled -> republished -> awarded sequence.

    Answers, from source rows only: how many times was it published, how
    many times closed without a winner, who bid in each round, who bid
    earlier but is absent from the final round, and what changed between
    rounds (requirements, estimate, procedure, subject, days to bid).
    It deliberately does NOT conclude the tender was tailored; that is
    one hypothesis a journalist must test against the documents.
    """
    if not rounds:
        return None
    cancelled = [r for r in rounds if r.get("outcome") == "cancelled"]
    final = rounds[-1]
    final_keys = {_company_key(n) for n in final.get("bidders", [])}
    earlier_bidders, seen = [], set()
    for r in rounds[:-1]:
        for name in r.get("bidders", []):
            key = _company_key(name)
            if key and key not in seen:
                seen.add(key)
                earlier_bidders.append(name)
    disappeared = [n for n in earlier_bidders if _company_key(n) not in final_keys]
    changes = []
    for prev, cur in zip(rounds, rounds[1:]):
        diff = {}
        for field in ("requirements", "estimated_value", "procedure", "subject"):
            if (prev.get(field) or "") != (cur.get(field) or ""):
                diff[field] = {"from": prev.get(field) or "", "to": cur.get(field) or ""}
        prev_days, cur_days = _days_to_bid(prev), _days_to_bid(cur)
        if prev_days != cur_days:
            diff["days_to_bid"] = {"from": prev_days, "to": cur_days}
        if diff:
            changes.append({"process_number": cur.get("process_number", ""), "changed": diff})
    return {
        "publications": len(rounds),
        "cancelled_without_winner": len(cancelled),
        "earlier_bidders": earlier_bidders,
        "final_bidders": final.get("bidders", []),
        "disappeared_bidders": disappeared,
        "winner": winner or final.get("winner", ""),
        "changes": changes,
    }


# ------------------------------------------------------------
# 1b. LIVE ESPP (e-nabavki.gov.mk public area, no login)
# ------------------------------------------------------------
# Endpoints used by the public Angular app itself (checked 31.12.2026):
#   Services/Contracts.asmx/GenerateCsvFile + DownloadCsvFile
#       -> the same Contracts.csv export, generated per date range
#   Services/Cancelations.asmx/GetGridData   (DataTables POST)
#   Services/Notices.asmx/GetGridData        (DataTables POST)
#   Services/AcceptanceNotifications.asmx/GetGridData
#   Dossie/GetNotificationForAcppDetails / GetCancellationDetails /
#          GetDossieForEntity                (JSON POST)
# Requests are sequential, paged at 1000, with small pauses: this is a
# once-a-day public-data sync, not a crawl. If ESPP changes or blocks,
# the pipeline falls back to the bundled CSV and says so in the log.

import http.cookiejar
import time
import urllib.parse

ESPP_BASE = "https://e-nabavki.gov.mk/"


class EsppClient:
    """ESPP public endpoints. Uses requests when available: ESPP's
    server truncates urllib responses (IncompleteRead) and its WAF
    returns 403 to plain script clients from datacenter IPs."""

    def __init__(self):
        try:
            import requests
            self.session = requests.Session()
        except ImportError:
            self.session = None
            self.jar = http.cookiejar.CookieJar()
            self.opener = urllib.request.build_opener(
                urllib.request.HTTPCookieProcessor(self.jar))
        self.headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                          "AppleWebKit/537.36 (KHTML, like Gecko) "
                          "Chrome/131.0.0.0 Safari/537.36",
            "Accept": "application/json, text/javascript, */*; q=0.01",
            "Accept-Language": "mk-MK,mk;q=0.9,en;q=0.8",
            "Referer": ESPP_BASE + "PublicAccess/home.aspx",
            "Origin": ESPP_BASE.rstrip("/"),
            "X-Requested-With": "XMLHttpRequest",
        }
        self._request("GET", "PublicAccess/home.aspx")  # session cookie

    def _request(self, method, path, params=None, data=None,
                 json_payload=None, timeout=90):
        url = ESPP_BASE + path
        last = None
        for attempt in range(4):
            try:
                if self.session is not None:
                    r = self.session.request(
                        method, url, params=params, data=data,
                        json=json_payload, headers=self.headers,
                        timeout=timeout)
                    if r.status_code in (403, 404):
                        raise RuntimeError(f"HTTP Error {r.status_code}: {r.reason}")
                    r.raise_for_status()
                    return r.content
                body = None
                headers = dict(self.headers)
                if json_payload is not None:
                    body = json.dumps(json_payload).encode()
                    headers["Content-Type"] = "application/json; charset=utf-8"
                elif data is not None:
                    body = urllib.parse.urlencode(data).encode()
                if params:
                    url = url + "?" + urllib.parse.urlencode(params)
                req = urllib.request.Request(url, data=body, headers=headers,
                                             method=method)
                with self.opener.open(req, timeout=timeout) as r:
                    return r.read()
            except Exception as e:
                last = e
                if "403" in str(e) or "404" in str(e):
                    raise
                time.sleep(3 * (attempt + 1))
        raise last

    def _get(self, path, params=None):
        return self._request("GET", path, params=params)

    def grid(self, path, discriminator, columns, order_column, start, length=1000):
        """One DataTables server-side page (POST form, as the UI does)."""
        params = {"draw": "1", "start": str(start), "length": str(length),
                  "search[value]": "", "search[regex]": "false",
                  "Discriminator": json.dumps(discriminator, ensure_ascii=False),
                  "order[0][column]": str(order_column), "order[0][dir]": "desc"}
        for i, col in enumerate(columns):
            params[f"columns[{i}][data]"] = col
            params[f"columns[{i}][name]"] = ""
            params[f"columns[{i}][searchable]"] = "true"
            params[f"columns[{i}][orderable]"] = "true"
            params[f"columns[{i}][search][value]"] = ""
            params[f"columns[{i}][search][regex]"] = "false"
        return json.loads(self._request("POST", path, data=params))

    def detail(self, path, payload):
        return json.loads(self._request("POST", path, json_payload=payload,
                                        timeout=60))

    def contracts_csv(self, date_from, date_to):
        """Generate + download the official Contracts.csv for a date range."""
        model = {"ContractingInstitutionName": "", "VendorMB": "", "ProcessNumber": "",
                 "PeriodFrom": "", "PeriodTo": "",
                 "DateContractFrom": date_from.strftime("%d.%m.%Y"),
                 "DateContractTo": date_to.strftime("%d.%m.%Y"),
                 "Subject": "", "ProcureInChargePerson": "", "TypeOfPublicContracts": "",
                 "TypeOfProcedure": "", "TypeOfQuartalEvidenceContract": "",
                 "SpecialServicesCategory": "", "OfferType": "", "IsTerminated": "",
                 "BeneficialOwnerFullName": "", "BeneficialOwnerStage": ""}
        params = {"searchModel": json.dumps(model, ensure_ascii=False),
                  "hasFilter": "true", "archiveYear": "0"}
        record_id = None
        for _ in range(60):  # generation is async; UI polls every 10s
            data = json.loads(self._get("Services/Contracts.asmx/GenerateCsvFile", params))
            record_id = data.get("RecordId") or record_id
            if not data.get("IsGenerating"):
                break
            time.sleep(10)
        if not record_id:
            raise RuntimeError("ESPP did not return a CSV record id")
        return self._get("Services/Contracts.asmx/DownloadCsvFile",
                         {"recordId": record_id})


def _month_chunks(months, today=None):
    """Quarterly (from, to) chunks covering the last `months` months."""
    today = today or datetime.now()
    end = today
    chunks = []
    remaining = months
    while remaining > 0:
        step = min(3, remaining)
        year, month = end.year, end.month - step
        while month <= 0:
            month += 12
            year -= 1
        start = end.replace(year=year, month=month, day=min(end.day, 28))
        chunks.append((start, end))
        end = start - timedelta(days=1)
        remaining -= step
    return chunks


def fetch_live_contracts(months):
    client = EsppClient()
    rows = []
    for date_from, date_to in _month_chunks(months):
        print(f"[live] contracts {date_from:%d.%m.%Y}–{date_to:%d.%m.%Y} …")
        raw = client.contracts_csv(date_from, date_to)
        text = decode_csv(raw)
        chunk = parse_contracts_text(text)
        print(f"[live]   {len(chunk)} contracts")
        rows.extend(chunk)
        time.sleep(1)
    # De-duplicate chunk-boundary overlaps by contract identity.
    seen, unique = set(), []
    for r in rows:
        key = (r["notice_id"], r["contract_number"], r["contractor"],
               str(r["contract_date"]), r["value"])
        if key not in seen:
            seen.add(key)
            unique.append(r)
    print(f"[live] {len(unique)} live contracts (last {months} months)")
    if not unique:
        raise RuntimeError("live ESPP returned no contracts")
    return unique


_CANCEL_DISC = {"ContractingInstitution": {"id": 0, "text": ""}, "ProcessNumber": "",
                "ContractingInstitutionName": "", "TypeOfCancellation": "0",
                "PeriodFrom": "", "PeriodTo": "", "CancellationInformation": ""}
_CANCEL_COLS = ["ProcessNumber", "SubjectForCancellation", "CiName",
                "DateForAnnouncement", "TypeOfCancellation",
                "InformationForReasonForCancellation", "CancellationOfParts"]


_DATE_FIELDS = ("contract_date", "published", "dispatch_date",
                "agreement_start", "agreement_end")


def _archive_path(name):
    return os.path.join(ARCHIVE_DIR, name)


def _load_archive(name):
    path = _archive_path(name)
    if not os.path.isfile(path):
        return []
    with gzip.open(path, "rt", encoding="utf-8") as f:
        return json.load(f)


def _save_archive(name, records):
    os.makedirs(ARCHIVE_DIR, exist_ok=True)
    path = _archive_path(name)
    with gzip.open(path + ".tmp", "wt", encoding="utf-8") as f:
        json.dump(records, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(path + ".tmp", path)
    print(f"[archive] {len(records)} records -> {path}")


def _row_to_archive(row):
    out = {}
    for k, v in row.items():
        out[k] = v.strftime("%Y-%m-%d") if isinstance(v, datetime) else v
    return out


def _row_from_archive(rec):
    row = dict(rec)
    for field in _DATE_FIELDS:
        row[field] = parse_date(row.get(field)) if row.get(field) else None
    return row


def _contract_key(r):
    d = r.get("contract_date")
    return (r.get("notice_id"), r.get("contract_number"), r.get("contractor"),
            d.strftime("%Y-%m-%d") if isinstance(d, datetime) else str(d or ""),
            r.get("value"))


def merge_contract_archive(fresh_rows):
    """Merge freshly fetched contracts into the all-years archive.

    No date limit on what the site shows: the archive accumulates every
    contract ESPP has (seeded by one BACKFILL run, then kept current by
    small daily incremental fetches).
    """
    merged = {}
    for rec in _load_archive("contracts.json.gz"):
        row = _row_from_archive(rec)
        merged[_contract_key(row)] = row
    for row in fresh_rows:
        merged[_contract_key(row)] = row
    rows = list(merged.values())
    _save_archive("contracts.json.gz", [_row_to_archive(r) for r in rows])
    print(f"[archive] {len(rows)} contracts in total (all years)")
    return rows


def fetch_live_contracts_all_years(client=None, start_year=2010):
    """Backfill: quarterly chunks from start_year to today."""
    client = client or EsppClient()
    rows = []
    today = datetime.now()
    year, quarter_start = start_year, datetime(start_year, 1, 1)
    while quarter_start <= today:
        month = quarter_start.month + 3
        y = quarter_start.year + (month - 1) // 12
        m = (month - 1) % 12 + 1
        quarter_end = min(datetime(y, m, 1) - timedelta(days=1), today)
        print(f"[backfill] contracts {quarter_start:%d.%m.%Y}–{quarter_end:%d.%m.%Y} …")
        try:
            raw = client.contracts_csv(quarter_start, quarter_end)
            chunk = parse_contracts_text(decode_csv(raw))
            print(f"[backfill]   {len(chunk)} contracts")
            rows.extend(chunk)
        except Exception as e:
            print(f"[backfill] chunk failed, continuing: {e}", file=sys.stderr)
        quarter_start = quarter_end + timedelta(days=1)
        time.sleep(1)
    return rows


def fetch_live_cancellations(client, months):
    cutoff = datetime.now() - timedelta(days=months * 31)
    out, start = [], 0
    while True:
        page = client.grid("Services/Cancelations.asmx/GetGridData",
                           _CANCEL_DISC, _CANCEL_COLS, 3, start, 500)
        data = page.get("data") or []
        if not data:
            break
        out.extend(data)
        oldest = parse_date((data[-1].get("DateForAnnouncement") or "")[:10])
        print(f"[live] cancellations {len(out)} (oldest {oldest:%d.%m.%Y})"
              if oldest else f"[live] cancellations {len(out)}")
        if oldest and oldest < cutoff:
            break
        start += len(data)
        time.sleep(1)
    return [c for c in out
            if (parse_date((c.get("DateForAnnouncement") or "")[:10]) or datetime.min) >= cutoff]


def _norm_text(value):
    import unicodedata
    text = unicodedata.normalize("NFKC", str(value or "")).casefold()
    text = re.sub(r"\(\s*(втор|трет|четврт|петти)[^)]*пат\s*\)", " ", text)
    text = re.sub(r"\b20\d\d\b", " ", text)
    return " ".join(re.findall(r"\w+", text))


def _subject_similarity(a, b):
    ta, tb = set(_norm_text(a).split()), set(_norm_text(b).split())
    if not ta or not tb:
        return 0.0
    return len(ta & tb) / len(ta | tb)


def match_confidence(similarity):
    if similarity >= 0.999:
        return "strong"
    if similarity >= 0.75:
        return "possible"
    if similarity >= 0.55:
        return "weak"
    return None


def match_republications(rows, cancellations, window_days=365):
    """Cancelled rounds preceding a single-bidder award of the same purchase.

    Retrospective investigation from the final signed contract, 365 days
    back. A republished tender gets a new ESPP number, so rounds are
    connected by evidence, not by number: same contracting authority
    (required), subject similarity (exact = strong, >=0.75 possible,
    >=0.55 weak), cancellation before the contract, and no intervening
    award of the same purchase (that breaks the chain and suggests a
    recurring purchase rather than a republication).
    Returns {id(row): [cancelled round dicts with match_confidence]}.
    """
    by_authority, awards = {}, {}
    for c in cancellations:
        authority = _norm_text(c.get("CiName"))
        if authority and len(_norm_text(c.get("SubjectForCancellation"))) >= 12:
            by_authority.setdefault(authority, []).append(c)
    for r in rows:
        if r.get("contract_date"):
            key = (_norm_text(r.get("authority")), _norm_text(r.get("subject")))
            awards.setdefault(key, []).append((r["contract_date"], r.get("notice_id")))
    result = {}
    for r in rows:
        if r.get("bidders") != 1 or not r.get("contract_date"):
            continue
        authority = _norm_text(r.get("authority"))
        rounds = []
        for c in by_authority.get(authority, []):
            similarity = _subject_similarity(r.get("subject"),
                                             c.get("SubjectForCancellation"))
            confidence = match_confidence(similarity)
            if not confidence:
                continue
            cancelled_on = parse_date((c.get("DateForAnnouncement") or "")[:10])
            if not cancelled_on or c.get("ProcessNumber") == r.get("notice_id"):
                continue
            if not (0 < (r["contract_date"] - cancelled_on).days <= window_days):
                continue
            key = (authority, _norm_text(r.get("subject")))
            if any(cancelled_on < d < r["contract_date"] and pid != r.get("notice_id")
                   for d, pid in awards.get(key, [])):
                continue
            reason = (c.get("InformationForReasonForCancellationStr")
                      or c.get("InformationForReasonForCancellation") or "")
            extra = c.get("TenderDocumentationOmissionsReason") or ""
            rounds.append({
                "case_id": "live-" + authority[:40] + "-" + _norm_text(r.get("subject"))[:40],
                "process_number": c.get("ProcessNumber") or "",
                "authority": c.get("CiName") or "",
                "subject": c.get("SubjectForCancellation") or "",
                "published": "", "deadline": "",
                "cancelled_on": cancelled_on.strftime("%d.%m.%Y"),
                "outcome": "cancelled",
                "cancel_reason": (reason + (" — " + extra if extra else "")).strip(),
                "bidders": [], "winner": "", "estimated_value": "",
                "procedure": "", "requirements": "",
                "match_confidence": confidence,
                "match_similarity": round(similarity, 3),
                "source_url": ESPP_BASE + "PublicAccess/home.aspx#/dossie-cancelation/"
                              + str(c.get("Id") or ""),
                "_cancel_id": c.get("Id") or "",
            })
        if rounds:
            dedup = {}
            for rd in rounds:
                key = rd["process_number"] or rd["cancelled_on"]
                if key not in dedup or rd["match_similarity"] > dedup[key]["match_similarity"]:
                    dedup[key] = rd
            result[id(r)] = sorted(dedup.values(),
                                   key=lambda x: parse_date(x["cancelled_on"]))
    return result


def _days_open(rd):
    pub, dl = parse_date(rd.get("published")), parse_date(rd.get("deadline"))
    return (dl - pub).days if pub and dl else None


def investigation_summary(rounds, winner=""):
    """Competition-reduction assessment for one procurement history.

    Evidence-based classification, never an accusation:
    elevated / review / low, with the numbers behind it.
    """
    if not rounds:
        return None
    cancelled = [r for r in rounds if r.get("outcome") == "cancelled"]
    final = rounds[-1] if rounds and rounds[-1].get("outcome") != "cancelled" else None
    earlier = []
    for r in cancelled:
        for name in r.get("bidders") or []:
            if name not in earlier:
                earlier.append(name)
    final_bidders = list(final.get("bidders") or []) if final else []
    disappeared = [n for n in earlier
                   if _norm_text(n) not in {_norm_text(x) for x in final_bidders}]
    confidences = [r.get("match_confidence") for r in cancelled if r.get("match_confidence")]
    confidence = ("strong" if confidences and all(c == "strong" for c in confidences)
                  else "possible" if "possible" in confidences or "strong" in confidences
                  else "weak" if confidences else None)
    # Material changes first -> final round
    changes = []
    if cancelled and final:
        first = cancelled[0]
        if first.get("requirements") and final.get("requirements") \
                and first["requirements"] != final["requirements"]:
            changes.append("requirements")
        try:
            e1, e2 = float(first.get("estimated_value") or 0), float(final.get("estimated_value") or 0)
            if e1 and e2 and abs(e2 - e1) / e1 > 0.20:
                changes.append("estimated_value")
        except (TypeError, ValueError):
            pass
        d1, d2 = _days_open(first), _days_open(final)
        if d1 and d2 and d2 < d1 * 0.7:
            changes.append("submission_deadline")
        if first.get("procedure") and final.get("procedure") \
                and first["procedure"] != final["procedure"]:
            changes.append("procedure")
    dates = [parse_date(r.get("published") or r.get("cancelled_on")) for r in rounds]
    dates = [d for d in dates if d]
    span = (max(dates) - min(dates)).days if len(dates) >= 2 else None
    if len(cancelled) >= 2 and len(final_bidders) <= 1 and confidence != "weak" \
            and (disappeared or changes or len(earlier) >= 3
                 or len(cancelled) >= 3):
        level = "elevated"
    elif cancelled:
        level = "review"
    else:
        level = "low"
    return {
        "publications": len(rounds),
        "unsuccessful": len(cancelled),
        "earlier_companies": earlier,
        "final_bidders": final_bidders,
        "disappeared": disappeared,
        "winner": winner or (final.get("winner") if final else ""),
        "days_first_to_final": span,
        "match_confidence": confidence,
        "material_changes": changes,
        "level": level,
        "evolution": {
            "first": {k: cancelled[0].get(k) for k in
                      ("process_number", "published", "deadline", "requirements",
                       "estimated_value", "procedure")} if cancelled else None,
            "final": {k: final.get(k) for k in
                      ("process_number", "published", "deadline", "requirements",
                       "estimated_value", "procedure")} if final else None,
            "first_days_open": _days_open(cancelled[0]) if cancelled else None,
            "final_days_open": _days_open(final) if final else None,
        },
    }


_NOTICE_DISC = {"ContractingInstitution": "", "EauctionOnly": False,
                "TypeOfPublicContract": "", "Status": "", "OngoingComplitedStatus": "",
                "TypeOfProcedure": 0, "ProcessNumber": "", "IsSmallPublicProcurement": False,
                "EprocurementOnly": False, "PrivatePartnershipOnly": False,
                "ContractingInstitutionName": "", "Subject": "", "PeriodFrom": "",
                "PeriodTo": "", "SmallOnly": False, "BigOnly": False, "LotSubject": "",
                "OfferType": "", "IsFrameworkAgreement": "", "HasTechnicalDialog": ""}
_NOTICE_COLS = ["ProcessNumber", "ContractingInstitutionName", "Subject",
                "GoodsWorksServices", "EntityProcedureType", "AnnouncementDate",
                "FinalDay", "Documents"]
_ACPP_DISC = {"ContractingInstitution": {"id": 0, "text": ""}, "VendorMB": "",
              "ProcessNumber": "", "ContractingInstitutionName": "", "PeriodFrom": "",
              "PeriodTo": "", "DateContractFrom": "", "DateContractTo": "", "Subject": "",
              "Contractor": "", "TypeOfPublicContracts": "", "TypeOfProcedure": "",
              "OfferType": "", "IsTerminated": "", "BeneficialOwnerFullName": "",
              "BeneficialOwnerStage": ""}
_ACPP_COLS = ["ProcessNumber", "ContractingInstitutionName", "Subject", "ProcurementType",
              "ProcedureType", "AssignementDate", "PersonInCharge", "EstimatedPrice",
              "AssignedPrice", "AnnouncementDate", "BeneficialOwners", "Documents"]


def _fmt_day(value):
    d = parse_date(str(value or "")[:10])
    return d.strftime("%d.%m.%Y") if d else ""


def enrich_rounds(client, row, cancelled_rounds):
    """Fill publication dates, bidders and requirement fingerprints.

    Best-effort per candidate: any failure leaves the grid-level
    timeline intact. Returns the full rounds list incl. final award.
    """
    rounds = [dict(r) for r in cancelled_rounds]
    final = {
        "case_id": rounds[0]["case_id"] if rounds else "",
        "process_number": row.get("notice_id") or "",
        "authority": row.get("authority") or "", "subject": row.get("subject") or "",
        "published": "", "deadline": "", "outcome": "awarded", "cancel_reason": "",
        "bidders": [row["contractor"]] if row.get("contractor") else [],
        "winner": row.get("contractor") or "",
        "estimated_value": str(row.get("estimated_value") or ""),
        "procedure": row.get("procedure") or "", "requirements": "",
        "source_url": ESPP_BASE + "PublicAccess/home.aspx#/notices",
    }
    # Notice publication/deadline for every round, by process number.
    for rd in rounds + [final]:
        if not rd["process_number"]:
            continue
        try:
            page = client.grid("Services/Notices.asmx/GetGridData",
                               {**_NOTICE_DISC, "ProcessNumber": rd["process_number"]},
                               _NOTICE_COLS, 5, 0, 5)
            hit = next((n for n in page.get("data") or []
                        if n.get("ProcessNumber") == rd["process_number"]), None)
            if hit:
                rd["published"] = _fmt_day(hit.get("AnnouncementDate"))
                rd["deadline"] = _fmt_day(hit.get("FinalDay"))
                rd["_notice_id"] = hit.get("Id") or ""
                rd["source_url"] = (ESPP_BASE + "PublicAccess/home.aspx#/dossie/"
                                    + str(hit.get("Id") or ""))
            time.sleep(0.3)
        except Exception as e:
            print(f"[live] notice lookup {rd['process_number']} failed: {e}", file=sys.stderr)
    # Requirement fingerprint from each notice dossier.
    for rd in rounds + [final]:
        if not rd.get("_notice_id"):
            continue
        try:
            det = client.detail("Dossie/GetDossieForEntity",
                                {"entityId": rd["_notice_id"]})
            info = det.get("EconomicFinancialTechnicalInfo") or {}
            docs = info.get("AnnouncementRequestedDocumentsViewModel") or []
            flat = []
            for doc in docs if isinstance(docs, list) else []:
                flat.extend(doc if isinstance(doc, list) else [doc])
            names = []
            for doc in flat:
                if isinstance(doc, dict):
                    names.append(str(doc.get("DocumentTypeName") or doc.get("Name")
                                     or doc.get("DocumentName") or doc.get("Title") or ""))
            if info.get("AssuranceOfQualityExecutionOfAgreementPercentage"):
                names.append("quality assurance "
                             + str(info["AssuranceOfQualityExecutionOfAgreementPercentage"]) + "%")
            lots = ((det.get("ContractSubject") or {}).get("EntityLots") or [])
            rd["requirements"] = "; ".join(
                [n for n in names if n][:12]
                + ([f"{len(lots)} lots"] if lots else []))
            est = (det.get("ContractSubject") or {}).get("EstimatedValue")
            if est and not rd["estimated_value"]:
                rd["estimated_value"] = str(est)
            time.sleep(0.3)
        except Exception as e:
            print(f"[live] dossier {rd['process_number']} failed: {e}", file=sys.stderr)
    # Final-round bidders from the award notice detail.
    try:
        page = client.grid("Services/AcceptanceNotifications.asmx/GetGridData",
                           {**_ACPP_DISC, "ProcessNumber": final["process_number"]},
                           _ACPP_COLS, 9, 0, 5)
        hit = next((n for n in page.get("data") or []
                    if n.get("ProcessNumber") == final["process_number"]), None)
        if hit and hit.get("Id"):
            det = client.detail("Dossie/GetNotificationForAcppDetails",
                                {"entityId": hit["Id"]})
            info = det.get("Information") or {}
            offerers = info.get("VendorOfferers") or []
            names = [str(o.get("VendorName") or o.get("Name") or "")
                     for o in offerers if isinstance(o, dict)]
            names = [n for n in names if n]
            if names:
                final["bidders"] = names
            final["source_url"] = (ESPP_BASE + "PublicAccess/home.aspx#/dossie-acpp/"
                                   + str(hit["Id"]))
    except Exception as e:
        print(f"[live] award detail {final['process_number']} failed: {e}", file=sys.stderr)
    for rd in rounds + [final]:
        rd.pop("_notice_id", None)
        rd.pop("_cancel_id", None)
    return rounds + [final]


def live_rounds_by_process(rows):
    """Automatic cancelled->republished timelines for single-bidder rows."""
    client = None
    fresh = []
    try:
        client = EsppClient()
        fresh = fetch_live_cancellations(client, 999 if BACKFILL else CANCEL_MONTHS)
    except Exception as e:
        # ESPP blocks some datacenter IPs (403). The uploaded archive
        # still lets the investigation run; live-status.json says why.
        LIVE_STATUS["error"] = (LIVE_STATUS["error"] + f" cancellations: {e}").strip()
        print(f"[live] cancellations fetch failed ({e}); using archive", file=sys.stderr)
    merged = {c.get("Id") or c.get("ProcessNumber"): c
              for c in _load_archive("cancellations.json.gz")}
    for c in fresh:
        merged[c.get("Id") or c.get("ProcessNumber")] = c
    cancellations = list(merged.values())
    _save_archive("cancellations.json.gz", cancellations)
    LIVE_STATUS["cancellations"] = len(cancellations)
    print(f"[archive] {len(cancellations)} cancellations in total (all years)")
    matched = match_republications(rows, cancellations)
    LIVE_STATUS["matched_single_bidder"] = len(matched)
    print(f"[live] {len(matched)} single-bidder contracts follow a cancelled "
          f"round of the same purchase")
    by_process = {}
    # Enrich the highest-value candidates with bidders/requirements.
    row_by_id = {id(r): r for r in rows}
    recent = datetime.now() - timedelta(days=730)
    ranked = sorted(matched.items(),
                    key=lambda kv: (0 if (row_by_id[kv[0]].get("contract_date") or datetime.min) >= recent else 1,
                                    -(row_by_id[kv[0]].get("value") or 0)))
    for rank, (row_id, cancelled_rounds) in enumerate(ranked):
        row = row_by_id[row_id]
        if rank < LIVE_DETAIL_MAX and client is not None:
            rounds = enrich_rounds(client, row, cancelled_rounds)
        else:
            final = {"case_id": cancelled_rounds[0]["case_id"],
                     "process_number": row.get("notice_id") or "",
                     "authority": row.get("authority") or "",
                     "subject": row.get("subject") or "", "published": "",
                     "deadline": "", "outcome": "awarded", "cancel_reason": "",
                     "bidders": [row["contractor"]] if row.get("contractor") else [],
                     "winner": row.get("contractor") or "",
                     "estimated_value": str(row.get("estimated_value") or ""),
                     "procedure": row.get("procedure") or "", "requirements": "",
                     "source_url": ESPP_BASE + "PublicAccess/home.aspx#/notices"}
            rounds = [{k: v for k, v in r.items() if not k.startswith("_")}
                      for r in cancelled_rounds] + [final]
        if row.get("notice_id"):
            by_process[row["notice_id"]] = rounds
    return by_process


def detect_flags(row, medians, history, registry):
    flags = []
    if row.get("bidders") is not None and row["bidders"] == 1:
        flags.append({"id": "single_bidder"})

    proc = (row.get("procedure") or "").lower()
    # A negotiated procedure alone is not proof that no notice was published.
    no_notice_terms = ("без објавување", "без претходно објавување", "без објавен", "without publication",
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

    est, val = row.get("estimated_value"), row.get("value") or 0
    if est and val:
        ratio = val / est
        if ratio > 1.0:
            flags.append({"id": "above_estimate", "p": round(ratio * 100)})
        elif ratio >= 0.98:
            flags.append({"id": "price_at_estimate", "p": round(ratio * 100)})
    hi, lo = row.get("highest_offer"), row.get("lowest_offer")
    if hi and lo and hi == lo and (row.get("bidders") or 0) > 1:
        flags.append({"id": "identical_bids", "p": row.get("bidders")})
    if val >= 10_000_000 and not (row.get("beneficial_owners") or "").strip():
        flags.append({"id": "owner_opacity"})
    cd = row.get("contract_date")
    if cd and cd.month == 12 and cd.day >= 20 and row.get("bidders") == 1:
        flags.append({"id": "year_end_single"})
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
        elif flag["id"] == "republished_single":
            # 1 cancelled round = 30, each extra cancelled round +5, cap 40.
            weight = min(25 + 5 * max(1, flag.get("p", 1)), 40)
        elif flag["id"] == "repeat_single":
            # 1 earlier competitive procedure = 15, cap 25.
            weight = min(10 + 5 * max(1, flag.get("p", 1)), 25)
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
            "estimated_fallback_count": 0, "estimated_fallback_value": 0,
            "institutions": set(), "owners": {}, "owner_statuses": {}, "contracts": [],
            "first_date": None, "last_date": None, "undated": 0,
        })
        # Keep the longest supplied display name, without attempting fuzzy merges.
        if len(name) > len(company["name"]):
            company["name"] = name
        company["contracts_count"] += 1
        if item.get("value_source") == "estimated":
            company["estimated_fallback_count"] += 1
            company["estimated_fallback_value"] += int(item.get("value") or 0)
        else:
            company["total_recorded_value"] += int(item.get("value") or 0)
        signed = parse_date(item.get("contract_date") or item.get("awarded"))
        if signed:
            if company["first_date"] is None or signed < company["first_date"]:
                company["first_date"] = signed
            if company["last_date"] is None or signed > company["last_date"]:
                company["last_date"] = signed
        else:
            company["undated"] += 1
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
            "estimated_fallback_count": company["estimated_fallback_count"],
            "estimated_fallback_value": company["estimated_fallback_value"],
            # The count and the value above cover exactly the contracts
            # signed between these two dates (plus undated rows, counted
            # separately). The UI must always show them together.
            "first_contract_date": company["first_date"].strftime("%d.%m.%Y") if company["first_date"] else "",
            "last_contract_date": company["last_date"].strftime("%d.%m.%Y") if company["last_date"] else "",
            "undated_contracts_count": company["undated"],
            "institutions_count": len(company["institutions"]),
            "institutions": sorted(company["institutions"]),
            "owners": sorted(company["owners"].values(), key=str.casefold),
            "owner_statuses": company["owner_statuses"],
            "shared_owner_links": related,
            "contracts": company["contracts"][:12],
        })
    result.sort(key=lambda c: (-c["contracts_count"], c["name"].casefold()))
    all_dates = [parse_date(i.get("contract_date") or i.get("awarded")) for i in feed]
    all_dates = [d for d in all_dates if d]
    return {
        "dataset_contracts_count": len(feed),
        "dataset_first_contract_date": min(all_dates).strftime("%d.%m.%Y") if all_dates else "",
        "dataset_last_contract_date": max(all_dates).strftime("%d.%m.%Y") if all_dates else "",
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
            "period_metric": "contracts_count and total_recorded_value cover exactly the same contracts in this dataset, signed from first_contract_date to last_contract_date. total_recorded_value sums signed contract prices only; contracts without a signed price are counted separately in estimated_fallback_count/value and are NOT included. Undated rows are counted in undated_contracts_count. These are not lifetime totals for the company.",
        },
    }


def _archive_or_fetch(name, fetch_fn):
    archived = _load_archive(name)
    if not ESPP_LIVE:
        return archived
    try:
        fresh = fetch_fn(EsppClient())
        merged = {r.get("Id") or r.get("ProcessNumber"): r for r in archived}
        for r in fresh:
            merged[r.get("Id") or r.get("ProcessNumber")] = r
        out = list(merged.values())
        _save_archive(name, out)
        return out
    except Exception as e:
        LIVE_STATUS["error"] = (LIVE_STATUS["error"] + f" {name}: {e}").strip()
        print(f"[live] {name} fetch failed ({e}); using archive", file=sys.stderr)
        return archived


def fetch_plans(client):
    plans, start = [], 0
    while True:
        page = client.grid("AnnualProcurementPlans/GetPublicAnnualPlansGridData",
                           {}, ["Year", "ContractingInstitutionName",
                                "AnnouncementDate"], 2, start, 500)
        data = page.get("data") or []
        if not data:
            break
        plans += data
        start += len(data)
        if len(plans) >= (page.get("recordsTotal") or 0):
            break
    return plans


def fetch_notices(client, limit=15000):
    cols = ["ProcessNumber", "ContractingInstitutionName", "Subject",
            "AnnouncementDate", "FinalDay", "IsComplained",
            "EntityProcedureType", "IsSmallPublicProcurement"]
    notices, start = [], 0
    while len(notices) < limit:
        page = client.grid("Services/Notices.asmx/GetGridData", {}, cols,
                           3, start, 500)
        data = page.get("data") or []
        if not data:
            break
        notices += data
        start += len(data)
    return notices


def contextual_flags(rows):
    """Cross-contract indicators: splitting, capture, authority profile,
    annual-plan discipline, notice window/complaints."""
    from collections import defaultdict
    out = defaultdict(list)
    groups = defaultdict(list)
    for r in rows:
        if r.get("contract_date") and r.get("contractor"):
            groups[(_norm_text(r.get("authority")), _norm_text(r.get("contractor")),
                    _norm_text(r.get("subject"))[:60])].append(r)
    for group in groups.values():
        if len(group) < 3:
            continue
        for r in group:
            window = [x for x in group
                      if abs((x["contract_date"] - r["contract_date"]).days) <= 30]
            if len(window) >= 3:
                out[id(r)].append({"id": "split_purchase", "p": len(window)})
    spend, total, single, count = (defaultdict(float), defaultdict(float),
                                   defaultdict(int), defaultdict(int))
    for r in rows:
        if not r.get("contract_date"):
            continue
        key = (_norm_text(r.get("authority")), r["contract_date"].year)
        total[key] += r.get("value") or 0
        count[key] += 1
        if r.get("bidders") == 1:
            single[key] += 1
        spend[key + (_norm_text(r.get("contractor")),)] += r.get("value") or 0
    for r in rows:
        if not r.get("contract_date"):
            continue
        key = (_norm_text(r.get("authority")), r["contract_date"].year)
        share = (spend[key + (_norm_text(r.get("contractor")),)] / total[key]
                 if total[key] else 0)
        if share > 0.5 and count[key] >= 5:
            out[id(r)].append({"id": "authority_capture", "p": round(share * 100)})
        if count[key] >= 20 and single[key] / count[key] > 0.6:
            out[id(r)].append({"id": "authority_single_rate",
                               "p": round(single[key] / count[key] * 100)})
    plans = _archive_or_fetch("plans.json.gz", fetch_plans)
    if plans:
        plan_by = {(_norm_text(pl.get("ContractingInstitutionName")), pl.get("Year")): pl
                   for pl in plans}
        for r in rows:
            if not r.get("contract_date"):
                continue
            pl = plan_by.get((_norm_text(r.get("authority")), r["contract_date"].year))
            if pl is None:
                out[id(r)].append({"id": "plan_missing"})
            elif (pl.get("CurrentVersion") or 0) >= 7:
                out[id(r)].append({"id": "plan_versions", "p": pl.get("CurrentVersion")})
    notices = _archive_or_fetch("notices.json.gz", fetch_notices)
    notice_by = {n.get("ProcessNumber"): n for n in notices if n.get("ProcessNumber")}
    for r in rows:
        n = notice_by.get(r.get("notice_id"))
        if not n:
            continue
        pub = parse_date((n.get("AnnouncementDate") or "")[:10])
        dl = parse_date((n.get("FinalDay") or "")[:10])
        if pub and dl and 0 < (dl - pub).days < 10:
            out[id(r)].append({"id": "short_window", "p": (dl - pub).days})
        if n.get("IsComplained"):
            out[id(r)].append({"id": "complaint"})
    return out


def main():
    rows = fetch_contracts()
    registry = load_registry()
    medians = category_medians(rows)
    history = winner_history(rows)

    feed = []
    seen_ids = {}
    repeats = repeat_history(rows)
    rounds_by_process = load_rounds()
    context = contextual_flags(rows)
    if ESPP_LIVE:
        try:
            for proc, rounds in live_rounds_by_process(rows).items():
                rounds_by_process.setdefault(proc, rounds)
        except Exception as e:
            LIVE_STATUS["error"] = (LIVE_STATUS["error"] + f" matching: {e}").strip()
            print(f"[live] republication matching failed: {e}", file=sys.stderr)
    for index, row in enumerate(rows):
        flags = detect_flags(row, medians, history, registry)
        group, earlier, competitive = repeats.get(id(row), (None, 0, 0))
        cancelled = [r for r in rounds_by_process.get(row.get("notice_id"), []) if r["outcome"] == "cancelled"]
        if row.get("bidders") == 1 and cancelled:
            flags.append({"id": "republished_single", "p": len(cancelled), "points": WEIGHTS["republished_single"]})
        if row.get("bidders") == 1 and earlier:
            flags.append({"id": "repeat_single", "p": earlier, "q": competitive, "points": WEIGHTS["repeat_single"]})
        flags.extend(context.get(id(row), []))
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
            "rounds": rounds_by_process.get(row.get("notice_id")) if row.get("bidders") == 1 and cancelled else None,
            "republication": (republication_summary(
                rounds_by_process.get(row.get("notice_id")), row.get("contractor"))
                if row.get("bidders") == 1 and cancelled else None),
            "investigation": (investigation_summary(
                rounds_by_process.get(row.get("notice_id")), row.get("contractor"))
                if row.get("bidders") == 1 and cancelled else None),
            "value_source": row.get("value_source", "signed"),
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

    def write_json_gz(path, payload):
        with open(path + ".tmp", "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, separators=(",", ":"))
        os.replace(path + ".tmp", path)
        with open(path, "rb") as src, gzip.open(path + ".gz", "wb") as dst:
            dst.write(src.read())

    # Everything ESPP has, partitioned by contract year so the page
    # stays fast: feed-YYYY.json.gz per year + years.json index.
    # feed.json keeps the most recent year for compatibility.
    by_year = {}
    for item in feed:
        year = (item.get("contract_date") or "")[-4:]
        by_year.setdefault(year if year.isdigit() else "undated", []).append(item)
    years = sorted((y for y in by_year if y.isdigit()), reverse=True)
    site_dir = os.path.dirname(os.path.abspath(FEED_OUT))
    for year, items in by_year.items():
        write_json_gz(os.path.join(site_dir, f"feed-{year}.json"), items)
        os.remove(os.path.join(site_dir, f"feed-{year}.json"))  # gz only: repo stays small
    write_json_gz(os.path.join(site_dir, "years.json"),
                  {"years": [{"year": y, "contracts": len(by_year[y])} for y in years],
                   "total_contracts": len(feed),
                   "undated_contracts": len(by_year.get("undated", []))})
    write_json_gz(FEED_OUT, by_year[years[0]] if years else feed)
    LIVE_STATUS["total_contracts"] = len(feed)
    LIVE_STATUS["generated_at"] = datetime.now().isoformat(timespec="seconds")
    write_json_gz(os.path.join(site_dir, "live-status.json"), LIVE_STATUS)
    print(f"[publish] years {years[-1] if years else '-'}–{years[0] if years else '-'}: "
          + ", ".join(f"{y}={len(by_year[y])}" for y in years[:6]))
    company_index = build_company_index(feed)
    os.makedirs(os.path.dirname(os.path.abspath(COMPANY_OUT)), exist_ok=True)
    company_temp = COMPANY_OUT + ".tmp"
    with open(company_temp, "w", encoding="utf-8") as f:
        json.dump(company_index, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(company_temp, COMPANY_OUT)
    with open(COMPANY_OUT, "rb") as src, gzip.open(COMPANY_OUT + ".gz", "wb") as dst:
        dst.write(src.read())
    print(f"[publish] {company_index['company_count']} companies → {COMPANY_OUT} "
          f"({company_index['companies_with_owner_data']} with owner data; "
          f"{company_index['shared_owner_name_groups']} exact-name shared-owner groups)")
    print(f"[publish] {len(feed)} items → {FEED_OUT} "
          f"({sum(1 for i in feed if i['risk'] >= 70)} high-risk; "
          f"mean evidence coverage {round(statistics.mean(i['evidence_coverage'] for i in feed)) if feed else 0}%)")


if __name__ == "__main__":
    main()
