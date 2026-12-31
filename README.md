# Public Denar

A static public-procurement transparency app for North Macedonia. The site reads
`site/feed.json`; `pipeline.py` builds that feed from the ESPP/e-nabavki contract
CSV export.

## Important source-data correction

The supplied `data/Contracts.csv` export uses English field names such as
`ProcessNumber`, `ContractNumber`, `ContractDate`, `AgreementStartDate`,
`AgreementEndDate`, `NumberOfOffers`, `VendorName`, `EstimatedPrice`,
`ContractPriceWithoutVat`, and `ContractPrice`. The pipeline maps these actual
headers directly and retains the contract number, dates, vendor, bid count,
prices, beneficial-owner text, and other available fields in the feed.

If a field is absent from a particular export, the UI marks it as unavailable
rather than fabricating it. The supplied CSV does not provide a reliable direct
document URL, a distinct award-decision date, amendment history, or a CPV
classification in its current header set. Those facts therefore cannot be
reconstructed from this file alone.

## Build the feed locally

Python 3.10+; no third-party packages required.

```bash
python -m unittest discover -s tests -v
python pipeline.py
```

By default the pipeline reads `data/Contracts.csv`. It can instead use a
current ESPP CSV download URL:

```bash
ESPP_CSV_URL="https://.../download.csv" python pipeline.py
```

If the remote URL fails or returns HTML, the pipeline falls back to the bundled
CSV. Optional settings:

- `FEED_OUT` — output path (default `feed.json`; GitHub Actions sets
  `site/feed.json`).
- `LOOKBACK_DAYS` — contract-date lookback; default `0` (all rows); set a positive value to limit by contract date.
- `REGISTRY_CSV` — optional registry export with `company_name`,
  `registered_date`, `founders`, `beneficial_owner`, and `address`.
- `ANTHROPIC_API_KEY` and `AI_MAX_ITEMS` — optional AI summaries. AI is disabled
  by default (`AI_MAX_ITEMS=0`) to avoid thousands of paid calls. When enabled,
  keep the cap small and review outputs before publication.

## Risk-score interpretation

The score is a capped sum of detected indicators, not a probability or finding
of misconduct. Each indicator now carries its point contribution. A score of
45 can mean (for example) 25 points for a one-bidder procurement plus 20 points
for a repeat-winner pattern. That score should be assessed together with the
evidence-coverage percentage.

The repeat-winner check now uses the latest 10 **distinct procurement process
numbers** per authority and ignores blank vendor names. Multiple contract/lot
rows belonging to the same process no longer inflate the count. Missing bidder
counts are not treated as zero bidders or as a single-bidder finding. A
negotiated procedure is not automatically described as a procedure without
notice; that stronger flag requires explicit no-publication wording.

Indicators that require data not present in the export (for example, comparing
beneficial owners across all competing bidders, company-registration age
without a registry source, or price benchmarking without CPV categories) are
not asserted.

## Tests

The tests cover the real export header mapping, numeric/date parsing, blank
vendor handling, de-duplication of tender lots in repeat-winner analysis,
missing bidder counts, and score bounds.

## Company Intelligence and Ownership Network

The daily pipeline now publishes `site/companies.json` alongside `site/feed.json`.
The Companies tab is lazy-loaded so the additional company index is not downloaded
until a visitor opens that tab. It provides company profiles, procurement history,
recorded contract-value aggregates, disclosed beneficial-owner names, and exact
owner-name matches that occur across more than one company.

Important data limitations are intentionally visible in the UI:

- This ESPP export does not provide a stable company registration identifier, so
  company records are grouped by normalized legal name only. Similar but non-identical
  names are not fuzzy-merged.
- Owner relationships are exact normalized text matches from the source's
  `BeneficialOwners` field and are included only where `BeneficialOwnerStages`
  indicates that beneficial-owner data is present. A matching name is a research
  lead, not proof that two records refer to the same natural person or that companies
  are related in a legally meaningful way.
- The source may report no information, lack of consent, or contracts from before
  implementation of beneficial-owner disclosure. Those statuses are not treated as
  evidence of concealed ownership.
- `total_recorded_value` is the sum of values in the source rows. It is not verified
  cash paid, revenue, profit, or a payment total; row/lot structure may affect it.
- Company profiles show a bounded list of recent source records; the full tender
  dataset remains in `site/feed.json`.

The workflow must publish and commit both generated files. It sets `COMPANY_OUT` to
`site/companies.json` and stages both JSON files before pushing the daily update.

## Contract-count / recorded-value period (fixed)

`contracts_count` and `total_recorded_value` for a company cover **only the
contracts in this dataset signed from `first_contract_date` to
`last_contract_date`** (undated rows, if any, are in
`undated_contracts_count`). They are not lifetime totals. The company
profile, the company list and the dataset header now always show that
from–to period next to both numbers, in Macedonian, Albanian and English.
`companies.json` also carries `dataset_first_contract_date`,
`dataset_last_contract_date` and `dataset_contracts_count`.

## Republication / competition-disappeared indicators

Two different indicators — do not confuse them:

1. **`republished_single` (verified, +30, +5 per extra cancelled round,
   cap 40)** — the tender was published, closed **without a winner**,
   republished, and in the end only one bidder remained and won. This
   needs data the awarded-contracts export does **not** contain:
   cancelled procedures, losing bidders and tender requirements.
   It therefore fires only from `data/Rounds.csv` (or `ROUNDS_CSV`),
   one row per publication of the same case:

   ```
   case_id;process_number;authority;subject;published;deadline;outcome;cancel_reason;bidders;winner;estimated_value;procedure;requirements;source_url
   case-1;01234/2026;Општина X;Гориво;01.01.2026;20.01.2026;cancelled;reason from ESPP;Firm A|Firm B|Firm C;;1000000;Отворена постапка;requirements as published;https://e-nabavki.gov.mk/...
   case-1;02345/2026;Општина X;Гориво;01.02.2026;10.02.2026;awarded;;Firm A;Firm A;1100000;Отворена постапка;changed requirements;https://e-nabavki.gov.mk/...
   ```

   `outcome` accepts `cancelled`/`поништен` and `awarded`/`доделен`;
   `bidders` lists every company that bid in that round, separated by `|`.
   The app then shows the full timeline: publication count, cancellations,
   who bid each round, who bid earlier but was absent at the end, the
   cancellation reasons, and what changed between rounds (requirements,
   estimate, procedure, subject, days to bid). Populate rows only from
   ESPP notice/dossier records and keep `source_url` on every row.
   An empty `Rounds.csv` (header only) means this indicator correctly
   never fires — it must not be guessed from awarded contracts.

2. **`repeat_single` — "Competition disappeared" (+15, cap 25)** — from
   awarded contracts alone: the same institution bought the same subject
   in an earlier procedure (within 3 years) with competition, and now
   there is only one bidder. The contract page lists those earlier
   procedures (winners, bidder counts, values, estimate/procedure
   changes) and tells the reader to check ESPP for cancelled
   publications in between. This is a lead for checking, **not** proof
   a tender was tailored for the winner; budget, market and deadline
   explanations are shown in the UI text.

### Where the Rounds data lives in ESPP (checked 31.12.2026, no login)

- **Cancellations are public:** Известувања → Поништување на постапки
  (`#/cancelations`) — filter by authority, procedure type, notice
  number, cancellation reason and date; the list itself shows the
  reason, and each detail page adds subject, whole-procedure vs lot,
  additional free-text reason and a document download.
- **All bidders are partly public:** the award notice
  (`#/notifications-for-acpp` → detail) lists every bidder by name,
  the number of bids, and highest/lowest bid (not each loser's price).
  Tender documentation/technical specs are in the notice dossier
  documents section; no opening minutes/evaluation report was seen.
- **No CSV/Excel export** was visible on the notices, cancellations or
  award lists; "Отворени податоци" is an aggregate Power BI dashboard,
  not row-level records. Filling `Rounds.csv` at scale therefore means
  collecting dossier pages case by case (start from the 185
  "competition disappeared" contracts), unless a row-level dataset is
  obtained from the Public Procurement Bureau / data.gov.mk.
- **Linking republications:** ESPP gives no "previous notice" pointer;
  a republished tender gets a new notice number and dossier ID.
  Match rounds by authority + subject (+ CPV/lots) and chronology —
  subjects sometimes literally say "(втор пат)" / second time. The
  notice number links one publication to its own cancellation/award.

## Live connection to e-nabavki (no big CSV upload)

With `ESPP_LIVE=1` the pipeline connects directly to the public
e-nabavki.gov.mk area (no login) — the same endpoints its own web app
uses, checked 31.12.2026:

- **Contracts:** `Services/Contracts.asmx/GenerateCsvFile` +
  `DownloadCsvFile` — the official Contracts.csv export, generated in
  quarterly chunks for the last `LIVE_MONTHS` (default 18). You no
  longer upload a ~19–25 MB `Contracts.csv` to GitHub; the daily
  workflow fetches it and commits only the generated feed.
- **Cancelled tenders + reasons:** `Services/Cancelations.asmx/GetGridData`
  (paged, newest first, last `CANCEL_MONTHS`, default LIVE_MONTHS+12).
- **Republication matching:** a single-bidder contract is matched to
  earlier cancelled rounds of the same purchase (same authority +
  normalized subject, cancellation within 12 months before the
  contract, no intervening award of the same purchase). This fires
  the `republished_single` indicator automatically with the real
  cancellation reasons and source links.
- **Details for the top `LIVE_DETAIL_MAX` (default 40) matched cases
  by value:** notice publication/deadline per round
  (`Services/Notices.asmx/GetGridData`), requirement fingerprint from
  each notice dossier (`Dossie/GetDossieForEntity`), and final-round
  bidder names from the award notice
  (`Dossie/GetNotificationForAcppDetails`).
- Requests are sequential with pauses (once-a-day sync). If ESPP is
  unreachable or changes, the pipeline falls back to the bundled CSV
  and logs it. Manual `data/Rounds.csv` rows still take precedence.
- `feed.json.gz` / `companies.json.gz` are published alongside the
  JSON and the app loads the gzip version first (much smaller
  download on phones), falling back to plain JSON.

GitHub web upload limit (~25 MB) therefore only applies to the small
code files. Upload the code, then run the **daily-feed** workflow
manually once (Actions → daily-feed → Run workflow); it fetches live
data and commits the feed itself.

### No date limit: full archive + year partitions

The site shows **everything ESPP has, all years** — there is no date
limit on the data. To keep that feasible:

- One manual workflow run with **backfill = true** fetches contracts
  in quarterly chunks from 2010 to today and **all** cancellations
  (26k+) into `data/archive/*.json.gz` in the repo.
- Daily runs then fetch only the last 2 months of contracts / 3 months
  of cancellations and **merge** them into the archive, so ESPP is not
  re-downloaded in full every day.
- The feed is published partitioned by contract year
  (`site/feed-YYYY.json.gz` + `site/years.json`); the page loads the
  newest year first and older years on demand via the year selector.
  Company totals are computed over **all** years in the archive.

## Investigative feature: Repeated Tender & Competition Reduction

Every signed contract is the starting point of a retrospective
investigation over the previous 365 days. Because a republished
tender receives a new ESPP procedure number, rounds are connected by
evidence, not by number: same contracting authority (required),
subject similarity (exact = **strong** match, ≥0.75 **possible**,
≥0.55 **weak**), cancellation before the contract, and no intervening
award of the same purchase. CPV/specification data is used when the
dossier provides it; same CPV alone never merges tenders.

Each relevant dossier shows: tender history (all publications,
cancellations and reasons), competition history (companies per round
where ESPP publishes them — cancelled-round bidder names are not
published and are labelled as such), companies that disappeared,
material changes (requirements, estimated value >20%, submission
window shrinking >30%, procedure), a first→final **Tender Evolution
Comparison**, days from first to final publication, match confidence,
and a neutral classification: **low concern / requires review /
elevated risk pattern**. This is an investigative transparency
feature: it shows documentary evidence and asks why competition
decreased — it is not a finding that any company or institution acted
improperly.

Statistics safeguards: contract count and recorded value cover exactly
the same contracts and period; recorded value sums **signed** prices
only, with estimated-price fallbacks counted and disclosed separately;
undated contracts are disclosed. `site/live-status.json` reports
whether the last run really fetched live ESPP data or fell back, and
why.

## Anti-corruption detection system (indicator catalogue)

Sources connected (public, no login): annual procurement plans
(9,801), contract notices (94,566; newest 15,000 archived with
submission windows and complaint flags), cancellations (26,236 with
reasons), award decisions, assigned contracts (official CSV export),
beneficial owners. ESPP blocks GitHub Actions IPs (403), so each
source is archived under `data/archive/` and refreshed live whenever
the fetch is allowed; `site/live-status.json` proves which source ran.

Indicators (evidence patterns, never proof of wrongdoing):
- Competition: single bidder; repeated tender & competition reduction
  (cancelled→republished, confidence-scored); competition disappeared;
  identical bids (highest = lowest); short submission window;
  negotiated without publication; complaint filed.
- Price: signed price above estimate; price at estimate (≥98%, no
  discount); price anomaly vs similar contracts; annex increases.
- Concentration: authority capture (one winner >50% of an authority's
  yearly spend); authority single-bidder rate >60%; repeat winner;
  split purchase (≥3 similar contracts, same authority+company, 30 days).
- Integrity/transparency: no annual plan for authority+year; plan
  changed ≥4 times; large contract without beneficial-owner data;
  year-end single-bidder signing; newly registered winner.
