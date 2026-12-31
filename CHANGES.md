# Public Denar — fixes (31.12.2026)

Upload/replace these files in the GitHub repo, keeping the same folders:
`index.html`, `pipeline.py`, `README.md`, `tests/test_repeat.py`,
`data/Rounds.csv`, `site/feed.json`, `site/companies.json`,
`.github/workflows/daily.yml`.
(`data/Contracts.csv` is unchanged and not included.)

## 1. Total contracts + Recorded value now show their period
- Company profile: a clear note + both stat boxes now read e.g.
  "266 Total contracts signed from 26.09.2023 to 15.07.2026" and
  "921.239.739 Recorded value (MKD) — sum of the contracts signed from
  26.09.2023 to 15.07.2026", in MK/SQ/EN. It also says these are only
  the contracts in this dataset, not lifetime totals.
- Company list: every card shows "N contracts signed from … to …" and
  the value marked "(same period)".
- Companies header: dataset size and its full from–to period, plus how
  many contracts are from the last two years (the full range starts in
  1999 because of a few old rows; 16,650 of 16,733 are 2025–2026).
- Pipeline now writes authoritative `first_contract_date` /
  `last_contract_date` / `undated_contracts_count` per company and the
  dataset period into `companies.json`, so count, value and period
  always cover exactly the same contracts.

## 2. New risk indicator: cancelled → republished → only one bidder
- `republished_single` (+30, +5 per extra cancelled round, cap 40):
  tender closed without a winner, republished, finally one bidder won.
  The contract page shows the full timeline: how many publications,
  how many cancellations, who bid in every round, who bid earlier but
  was absent at the end, cancellation reasons, and what changed
  (requirements, estimate, procedure, subject, days to bid), with a
  source link per round.
- IMPORTANT DATA LIMIT: `Contracts.csv` contains only awarded
  contracts — no cancelled procedures, no losing bidders, no tender
  requirements. So this indicator reads `data/Rounds.csv` (one row per
  publication, schema + example in README). It is currently empty
  except the header, so it correctly does not fire yet. Rows must be
  filled from ESPP notice/dossier records; never guess them.
- `repeat_single` "Competition disappeared" (+15, cap 25) works today
  from awarded data: same institution + same subject had competition
  before (or the same sole winner), now one bidder. 185 contracts flag
  now, 159 of them with earlier competition. The page lists the
  earlier procedures and tells the reader to check ESPP for cancelled
  publications in between. It is a lead to check, not proof of tailoring.

## 3. Other fixes found while auditing
- `site/feed.json` in the repo was stale (no new flags) and the daily
  workflow committed only `feed.json`, never `companies.json`. Both
  are regenerated here; the workflow now runs tests and commits both.
- Negotiated-without-notice flag never fired (wording mismatch):
  now 110 contracts flag correctly.
- 13 tests pass (period totals, republication summary, risk scaling,
  competition drop, plus the previous suite). UI render checked in
  MK/EN with the real 16,733-contract feed.

## ESPP check (31.12.2026, public pages, no login)
Cancellations with reasons are public (#/cancelations); award notices
list all bidder names + highest/lowest bid; no CSV export for notices/
cancellations (open data is an aggregate Power BI dashboard); a
republished tender gets a new notice number with no pointer to the
cancelled one, so rounds are matched by authority + subject/CPV.
Details and the Rounds.csv filling guide are in README.md.

## Live e-nabavki connection (31.12.2026, evening)
The pipeline now connects live to e-nabavki.gov.mk public endpoints
(ESPP_LIVE=1 in the workflow): contracts are generated as the official
Contracts.csv in quarterly chunks (last 18 months), cancelled tenders
with reasons are fetched from the cancellations grid, and
cancelled→republished→single-bidder timelines are matched automatically
(same authority+subject, within 12 months, no intervening award), with
notice dates, requirement fingerprints and final bidder names enriched
for the top 40 matched cases by value. No more uploading a big
Contracts.csv — upload only the small code files and run the workflow.
feed/companies are also published gzipped and loaded that way first.

## No date limit (31.12.2026, later)
Checked the live repo: new code was uploaded 19:14–19:15 but
`.github/workflows/daily.yml` was still the old version, so the live
fetch had not run and the site still served the old 16,733-contract
feed. Removed date limits: BACKFILL mode fetches all years (contracts
from 2010 quarterly + all cancellations) into data/archive/, daily
runs merge incremental fetches, feed is partitioned by year with a
year selector in the UI, company totals cover all years.

## Investigative feature (31.12.2026, evening)
Repeated Tender & Competition Reduction: confidence-scored matching
(strong/possible/weak by subject similarity, same authority required,
365-day retrospective, intervening-award chain break), investigation
section in each dossier (history, competition, disappeared companies,
material changes, first→final evolution comparison, days span, match
confidence, low/review/elevated classification, neutral assessment in
MK/SQ/EN). Statistics: signed-only recorded value with estimated
fallbacks disclosed separately, undated disclosed. live-status.json
diagnostics; year feeds published gz-only to keep the repo small.
Note: the 19:39 backfill run produced 113,603 contracts (2023–2026
full) but zero republished flags and no archive commit — consistent
with live ESPP fetch failing in Actions and falling back to the
ESPP_CSV_URL secret; live-status.json will now prove which source ran.
