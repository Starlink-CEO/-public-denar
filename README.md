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
