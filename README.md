# mtg-lakehouse

A Databricks lakehouse that builds a daily price history for Magic: The Gathering card printings from Scryfall's bulk data.

Scryfall only publishes today's prices. There's no history to download, so I capture its builds on a schedule, keep the raw files, and turn them into a typed, deduplicated price series. It grows by about 365,000 price observations a day.

**Stack:** Python, PowerShell and Windows Task Scheduler (ingest), Databricks Free Edition, Unity Catalog, Delta Lake, Spark SQL with `VARIANT`.

## Architecture

```mermaid
flowchart LR
    S[Scryfall bulk API<br/>default_cards, 2 builds a day] -->|ingest.py<br/>Task Scheduler, 2x daily| L[Landing<br/>gzipped JSONL + manifest<br/>one folder per ingest_date]
    L -->|upload to UC volume| B[Bronze<br/>one row per raw JSON line<br/>+ lineage columns]
    B --> P[Silver<br/>silver_price_observation<br/>card x day x price type]
    B --> C[Silver<br/>silver_card_printing<br/>one row per printing]
    P -.-> G[Gold<br/>star schema<br/>designed, not built]
    C -.-> G
```

| Layer | Table / location | Grain | Notes |
|---|---|---|---|
| Landing | `data/raw/default_cards/ingest_date=YYYY-MM-DD/` | one file per Scryfall build | Files exactly as downloaded, plus a manifest with SHA-256 and sizes |
| Bronze | `bronze_default_cards` | one row per JSON line | Raw line as a string, plus `ingest_date`, `source_file`, `source_version` |
| Silver | `silver_price_observation` | card x snapshot date x price type | `DECIMAL` prices. A missing price is no row, never 0 |
| Silver | `silver_card_printing` | one row per printing, latest build | 38 typed columns, plus the full record as `VARIANT` |

## The numbers

| What | Value |
|---|---|
| Builds captured | 22 (Nov 27 and 28, then two a day from Dec 15 to 24) |
| Bronze rows | 2,646,773 across the 22 files, every file loaded once |
| Printings per build | 120,276 on Nov 27, 120,314 on Dec 23 |
| Printings with at least one price | 110,553 (Dec 24) |
| Price observations per day | about 365,000 |
| Prices that change from one day to the next | 58,000 to 80,000 a day (16% to 22%), about 72,000 on average for Dec 16 to 24 |

On all 10 days compared, more prices went down than up. That's a count of price values, not a measure of how much money moved, so it doesn't say the market fell.

**Grain check:** one build per day, about 365k rows per date, no duplicates.

![Grain check: one build per day and grain_unique true on every date](docs/reconciliation.png)

**Day-over-day price changes.** `compared` is 0 on Nov 27 (no day before it) and on Dec 15 (after the gap below).

![Day-over-day price changes from silver](docs/price_changes.png)

## Design decisions

**1. Land raw JSONL, parse late.** Ingest doesn't parse card data. It downloads Scryfall's gzipped JSONL to a `.part` file, checks the size against Scryfall's catalogue, renames it, and writes the manifest last. If a run dies partway, the file keeps its `.part` name, and bronze only reads `*.jsonl.gz`, so a partial file never gets loaded. Bronze stores each JSON line as a string. Silver parses it with `VARIANT`. Records don't all carry the same fields (Scryfall leaves keys out when they don't apply), so parsing late means a field showing up or disappearing can't break the load, and the full raw record is always there.

**2. Two dates on every row.** `snapshot_date` is the UTC date of Scryfall's build. `ingest_date` is the UTC date I downloaded it. They aren't always the same: the Nov 27 and 28 builds were downloaded the next day. Dating prices by download would put them on the wrong day.

**3. One snapshot per day, from a source that builds twice a day.** Scryfall builds `default_cards` at about 10:06 and 22:06 UTC, and I capture both. When I diffed the two Dec 15 builds, only 2 prices differed across all 120,307 cards. Twice a day adds rows, not information, so silver keeps the latest build of each UTC day (`row_number()` + `QUALIFY`). The morning build stays in bronze, and it becomes that day's snapshot automatically if the evening capture fails.

**4. Multi-face cards.** Double-faced and similar cards keep some fields only on their faces. What I found in the data, and what silver does:
- 92 `reversible_card` printings have no top-level `oracle_id`. On all 92, both faces have the same one, so silver takes it from the first face.
- For `type_line`, `mana_cost` and `oracle_text`, silver joins the non-empty face values with `' // '`, which is how Scryfall builds them. I checked this against the cards where Scryfall does give a top-level `type_line` or `mana_cost`: everything matched except the `type_line` on 2 split cards.
- `power`, `toughness` and `loyalty` have no Scryfall convention, so each face keeps its position. `'3 // '` means only the front face has a power.

**5. Fail loudly.**
- Ingest exits with an error if the download size doesn't match the catalogue, so Task Scheduler retries.
- Prices are converted with `CAST`, not `try_cast`. A bad price string stops the load instead of quietly becoming null.
- Checks assert the grain on every date (`count(*) = count(DISTINCT card_id, price_type)`). For the Nov 27 build, the price table has exactly as many rows as bronze has non-null prices: 364,029.
- File size isn't used as a check. The two Dec 15 builds had almost the same content, but one compressed 31% smaller than the other.

**6. Deduplicate by build, not by download.** If a build gets downloaded twice, silver uses the earliest download. Ingest also skips any build that's already landed with a manifest, so retries and the second daily trigger don't download it again.

## Designed, not built

These are designed and written down, but they aren't in the code.

- **Three grains from three Scryfall files.** I only ingest `default_cards` (one row per printing). The design adds `oracle_cards` (one row per card across all its printings, about 3 printings per card on average) and `unique_artwork` (one row per illustration). Each grain comes from Scryfall's own deduplicated file instead of dedup logic I'd write myself.
- **Card migrations.** Scryfall sometimes merges or deletes card IDs and publishes them in a `/migrations` feed. The design reads that feed so past prices don't point at IDs that no longer exist. What happens to the price history of a deleted ID is still an open decision.
- **Gold layer.** A star schema: `fact_price_snapshot` at printing x date x price type, with card, set, artwork and price-type dimensions.
- **Scheduled Databricks job.** I run bronze and silver by hand. Ingest runs on a schedule on my laptop, and I upload the files to the Unity Catalog volume manually.

## Known gap

There's no data from Nov 29 to Dec 14. I was capturing by hand then, and nothing was captured in that window. Scryfall's catalogue only points to the current build, so I can't go back for missed days. Scheduled capture started Dec 15 and has run twice a day since. The day-over-day query only compares consecutive days, so the gap doesn't show up as one giant day of changes.

## Repository layout

| Path | What it is |
|---|---|
| `ingest.py` | Downloads the current `default_cards` build: `.part` then rename, size check, skip if already landed, manifest written last |
| `scripts/run_ingest.ps1` | Task Scheduler wrapper. Logs to `logs/ingest.log` and passes the exit code through so failed runs get retried |
| `notebooks/bronze_default_cards.py` | Loads every landed file into bronze with lineage columns, plus row count checks |
| `notebooks/silver_default_cards.py` | Builds both silver tables and their checks |
| `notebooks/explore_silver.py` | The profiling queries behind the decisions above, and the day-over-day price change query |
| `explore_catalogue.py`, `profile_default_cards.py` | Early profiling of Scryfall's catalogue and records |

## Running it

1. `python ingest.py` downloads the current build to `data/raw/`. Standard library only.
2. Upload the `ingest_date=` folders to `/Volumes/workspace/mtg/raw/default_cards/`.
3. In Databricks, run `notebooks/bronze_default_cards.py`, then `notebooks/silver_default_cards.py`.

## Data and usage

Card data and prices come from [Scryfall](https://scryfall.com/docs/api). This repo doesn't republish their data (`data/` is git-ignored) or store card images, and ingest sends a descriptive User-Agent. Scryfall's prices are daily estimates (USD from TCGplayer, EUR from Cardmarket, MTGO tix from Cardhoarder), not live market prices.

Built with AI pair programming (Claude). The design decisions and data validation are mine.
