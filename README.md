# Inside Airbnb on Databricks: incremental loads with Delta Lake

[![ci](https://github.com/Jones51/databricks-delta-airbnb/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Jones51/databricks-delta-airbnb/actions/workflows/ci.yml)
![Databricks](https://img.shields.io/badge/Databricks-Free_Edition-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-MERGE-00ADD4)
![PySpark](https://img.shields.io/badge/PySpark-4.2-E25A1C?logo=apachespark&logoColor=white)

A PySpark pipeline that loads two snapshots of the London [Inside Airbnb](https://insideairbnb.com/get-the-data/) listings (June and September 2026) into Delta tables, updates the listings that changed with `MERGE` and compares each listing's price between the two dates.

**Running the same load twice changes nothing:** the second `MERGE` reports 0 updates and 0 inserts.

## Business problem

Listing data arrives as periodic full snapshots. The goal is to keep one up-to-date row per listing without duplicates, keep the history, and measure how prices moved between snapshots.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/diagrams/architecture-dark.png">
  <img alt="CSV snapshots in a Unity Catalog volume are cleaned and hashed into listings_snapshots, which feeds listings_current through MERGE and listing_price_changes through LAG." src="docs/diagrams/architecture.png" width="100%">
</picture>

## Results

| Step | Updated | Inserted | Rows in `listings_current` |
| --- | ---: | ---: | ---: |
| June | 0 | 92,638 | 92,638 |
| September | 47,390 | 10,304 | 102,942 |
| September again | **0** | **0** | **102,942** |

| First September run | Second September run |
| --- | --- |
| ![MERGE with 47,390 updated and 10,304 inserted rows](img/merge_01.png) | ![Second MERGE with 0 updated and 0 inserted rows](img/merge_02.png) |

Of the 81,650 listings present in both snapshots, 48,558 have a price on both dates: 14,075 went up, 25,365 went down and 9,118 stayed the same. The median change is -0.94%.

![Price change summary in Databricks](img/price-changes.png)

## Why MERGE

- **`INSERT` alone would duplicate.** Listings present in both snapshots would appear twice.
- **`MERGE` updates and inserts in one atomic operation.** It changes the listings that are different, adds the new ones and leaves the others as they are.
- **Overwriting the whole table would also work at this size**, because the full history is available. `MERGE` limits the change to the rows that need it and reports how many were updated and inserted.

The full statement is in [`current.py`](src/airbnb_delta/current.py).

## What happens if the load runs twice

The result is the same: the load is idempotent. Each table gets there in its own way.

| Table | On the second run |
| --- | --- |
| `listings_snapshots` | `replaceWhere` replaces only the rows of that snapshot date. The date comes from the file, so the same file always lands on the same date |
| `listings_current` | `listing_id` finds the existing listing, so it is **not inserted again**. `row_hash` shows that its content is the same, so it is **not updated** |
| `listing_price_changes` | Rebuilt from the history, with the same result |

Late files are safe too. The `MERGE` source keeps only the newest row of each listing (`ROW_NUMBER`), so a July file that arrives after September does not overwrite newer data. This also avoids the error Delta raises when two source rows try to update the same target row.

## Why two listings tables

`MERGE` replaces the old price with the new one. With only `listings_current`, there would be no June price left for `LAG` to compare. `listings_snapshots` keeps every date; `listings_current` answers what each listing looks like now.

## Data decisions

- **Only business columns enter the hash.** Scrape metadata is different in every file and would mark every listing as changed.
- **An empty price is unknown, not zero.** About a third of the rows have no price, so their price change is null.
- **The current table follows the latest file**, even when its price is empty. The earlier price stays in the history.
- **Listings missing from the newest file are kept.** Not being scraped does not prove that a listing was removed.
- **`bedrooms` is not loaded.** It is empty in 26% of the June rows and 0.05% of the September rows, which would look like thousands of changes.
- **A price change is not proof of a host decision.** Season and the dates quoted during the scrape can also move the price.

## Known limitations

- About 35% of the September rows are marked `previous scrape`, carried over from an earlier scrape. They are included in the results.
- In `listings_current`, `snapshot_date` is the date of the last change, not the last time the listing was seen.

## Tests

The transformations are Python functions, so they run outside Databricks with local Spark and Delta. [GitHub Actions](.github/workflows/ci.yml) runs the [tests](tests/) on every push. They cover:

- price parsing, types and multi-line text
- the same load running twice
- a late snapshot
- price changes, including missing and equal prices

You need [uv](https://docs.astral.sh/uv/) and Java 17, on Linux, macOS or WSL2.

```bash
uv sync
uv run ruff check .
uv run pytest
```

On WSL2 with the repository under `/mnt/c`, keep the virtual environment on the Linux disk:

```bash
export UV_PROJECT_ENVIRONMENT=~/.venvs/databricks-delta-airbnb
```

## Run it on Databricks

1. Create the schema and the volume:

   ```sql
   CREATE SCHEMA IF NOT EXISTS workspace.airbnb;
   CREATE VOLUME IF NOT EXISTS workspace.airbnb.raw;
   ```

2. Download the detailed London `listings.csv.gz` of each snapshot and upload them to the volume as `2026-06-listings.csv.gz` and `2026-09-listings.csv.gz`.

   ![Unity Catalog volume with the June and September listings files](img/databricks-volumes_v2.png)

3. In your Home folder, create a Git folder from this repository.
4. Run [`01_load_snapshot`](notebooks/01_load_snapshot.py) with `snapshot_month` = `2026-06`, then [`02_merge_current`](notebooks/02_merge_current.py).
5. Repeat both with `2026-09`, then run [`03_price_changes`](notebooks/03_price_changes.py).

## Project layout

```text
.
├── notebooks/            # Databricks notebooks that call the functions in src
├── src/airbnb_delta/
│   ├── listings.py       # read, clean and store a snapshot
│   ├── current.py        # MERGE into the current table
│   └── price_changes.py  # LAG over the history
├── tests/                # local Spark and Delta tests
├── docs/diagrams/        # architecture diagram (light and dark)
└── img/                  # screenshots
```

---

Data: [Inside Airbnb](https://insideairbnb.com/), licensed under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
