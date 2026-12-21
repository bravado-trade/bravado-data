# bravado-data

Official CLI and Python client for Bravado market data. Download historical Kalshi order-book data as Parquet, with
resumable parallel downloads and checksum verification.

## Install

Python 3.10 or newer. No dependencies beyond the standard library.

```bash
pip install git+https://github.com/bravado-trade/bravado-data
```

To also check files with pyarrow (`bravado-data verify --parquet`):

```bash
pip install "bravado-data[parquet] @ git+https://github.com/bravado-trade/bravado-data"
```

## Configure your key

Use a Data API key from the [Bravado Console](https://console.bravadotrade.com). The catalog and estimates work with
any Data API key; downloads also need the Historic Orderbook Depth product on your plan.

Either set two environment variables:

```bash
export BRAVADO_API_KEY=...
export BRAVADO_API_SECRET=...
```

or create `~/.config/bravado/credentials`, readable only by you (`chmod 600 ~/.config/bravado/credentials`):

```ini
[default]
api_key = ...
api_secret = ...
```

The secret is only used to sign requests. It is never printed or logged, and there is no command-line flag for it, so
it never lands in your shell history.

## Quickstart: a week of order-book snapshots

```bash
pip install git+https://github.com/bravado-trade/bravado-data
bravado-data estimate book_snapshots --from 2026-12-01 --to 2026-12-07
bravado-data download book_snapshots --from 2026-12-01 --to 2026-12-07 --out ./data
```

`estimate` shows the size and the price on your plan before anything is charged. `download` shows the same estimate
and asks once (add `--yes` in scripts). Then it requests the range one UTC day at a time, in order: each day's files
are downloaded in parallel and verified before the next day is requested.

```
data/
  book_snapshots/
    dt=2026-12-01/hh=00/....parquet
    dt=2026-12-01/hh=01/....parquet
    ...
    _manifest-<id>.json    one per day: the manifest, without its download links
    _report-<id>.json      one line per file: verified, size_only, or what went wrong
```

Each day is its own request, billed in whole GB (10^9 bytes, rounded up), so a week can cost up to 7 GB more than one
estimate for the whole week. In exchange, a day that is unavailable or refused never holds back the others, and a
download can be stopped and resumed at any day.

To see every dataset, its coverage and your price per GB:

```bash
bravado-data catalog          # summary
bravado-data catalog --json   # full field schemas, coverage and limitations
```

## Ranges, hours and single markets

`--from` and `--to` are inclusive UTC bounds: a day (`2026-12-01`) or an hour (`2026-12-01T05`). They mix:
`--from 2026-12-01 --to 2026-12-02T05` is the whole of December 1 and December 2 from 00:00 through 05:59.

`--ticker` asks for a single market, cut from the same files. Tickers with a dot work as they are:

```bash
bravado-data download book_snapshots --from 2026-12-13 --to 2026-12-13 --ticker KXBTCD-26DEC13-T101999.99 --out ./data
```

On `book_events`, `--ticker` also takes a series code: capital letters and digits with no `-`, the part of a market
ticker before its first `-`. It downloads every market of that series:

```bash
bravado-data download book_events --from 2026-12-10 --to 2026-12-12 --ticker KXSOL15M --out ./data
```

The series is checked before anything is charged. An unknown series stops the run (`404 UNKNOWN_SERIES`). A series
that cannot be checked yet is answered `429 SERIES_UNVERIFIABLE`, and the CLI waits and asks again. A series with many
markets can be refused as too large for one request (`409 BULK_SLICE_TOO_LARGE`, before anything is cut or charged):
the CLI then asks for that range in two halves, and halves again until each part fits, and the estimate is split the
same way. A part still too large at a single hour is reported with the sizes the api gave, and never asked again.
Series codes work on `book_events` only.

A slice, for one market or a whole series, is cut on request, as one request for up to 31 days. The CLI waits for it (the api answers
"still cutting" with a suggested wait, and the CLI asks again, which starts no second cut). Starting the cut costs one
request credit, and the download is charged as usual when the files are ready. The checks in between are free, because
the CLI repeats the same request with the same key. The files land in `data/book_snapshots/ticker=<TICKER>/<from>_<to>/`.

`estimate` accepts any range: above 31 days it asks for one estimate per 31 days and adds them up.

## Resume and verification

Run the same command again at any time: it continues where it stopped. Finished days are skipped without any api
call.

- Files already complete are checked and skipped. A partial file continues from its last byte.
- Every file is checked against its size and, when the manifest publishes one, its SHA-256. A file that does not match
  is downloaded again from zero; if it still does not match, it is kept as `<name>.corrupt` and the run fails loudly.
- Transient network or storage errors are retried with exponential backoff.
- `bravado-data verify <dataset> --from ... --to ... --out ./data` re-checks the files offline, any time later.
- One download runs per output folder at a time; a second one on the same `--out` is refused.

How each day's request can end:

- **Delivered**: downloaded and verified.
- **No data**: the api serves nothing for that day. It is listed in the summary, nothing is charged, and the run goes
  on to the next day.
- **Too large for one request**: the day is requested again in smaller parts, by hours. Each part is its own
  request: it costs one request credit when the api accepts it, and its download is charged as usual.
- **Daily allowance reached**: your plan's per-UTC-day download allowance is used up. The run stops with exit code
  `7` and prints when it resets; finished days are kept. Rerun the same command after that time.

Download links are valid for the time shown when the manifest arrives (`Links valid until ...`). If a day outlives
them, the CLI asks for fresh links for that day's missing hours only. That is a new charged request for those hours,
made at most `--max-refreshes` times per day (default 1).

If the answer to a manifest request is lost on the way (a timeout, a dropped connection, a server error), the request
may already have been charged, so the CLI never repeats it on its own, not even with `--yes`. That day is skipped and
reported; check your usage in the Console, then rerun with `--rebuy-unknown` to request it again.

Exit codes: `0` every file verified; `3` every file complete, some without a published checksum (size checked);
`1` a failure (rerun to resume); `2` usage or credentials; `4` confirmation needed; `5` a manifest request got no
usable answer (see above); `6` a slice is still being cut after `--max-wait`; `7` the daily allowance is used up.

## Read the files

With polars (lazy, good for a week of data):

```python
import polars as pl

lf = pl.scan_parquet("data/book_snapshots/dt=*/hh=*/*.parquet", hive_partitioning=True)
print(lf.collect_schema())
df = lf.head(1000).collect()
```

With pandas:

```python
import glob
import pandas as pd

files = sorted(glob.glob("data/book_snapshots/dt=2026-12-01/hh=*/*.parquet"))
df = pd.concat((pd.read_parquet(f) for f in files), ignore_index=True)
print(df.dtypes)
```

The field-level schema of each dataset is in `bravado-data catalog --json`.

## From Python

```python
from bravado_data import Client, load_credentials

client = Client(load_credentials())
quote = client.estimate("book_snapshots", "2026-12-01", "2026-12-07")
print(quote["bytes"], quote["credits"], quote["usd"])
```

Byte counts are decimal strings (they can exceed what a float holds exactly); read them with `int(...)`.

## Documentation

Bulk export, datasets, coverage and pricing: [docs.bravadotrade.com](https://docs.bravadotrade.com/kalshi/bulk-export).

## Development

```bash
pip install -e ".[test]"
pytest                 # offline: a local fake api and object store, no network
python tests/mutants.py  # breaks each guard in turn and checks that its test goes red
```

## License

MIT
