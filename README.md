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

`estimate` shows the size and the price on your plan before anything is charged. `download` shows the same estimate,
asks before the charged request (add `--yes` in scripts), then downloads every file in parallel:

```
data/
  book_snapshots/
    dt=2026-12-01/hh=00/....parquet
    dt=2026-12-01/hh=01/....parquet
    ...
    _manifest-<id>.json    the manifest, without its download links
    _report-<id>.json      one line per file: verified, size_only, or what went wrong
```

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

A single-market slice is cut on request. The CLI waits for it (the api answers "still cutting" with a suggested
wait, and the CLI asks again, which starts no second cut). The files land in
`data/book_snapshots/ticker=<TICKER>/<from>_<to>/`.

## Resume and verification

Run the same command again at any time: it continues where it stopped.

- Files already complete are checked and skipped. A partial file continues from its last byte.
- Every file is checked against its size and, when the manifest publishes one, its SHA-256. A file that does not match
  is downloaded again from zero; if it still does not match, it is kept as `<name>.corrupt` and the run fails loudly.
- Transient network or storage errors are retried with exponential backoff.
- `bravado-data verify <dataset> --from ... --to ... --out ./data` re-checks the files offline, any time later.

Download links are valid for the time shown when the manifest arrives (`Links valid until ...`). If a download outlives
them, the CLI requests the manifest again for fresh links, which is billed as a new request, up to `--max-refreshes`
times (default 1). For very large ranges, splitting them into a few runs keeps each one well inside the link lifetime.

If the api's answer to a manifest request is lost on the way (a timeout or a dropped connection), the CLI never asks
again on its own, because the request may already have been charged. It tells you so; check your usage in the
Console and rerun with `--yes` to request it again.

Exit codes: `0` every file verified; `3` every file complete, some without a published checksum (size checked);
`1` a failure (rerun to resume); `2` usage or credentials; `4` confirmation needed; `5` a manifest request got no
readable answer; `6` a slice is still being cut after `--max-wait`.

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
