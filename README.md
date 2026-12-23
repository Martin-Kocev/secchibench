# SecchiBench

SecchiBench compares four ways of storing the same tables in a self-hosted
lakehouse: Apache Iceberg, Delta Lake, Apache Hudi and plain Parquet. It runs
them on one engine (Apache Spark, 3.5 or 4.1) and one object store (MinIO), with
TPC-H data, through Docker Compose.

It is named after the Secchi disk, a disk lowered into a lake to measure how
clear the water is.

It measures bulk loads, the 22 TPC-H queries, `MERGE` and the TPC-H refresh
functions, repeated refreshes, planning time against file count, selectivity,
projection, merge-on-read reads, compaction and expiry, storage size, parallel
readers with and without a writer, and the effect of single configuration
settings. Every query result is hashed and
compared across formats, and a measurement whose results disagree is marked
invalid.

This is an academic project. A paper about it is in preparation.

## Read this before using the numbers

- The published results come from **one laptop with one engine**. Your timings
  will differ, and the ranking of formats may differ too.
- Parquet has no native transactions. Its mutation and maintenance operations
  are recorded as `unsupported`, not emulated.
- "Cold" means that MinIO and the Spark worker were restarted. The operating
  system page cache was not cleared.
- Some fields in the record schema are never filled in. See
  [docs/METRICS.md](docs/METRICS.md) before citing any metric.
- MinIO and the Iceberg REST catalog are pinned test services with a public
  default password. Do not expose them to a network.

## Requirements

- Docker with Compose v2
- Python 3.10 or newer, and Git
- For a smoke test: about 8 GB of memory available to Docker
- For the full campaign: about 22 GB of memory for Docker, 6 or more CPU cores
  for Spark, and about 40 GB of free disk space

The stack has only been run on Windows 11 with Docker Desktop (WSL2). The CLI is
plain Python and should work elsewhere, but native Linux is untested. The driver
container runs as root there, so files it creates in `results/` may belong to
root and block later writes by the CLI.

The first start builds the Spark image and downloads its dependencies. After
that, benchmark runs need no internet access.

## Quick start

Run all commands from the repository root.

Windows PowerShell:

```powershell
Copy-Item .env.example .env
py -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[analysis]"
```

If PowerShell blocks the activation script, skip it and call
`.\.venv\Scripts\pip` and `.\.venv\Scripts\secchibench` directly.

Linux or macOS:

```bash
cp .env.example .env
python3 -m venv .venv
. .venv/bin/activate
pip install -e ".[analysis]"
```

Then:

```text
secchibench start
secchibench smoke --scale-factor 0.01 --queries 1 --repetitions 1 --warmups 0 --run-id my-smoke
secchibench stop
```

`smoke` generates a small dataset, loads all four formats, checks that they hold
the same data, runs one query on each and writes a summary to
`results/my-smoke/derived/`.

`secchibench stop` keeps the loaded tables. `docker compose down -v` deletes
them.

## Running your own measurements

```text
secchibench generate --scale-factor 1 --seed 1 --refresh-sets 1
secchibench load     --format all --scale-factor 1 --run-id my-load --overwrite
secchibench validate --format all --scale-factor 1 --run-id my-load
secchibench query    --format all --scale-factor 1 --queries 1,6,18 --run-id my-query
secchibench mutate   --format iceberg,delta,hudi --scale-factor 1 --operation merge --fraction 0.01 --run-id my-merge
secchibench storage  --format all --scale-factor 1 --phase after-merge --run-id my-merge
secchibench analyze  --run-id my-query
```

`--refresh-sets 1` creates the files that the `rf1` and `rf2` mutations need.
`secchibench <command> --help` lists all options.

Use a new `--run-id` for each measurement. Each run is stored in
`results/<run-id>/`:

| Path | Content |
|---|---|
| `manifest.json` | Configuration, host and Git state of the first command |
| `invocations.jsonl` | Every command that wrote to this run |
| `raw/operations.jsonl` | One record per operation, append-only |
| `derived/` | Summaries, rebuilt by `secchibench analyze` |

Measure parallel readers, alone and next to a writer that keeps merging rows into
the same table:

```text
secchibench experiment --name concurrency --scale-factor 1 --queries 1,6,18 --readers 0,1,2,4 --fractions 0.001 --run-id my-concurrency
```

To use Spark 4.1, copy `.env.spark41.example` instead of `.env.example`. The two
versions use separate Docker volumes.

The default configuration is `config/default.toml`, for development. For numbers
you intend to report, use `--config config/measurement.toml` and follow
[docs/REPRODUCING.md](docs/REPRODUCING.md).

## Published results

**The raw records are not available yet.** They will be published as
`secchibench-results.zip`, a release asset of this repository. Unpack it in the
repository root, which creates `secchibench-results/`:

```text
python -m zipfile -e secchibench-results.zip .
```

Rebuild the paper's evidence tables from the raw records (no Docker needed):

```text
python scripts/python/build_paper_evidence.py --results-dir secchibench-results --output-dir rebuilt-evidence
```

The CSV files in `rebuilt-evidence/` should be identical to those in
`secchibench-results/_paper/`. Summarize a single run with:

```text
secchibench analyze --output-dir secchibench-results --run-id sf1-query --expected-repetitions 5
```

This rewrites that run's `derived/` directory and leaves the raw records alone.

The published runs were recorded when the project was still called `lakebench`,
so that name appears in their application names and in `evidence-index.json`.
They also used a different random seed for the run order; each record states the
seed it used.

[docs/REPRODUCING.md](docs/REPRODUCING.md) lists all runs and explains how to
repeat the campaign.

## Repository layout

| Path | Content |
|---|---|
| `src/secchibench/` | Command line, format adapters, analysis |
| `src/secchibench/spark_jobs/` | Code that runs inside the Spark driver |
| `queries/tpch/` | The 22 queries |
| `config/` | Benchmark profiles, sweep values, record schema |
| `conf/` | Spark, Hadoop and Prometheus configuration |
| `docker/`, `docker-compose.yml`, `scripts/container/` | The stack |
| `scripts/python/` | Campaign runner and evidence builder |
| `tests/` | Unit tests; no Docker needed |

Documentation:

- [Reproducing the results](docs/REPRODUCING.md)
- [Extending the benchmark](docs/EXTENDING.md)
- [Metrics and their limits](docs/METRICS.md)
- [Versions and compatibility](docs/VERSION_COMPATIBILITY.md)

## Tests

```powershell
$env:PYTHONPATH = "src"      # Linux/macOS: export PYTHONPATH=src
python -m unittest discover -s tests
```

One test is skipped by default because it runs the full Docker stack. Set
`SECCHIBENCH_RUN_INTEGRATION=1` to include it.

## Related work

The code is a new implementation, but several experiment designs follow earlier
studies: repeated refresh, merge size and file-count scaling from
[LHBench](https://github.com/lhbench/lhbench) (Jain et al., CIDR 2023), and
selectivity and projection from Zeng et al., "An Empirical Evaluation of Columnar
Storage Formats" (PVLDB 17). The workload is derived from TPC-H; these are not
audited TPC results and must not be compared with published TPC-H results.

## Authors

Martin Kocev, Dimitar Kitanovski, Roberto Corizzo and Eftim Zdravevski.

## License

[Apache License 2.0](LICENSE).
