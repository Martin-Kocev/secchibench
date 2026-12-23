# Reproducing the results

There are two levels:

1. **Rebuild the tables** from the published raw records. This takes seconds and
   needs only Python; see the [README](../README.md#published-results).
2. **Repeat the measurements** on your own machine. This takes about a day of
   machine time and is described here.

Expect different timings. Row counts, result hashes and which operations are
unsupported should match.

## Original environment

| | |
|---|---|
| Machine | Laptop, AMD Zen 5, 16 logical cores, 32 GB memory |
| System | Windows 11, Docker Desktop with WSL2 |
| WSL2 limits | 22 GB memory, 12 processors, 8 GB swap |
| Spark | One worker: 6 cores, 14 GB executor, 4 GB driver, 96 shuffle partitions |

The two `cold-*` runs are an exception. They were recorded earlier with the
smaller Spark sizing of `.env.example` (one core and 1 GB per executor, 8 shuffle
partitions), before the WSL2 limit was raised and without cAdvisor.

## Prepare

1. Give Docker enough memory. On Windows, put this in `.wslconfig` in your user
   profile, run `wsl --shutdown` and restart Docker Desktop:

   ```ini
   [wsl2]
   memory=22GB
   processors=12
   swap=8GB
   ```

2. Copy `.env.measurement.example` to `.env`. If your machine is smaller, lower
   the Spark values and report them.
3. Use mains power and a high-performance power plan, prevent sleep and automatic
   restarts, and close other programs.
4. Commit any code changes. Each run records whether the Git tree was clean, and
   the evidence builder refuses runs from a modified tree.
5. Generate the source data once:

   ```text
   secchibench start
   secchibench generate --scale-factor 1 --seed 1 --refresh-sets 1
   secchibench generate --scale-factor 10 --seed 1
   ```

## Run the campaign

Print the full list of commands first. This changes nothing:

```text
python scripts/python/run_campaign.py
```

Then run it:

```text
python scripts/python/run_campaign.py --execute --confirm "DELETE DOCKER VOLUMES"
```

**Every arm deletes the Docker volumes of this Compose project**, because each
one must start from an empty warehouse. `results/` and `data/` are kept.

| Arm | Recorded duration | Run IDs |
|---|---|---|
| `sf1-main` | 5.3 h | `sf1-load`, `sf1-query`, `sf1-mutations`, `sf1-refresh`, `sf1-merge-size`, `sf1-metadata-planning`, `sf1-reload`, `sf1-selectivity`, `sf1-projection` |
| `sf10-anchor` | 1.8 h | `sf10-load`, `sf10-anchor` |
| `sf1-selectivity` | 0.7 h | `sf1c-load`, `sf1c-selectivity` |
| `sf1-sweeps` | 7.8 h | `sf1r-load`, `sf1r-sweep-file-size`, `sf1r-sweep-shuffle`, `sf1r-sweep-aqe`, `sf1r-sweep-vectorized` |
| `mor-load` | 5 min | `sf1r-mor-load` |
| `mor-query-mode` | 9 min | `sf1q-mor-load`, `sf1q-query-mode` |
| `mor-maintenance` | 13 min | `sf1m-r3-mor-maint`, `sf1m-r2-merge-size-mor` |
| `cow-maintenance` | 22 min | `sf1m-r2-cow-maint` |
| `cold-protocol` | about 8 h | `cold-sf1-v2`, `cold-sf10-v2` |

Useful options:

- `--arm NAME` runs only that arm. Repeat it for several arms.
- `--cooldown-minutes N` sets the pause between arms (default 15).

`cold-protocol` is not run by default. To repeat it as recorded, use
`.env.example` as `.env` and pass `--arm cold-protocol`. It loads its SF=1 tables
under the extra run ID `cold-sf1-setup`, which is not part of the published set.

The runner replaces the separate scripts used for the original campaign. Its
commands were checked against those recorded in the published runs, but the
runner itself has not yet completed a full campaign. The original pauses and
order of arms were slightly different.

If an arm fails, the runner stops. Run IDs are never reused, so move the
unfinished directories out of `results/` before starting that arm again.

Before each reset, the runner copies the Spark event logs to
`results/_spark-events/`. The logs are uncompressed and took about 360 MB for the
original campaign.

When all arms, including `cold-protocol`, are finished:

```text
python scripts/python/build_paper_evidence.py
```

This writes `results/_paper/`. It needs all 26 runs and stops at the first
missing or rejected one.

## Compare Spark 3.5 and 4.1

```text
python scripts/python/run_version_campaign.py
```

This prints a newer campaign that runs every experiment on both Spark versions,
taking turns, with three repeats of the loads and writes. It uses the two
`.env.measurement*.example` files directly, so remove `.env` first. Add
`--execute --confirm "DELETE DOCKER VOLUMES"` to run it, and `--resume` to
continue after an interruption. Its results are not published yet.

## Which runs count

A run is used as evidence only if:

- it used a profile marked for publication and a clean Git tree,
- every record has the same profile as its manifest,
- no record is `failed` or `invalid`, and
- no measured repetition is missing (`secchibench analyze` reports this).

`unsupported` records are allowed: they document operations a format does not
have. Groups whose coefficient of variation exceeds 0.20 stay in the tables and
are marked in the `high_cv` column. Treat them with care; they are most common in
the selectivity and sweep runs.

The published archive also contains six runs that are **not** evidence, kept so
that the exclusions can be checked:

| Run | Reason |
|---|---|
| `cold-sf1` | Records and manifest disagree on the profile, and the Git tree was modified. Replaced by `cold-sf1-v2` |
| `sf1-query-mode`, `sf1r-query-mode` | Six invalid equivalence checks each. Replaced by `sf1q-query-mode` |
| `sf1c-sweep-file-size` | The computer restarted during the run. Replaced by `sf1r-sweep-file-size` |
| `sf1m-mor-maint` | A compaction failed. Replaced by `sf1m-r3-mor-maint` |
| `sf1m-r2-mor-maint` | The Hudi compaction call found nothing scheduled and did no work. Replaced by `sf1m-r3-mor-maint` |

Spark event logs are not included in the archive.

## Notes on interpreting the published runs

- **`load --overwrite` is not a reset.** Iceberg and Delta kept the replaced
  files, which roughly doubled their storage in `sf1-reload`. `sf1-selectivity`
  and `sf1-projection` were measured in that state. Selectivity was repeated on
  an empty warehouse, so use `sf1c-selectivity`. Projection was not repeated.
- **Maintenance shows cost, not reclaimed space.** Expiry used a 168-hour
  retention, the minimum the Delta adapter accepts, on tables that were minutes
  old. Nothing was old enough to remove, so storage grew by the size of the
  compaction output.
- **The runs span several versions of the code.** Commit hashes in the manifests
  refer to the development repository, whose history is not published here. This
  repository contains the final version. The one change to a timed operation
  corrected how Hudi compaction is called, and the merge-on-read maintenance run
  was repeated after it.
- **Laptop heat is an uncontrolled factor.** No temperature sensor was available
  inside the containers, so throttling is unknown rather than absent.
- **Warm runs were not rotated.** In the published runs, all warm repetitions of
  one format finished before the next format started; only the cold phase changed
  the order between repetitions. The current code also changes the order for warm
  queries, sweeps, `selectivity`, `projection`, and `query-mode`. It starts Spark
  once per repetition to do so, so these runs take longer than the published
  ones. Loads, writes, `metadata-planning`, and maintenance still run one format
  at a time.
- **MinIO is now built from source.** The published runs used MinIO's own
  container images, which were later withdrawn. `docker/minio/Dockerfile` builds
  the same server and client releases from their tagged source code.
