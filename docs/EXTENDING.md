# Extending the benchmark

The project directory is mounted into the driver container, so changes in `src/`,
`queries/` and `config/` take effect on the next command. Changes in `conf/`
(except `prometheus.yml`), `docker/` or `scripts/container/` need a rebuild:

```text
docker compose --profile driver build
secchibench start
```

Test with `--scale-factor 0.01` first, and run the unit tests after each change.

## Change the configuration

**One command:** use options, for example `--compression zstd` or
`--spark-shuffle-partitions 64`.

**A new profile:** copy `config/default.toml` inside the repository, edit it and
pass it before the command:

```text
secchibench --config config/my-profile.toml query --scale-factor 1 --run-id my-query
```

`profile` must be `development`, `measurement` or `server`. Set
`publication_profile = true` only with the last two; it marks the records as
intended for publication. Leave `partitioning` at `none`: the setting applies the
same column to all eight tables, and no column exists in all of them.

**Spark resources:** edit `.env`, then run `secchibench start` again.

## Run or add a sweep

A sweep changes one setting at a time. For each value it reloads the tables and
runs the queries.

```text
secchibench sweep --knob compression --values snappy,zstd --scale-factor 1 --queries 1,6,18 --run-id my-sweep
```

Without `--values`, the values come from `config/sweeps.toml`. The `formats` lists
in that file are informative; choose formats with `--format`. Pass
`--format iceberg,hudi` for `table_mode`.

To sweep an option that already exists, add a section to `config/sweeps.toml`.
`argument` must be one of `target_file_size_mb`, `compression`, `table_mode`,
`spark_shuffle_partitions`, `adaptive_query_execution`, `vectorized_reads` or
`ansi_mode`.

For a new Spark setting, follow `spark_shuffle_partitions` through the code and
add yours in the same places:

1. `src/secchibench/cli.py`: `_add_benchmark_options`, `_resolved`,
   `_driver_common`, and in `_run_sweep` both `supported_arguments` and the value
   conversion.
2. `src/secchibench/spark_jobs/driver.py`: `_add_common` and `_spark`.
3. `config/sweeps.toml`.

Sweep records are told apart by their experiment name, `sweep-<knob>-<value>`.

## Add an experiment

This applies to read experiments that run a query on `lineitem`, like
`selectivity` and `projection`.

1. Add the name to `EXPERIMENTS` in `src/secchibench/experiments.py`. The host
   command line picks it up from there.
2. In `src/secchibench/spark_jobs/driver.py`, add the name to the `--name` choices
   in `build_parser`, and to the list in `experiment_action` that leads to
   `analytical_experiment`. Without the second change it would run as an
   incremental refresh.
3. In `analytical_experiment`, add an `elif args.name == "..."` branch before the
   final `else`. Build a DataFrame and pass it to `_direct_frame_record`, which
   times it, hashes the result and stores the record. Count a failure if the
   returned status is not `success`.

   ```python
   elif args.name == "recent-orders":
       for year in (1996, 1997, 1998):
           record = _direct_frame_record(
               args, spark, store, table_format,
               lineitem.where(f"l_shipdate >= DATE '{year}-01-01'").select(
                   "l_orderkey", "l_linenumber"
               ),
               experiment=args.name,
               workload_id=f"recent-orders-{year}",
               query_id=f"from-{year}",
               repetition=repetition, warmup=warmup,
               read_mode=read_mode, cursor=cursor,
           )
           if record.status != "success":
               failures += 1
   ```

4. Give each level its own `workload_id`, so that formats are compared level by
   level, and its own `query_id`, so that the summary keeps the levels apart. A
   level can also be stored in another field listed in `GROUP_FIELDS` in
   `src/secchibench/analysis.py`.
5. Add the name to `READ_ONLY_EXPERIMENTS` in `src/secchibench/experiments.py` so
   that the order of formats changes between repetitions.
6. Add a test. `tests/test_experiments_analysis.py` shows how to test driver code
   without Spark.

Run it with:

```text
secchibench experiment --name recent-orders --scale-factor 0.01 --run-id my-experiment
```

Experiments that write should follow the `merge-size` branch in
`experiment_action`, which resets the table before each level. The `concurrency`
experiment runs reader threads and one writer thread in a single Spark driver;
see `_concurrency_level` for how a level is set up and checked. To add a query to
the normal query runs, note that query numbers are limited to 1 to 22; editing a
file in `queries/tpch/` changes that query.

## Add a table format

In the steps below the new format is called `newformat`.

1. **Adapter.** In `src/secchibench/adapters.py`, subclass `FormatAdapter`, set
   `name`, and register the class in `adapter_for`.

   | Method | Required | Purpose |
   |---|---|---|
   | `load` | yes | Write a DataFrame as a table |
   | `read` | yes | Return the table as a DataFrame, without internal columns |
   | `register_view` | yes | Make the table available under its TPC-H name |
   | `reset` | yes | Remove the table and its files |
   | `sql_target` | yes | Name of the table in SQL statements |
   | `merge`, `insert`, `update`, `delete`, `delete_by_key_view` | if the default SQL does not work | Mutations |
   | `compact`, `expire` | if supported | Maintenance |
   | `prepare_mutation`, `release_session_resources` | if needed | Untimed work around mutations |
   | `storage_path` | if files are not in `<warehouse>/<table>` | Where to measure storage |

   Set the `supports_*` attributes to match. For anything the format cannot do,
   raise `UnsupportedOperation` so that it is recorded as such instead of failing.

2. **Configuration.** In `src/secchibench/config.py`, add the name to `FORMATS`,
   `newformat_uri` to `StorageConfig`, and the same key to the list at the end of
   `load_config`. Add `newformat_uri` to `[storage]` in every file in `config/`
   that has that section, and the format to `formats` where you want it by
   default. The new key is required, so also add it to the sample configuration in
   `tests/test_config.py` and to the `StorageConfig(...)` calls in the tests.

3. **Spark session.** Create `conf/formats/newformat.conf` with the extensions and
   catalog it needs, one `key value` pair per line. Add the name to the `case` in
   `scripts/container/driver-entrypoint.sh`.

4. **Dependencies.** Add the JAR download to `docker/spark/Dockerfile`, pass the
   version through `docker-compose.yml` and `.env.example`, and record it in
   `conf/component-versions.json` and in `spark_environment` in
   `src/secchibench/spark_jobs/common.py`.

5. **Metrics.** In the same `common.py`, add the path of the format's metadata
   files to `metadata_markers` in `hadoop_file_statistics`; otherwise they count
   as data. If the format's scans use another name for the number of files read,
   add it to `_SCAN_FILE_NAMES`.

6. **Schema.** Add the name to the `format` list in `config/metrics-schema.json`.

7. **Tests and checks.** Extend `tests/test_adapters.py`, and update the list of
   formats that `tests/test_cli.py` expects from `--format all`. Then rebuild and
   run the smoke test, a `merge`, an `rf1`, an `rf2`, and compaction if the format
   has it. Generate the data with `--refresh-sets 1` for `rf1` and `rf2`.

`--format all` includes the new format from then on. That also affects the
published campaign commands, so do not mix such results with the published ones.
