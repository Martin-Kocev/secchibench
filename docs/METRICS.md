# Metrics and their limits

Each operation produces one JSON record in `raw/operations.jsonl`. The fields are
defined in `src/secchibench/models.py`, and `config/metrics-schema.json` gives the
core of the schema. A `null` means **not measured**, never zero.

## Fields that are never filled in

These fields exist in the schema but are `null` in every admitted published
record:

| Field | Reason or alternative |
|---|---|
| `spark_config` | Read `environment.spark_config` instead |
| `partitions_scanned` | Spark 3.5 scans do not report it here |
| `oom_events` | No reliable source in this stack |
| `thermal_throttling_observed` | No sensor was visible in the containers. The code fills it in where one exists |
| `commit_time_ms`, `logical_bytes`, `compression_ratio`, `write_amplification`, `selectivity_actual`, `format_config` | Not implemented |

## Times

| Field | Meaning |
|---|---|
| `wall_time_ms` | For queries, planning plus execution. For writes and maintenance, the operation itself. Counting source rows, preparation and checks are outside the timer |
| `planning_time_ms` | Time until Spark has produced the executed plan |
| `execution_time_ms` | Time to run the query and collect its rows in the driver |

Results are collected in the driver, so queries that return many rows, such as
the projection experiment, include the cost of transferring them.

Summaries exclude warm-ups and every record that is not a valid success. They
report the mean, median, 95th percentile, standard deviation, coefficient of
variation (CV) and a two-sided 95% Student t interval for the mean. Groups with a
CV above 0.20 are flagged. Most cells have three to five repetitions, and single
writes and maintenance operations have one, so they carry no estimate of
variation.

## Cache state

- `warm`: earlier actions in the same Spark session may have filled caches.
- `cold`: MinIO and the Spark worker were restarted, then a new driver ran one
  query. Only Q1, Q6 and Q18 are measured cold.

The operating system page cache is not cleared, so every cold record has
`cache_procedure_verified = false`. A cold query also runs in a new JVM. The
difference between cold and warm is therefore not purely a cache effect. Do not
pool the two.

## Storage

Sizes come from listing all objects of a table.

| Field | Meaning |
|---|---|
| `physical_bytes` | `data_bytes` + `metadata_bytes`, including old versions still kept |
| `metadata_bytes` | Files recognized by path, such as `_delta_log`, `.hoodie` and Iceberg `metadata` |
| `files_written` | Number of data files present, not only those just written |
| `small_file_count` | Data files below a threshold: 16 MB in `storage`, one eighth of the target file size in `load` |

## Spark metrics

Task and stage counts, CPU time, shuffle, spill and garbage collection come from
the Spark event log, limited to the timed part of the operation.

- `bytes_scanned` is **not comparable between formats**. Iceberg reports far fewer
  bytes than the others for the same scan because its reader accounts for input
  differently.
- `files_scanned` comes from the executed query plan and can be compared.

Reading the event log adds about a second after each operation, outside the
timer. Spark writes this log almost unbuffered (`spark.eventLog.buffer.kb=1`). A
small comparison with instrumentation on and off could not show or rule out an
effect on latency. Set `SECCHIBENCH_DISABLE_INSTRUMENTATION=1` to turn the
collection off.

## CPU, memory, disk and network

These need cAdvisor, which starts only with the `container-metrics` Compose
profile. The campaign runner enables it. Otherwise set
`COMPOSE_PROFILES=container-metrics` before `secchibench start`; without it the
fields are `null` and the reason is recorded.

- The values cover the **whole Docker host**, not one operation or container.
- `avg_cpu_percent` uses 100 for one full core. Prefer the average to the peak.
- Disk and network values include unrelated background activity. Use them only to
  see whether the machine was busy.

## Correctness checks

- `validate` checks schemas, row counts (for whole scale factors) and unique keys
  against TPC-H, and compares aggregate hashes between formats.
- Every query result is hashed (SHA-256 over sorted rows). The CLI then writes a
  `query-equivalence` record that compares the formats. A mismatch is `invalid`.
- Mutations check row counts and unique keys before and after.
- A format that does not support an operation is excluded from the comparison
  with its reason.

The published runs contain 987 query-equivalence checks: 981 passed, 6 were
skipped because only one format supports read-optimized reads, and none failed.

## Differences between formats

- **Target file size** is applied to Iceberg and Hudi only. The Parquet and Delta
  adapters ignore it. Compare the resulting file sizes, not the setting.
- **Merge-on-read** is available for Iceberg and Hudi.
- **Compaction** in Hudi applies to merge-on-read tables only.
- **Expiry** is implemented for Iceberg and Delta. Hudi cleans by number of
  commits, which this benchmark does not map to a retention time.
- **I/O clients differ.** Iceberg uses its own S3 client and the other formats use
  Hadoop S3A, so some differences come from the client and not the format.
- **Metadata planning** measures its file-count levels in ascending order in one
  session. The first level includes session warm-up, so be careful with trends.
