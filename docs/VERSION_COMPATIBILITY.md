# Versions and compatibility

Two sets of versions are available. Within a set, all formats share one Spark,
Scala, Java and Hadoop version.

| Component | `.env.example` | `.env.spark41.example` | Note |
|---|---|---|---|
| Apache Spark | 3.5.8 | 4.1.4 | |
| Scala / Java | 2.12 / 17 | 2.13 / 17 | |
| Delta Lake | 3.3.2 | 4.5.0 | No release supports both Spark versions |
| Apache Iceberg | 1.11.0 | 1.11.0 | REST catalog |
| Apache Hudi | 1.2.0 | 1.2.0 | |
| Hadoop AWS (S3A) | 3.3.4 | 3.4.2 | Matches Hadoop in the Spark distribution |
| AWS SDK for S3A | v1, 1.12.262 | v2, 2.29.52 | |
| AWS SDK for Iceberg | v2, 2.44.4 | v2, 2.29.52 | 4.1: shared with S3A |
| MinIO | RELEASE.2024-06-13T22-53-53Z | same | |
| TPC-H dbgen | `electrum/tpch-dbgen` at `32f1c1b` | same | |

As of December 2026, Spark 4.1 is the newest line for which all three table
formats publish builds. On 4.1, Iceberg does not use its own AWS bundle: that
bundle and S3A need different versions of the same SDK, and only one version can
be on the classpath. The 4.1 image also adds `parquet-variant` 1.16.0, which Hudi's
bundle needs for merges and Spark does not ship. Compare Delta results between the two sets as a change of
Spark and Delta together.

## Changing a version

1. Change the version in your `.env` and in the matching defaults in
   `docker-compose.yml`, `docker/spark/Dockerfile` and
   `conf/component-versions.json`.
2. For a new Spark minor version, add a case to the download step in the
   Dockerfile, and set the base image and the Scala, Hadoop, AWS SDK and `py4j`
   versions in `.env`.
3. Rebuild and run the smoke test:

   ```text
   docker compose --profile driver build
   secchibench start
   secchibench smoke --scale-factor 0.01 --queries 1 --repetitions 1 --warmups 0 --run-id version-check
   ```

4. Test the mutations, compaction and merge-on-read too. The smoke test does not
   cover them.

Do not combine results from different versions in one table.

## Design choices that affect results

- **One Spark submission per format.** Delta and Hudi replace the same Spark
  catalog, so they cannot share a session. The settings are in `conf/formats/`.
- **Iceberg uses a REST catalog and its own S3 client** (`S3FileIO`), because its
  file-system catalog depends on atomic renames that object stores do not offer.
  The other formats use Hadoop S3A.
- **Iceberg merges read their source from a query, not a view.** Spark 4.1 cannot
  plan a MERGE whose source is a temporary view of the target Iceberg table
  (SPARK-57539). Both Spark versions use the query.
- **Delta target file size is not set.** Delta 3.3.2 outside Databricks rejects
  the `delta.targetFileSize` table property.

## Security

The stack uses an older MinIO release, built from source by
`docker/minio/Dockerfile`, with a known
[authentication bypass](https://github.com/minio/minio/security/advisories/GHSA-9c4q-hq6p-c237),
and the Iceberg REST catalog is a test fixture that runs as root. Ports are bound
to `127.0.0.1` only. Use the stack on a trusted machine and do not expose it.

## Sources

- [Delta Lake compatibility](https://docs.delta.io/releases/)
- [Iceberg releases](https://iceberg.apache.org/releases/)
- [Hudi Spark support](https://hudi.apache.org/quickstart/)
- [Hadoop S3A troubleshooting](https://hadoop.apache.org/docs/current3/hadoop-aws/tools/hadoop-aws/troubleshooting_s3a.html)
