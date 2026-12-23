# Versions and compatibility

All formats share one Spark, Scala, Java and Hadoop version.

| Component | Version | Note |
|---|---|---|
| Apache Spark | 3.5.8 | Follows from Delta Lake 3.3 |
| Scala / Java | 2.12 / 17 | |
| Delta Lake | 3.3.2 | |
| Apache Iceberg | 1.11.0 | Spark 3.5 runtime, REST catalog |
| Apache Hudi | 1.2.0 | Spark 3.5 bundle |
| Hadoop AWS (S3A) | 3.3.4 | Matches Hadoop in the Spark distribution |
| AWS SDK v1 bundle | 1.12.262 | Required by Hadoop AWS 3.3.4 |
| MinIO | RELEASE.2024-06-13T22-53-53Z | |
| TPC-H dbgen | `electrum/tpch-dbgen` at `32f1c1b` | |

Spark 3.5 is not the newest option. It follows from choosing Delta Lake 3.3,
which is built for Spark 3.5. As of December 2026, Spark 4.1 is the newest line
for which all three table formats publish builds. SecchiBench has not been tested
with it.

## Changing a version

1. Change the version in your `.env` and in the matching defaults in
   `docker-compose.yml`, `docker/spark/Dockerfile` and
   `conf/component-versions.json`.
2. For a new Spark minor version, also change the names in the Dockerfile that
   contain `3.5` (Iceberg and Hudi), the base image, the Scala and Hadoop
   versions, and the `py4j` file name in `docker-compose.yml`.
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
