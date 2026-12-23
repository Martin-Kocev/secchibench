#!/usr/bin/env sh
set -eu

format="${SECCHIBENCH_FORMAT:-}"
previous=""

for argument in "$@"; do
  if [ "${previous}" = "--format" ] || [ "${previous}" = "--table-format" ]; then
    format="${argument}"
    break
  fi
  previous="${argument}"
done

case "${format:-parquet}" in
  parquet|delta|iceberg|hudi)
    properties_file="/opt/spark/conf/formats/${format:-parquet}.conf"
    ;;
  *)
    printf 'ERROR: unsupported SECCHIBENCH_FORMAT/table format: %s\n' "${format}" >&2
    exit 2
    ;;
esac

submit_arguments=""
while IFS= read -r line || [ -n "${line}" ]; do
  case "${line}" in
    ''|\#*)
      continue
      ;;
  esac
  key="$(printf '%s\n' "${line}" | awk '{print $1}')"
  value="$(printf '%s\n' "${line}" | sed 's/^[^[:space:]]*[[:space:]]*//')"
  if [ -z "${key}" ] || [ -z "${value}" ]; then
    printf 'ERROR: invalid Spark property in %s: %s\n' "${properties_file}" "${line}" >&2
    exit 2
  fi
  submit_arguments="${submit_arguments} --conf ${key}=${value}"
done < "${properties_file}"

submit_arguments="${submit_arguments} --conf spark.driver.memory=${SPARK_DRIVER_MEMORY:-1g}"
submit_arguments="${submit_arguments} --conf spark.executor.memory=${SPARK_EXECUTOR_MEMORY:-1g}"
submit_arguments="${submit_arguments} --conf spark.executor.cores=${SPARK_EXECUTOR_CORES:-1}"
submit_arguments="${submit_arguments} --conf spark.sql.shuffle.partitions=${SPARK_SHUFFLE_PARTITIONS:-8}"
export PYSPARK_SUBMIT_ARGS="${submit_arguments# } pyspark-shell"
exec "$@"
