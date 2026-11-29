#!/usr/bin/env bash
set -euo pipefail

export HIVE_HOME=/opt/apache-hive-metastore-3.0.0-bin
export HADOOP_HOME=/opt/hadoop-3.2.0
export JAVA_HOME=/usr/local/openjdk-8
export HADOOP_CLASSPATH="${HADOOP_HOME}/share/hadoop/tools/lib/aws-java-sdk-bundle-1.11.375.jar:${HADOOP_HOME}/share/hadoop/tools/lib/hadoop-aws-3.2.0.jar"

mkdir -p /opt/crt/trino/state/warehouse

schema_marker=/opt/crt/trino/state/.schema-v3
if [[ ! -f "${schema_marker}" ]]; then
  # `schematool -info` 会先创建空 Derby 库，随后 initSchema 会与内置函数冲突。
  # 因此只认初始化成功后写下的 marker；首次启动前清掉可能残留的半初始化目录。
  rm -rf /opt/crt/trino/state/metastore_db
  echo "[hms] initializing Derby schema"
  "${HIVE_HOME}/bin/schematool" -initSchema -dbType derby
  touch "${schema_marker}"
else
  echo "[hms] existing Derby schema found"
fi

exec "${HIVE_HOME}/bin/start-metastore"
