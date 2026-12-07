#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export JAVA_HOME=/usr/lib/jvm/jdk8u504-b01
export HADOOP_HOME=/opt/module/hadoop-3.3.6
export HBASE_HOME=/opt/module/hbase-2.5.15
export SPARK_HOME=/opt/module/spark-3.4.4-bin-without-hadoop
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$HBASE_HOME/bin:$SPARK_HOME/bin:$PATH"

echo "=== wait for HDFS ==="
hdfs dfsadmin -safemode wait
hdfs dfsadmin -safemode get

echo "=== start HBase ==="
if ! pgrep -f 'org.apache.hadoop.hbase.master.HMaster' >/dev/null; then
  setsid "$HBASE_HOME/bin/start-hbase.sh" </dev/null >"$ROOT/rt/hbase-start.log" 2>&1
  sleep 8
fi
pgrep -af 'HMaster|HRegionServer|HQuorumPeer' || true

echo "=== start realtime pipeline ==="
bash "$ROOT/scripts/run_realtime.sh"

echo "=== start Flask ==="
bash "$ROOT/scripts/start_flask.sh"
