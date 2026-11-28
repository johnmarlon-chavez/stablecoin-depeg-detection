#!/usr/bin/env bash
# hdfs simulado para pruebas: "hdfs dfs -mkdir -p X" y "hdfs dfs [-D k=v] -put -f LOCAL DEST" sobre $FAKE_HDFS_ROOT
set -euo pipefail
shift  # dfs
args=()
while [ $# -gt 0 ]; do
  case "$1" in -D) echo "opt $2" >> "$FAKE_HDFS_ROOT/_opts.log"; shift 2;; *) args+=("$1"); shift;; esac
done
case "${args[0]}" in
  -mkdir) mkdir -p "$FAKE_HDFS_ROOT${args[2]}";;
  -put) cp "${args[2]}" "$FAKE_HDFS_ROOT${args[3]}";;
  *) echo "no soportado: ${args[*]}" >&2; exit 1;;
esac
