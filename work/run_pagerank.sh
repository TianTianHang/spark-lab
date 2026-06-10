#!/usr/bin/env bash
set -euo pipefail

# PageRank MapReduce 运行脚本

echo "正在启动 Spark PageRank MapReduce 程序..."

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

if ! docker compose -f "${PROJECT_DIR}/docker-compose.yml" ps --status running spark-master \
  | grep -q "spark-master"; then
  echo "错误: spark-master 容器未运行。"
  echo "请先在项目根目录执行: docker compose up -d"
  exit 1
fi

# 在 Spark master 容器中运行
docker compose -f "${PROJECT_DIR}/docker-compose.yml" exec -T spark-master \
  /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --deploy-mode client \
  --executor-memory 1G \
  --total-executor-cores 2 \
  /opt/work/pagerank_mapreduce.py \
  "$@"

docker compose -f "${PROJECT_DIR}/docker-compose.yml" exec -T spark-master \
  chown -R "$(id -u):$(id -g)" /opt/work || true

echo "PageRank 计算完成!"
