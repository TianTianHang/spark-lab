# Spark PageRank Lab

这是一个基于 Apache Spark / PySpark 的 PageRank MapReduce 实验项目，用于课堂实验与答辩展示。

项目包含：

- Docker Compose 搭建的 Spark Master、两个 Worker 和 Jupyter 环境
- 基于 RDD 的 PageRank MapReduce 实现
- 固定自定义数据集计算与结果分析
- 随机有向图生成、SVG 可视化和 PageRank 计算流程
- 实验报告、notebook 和答辩提纲

## 快速开始

启动 Spark 集群：

```bash
docker compose up -d
```

运行报告使用的自定义数据集：

```bash
./work/run_pagerank.sh \
  --input file:///opt/work/custom_pagerank_data.txt \
  --output file:///opt/work/custom_pagerank_results \
  --iterations 10
```

查看结果：

```bash
cat work/custom_pagerank_results/part-*
```

## 随机图可视化演示

生成随机有向图、输出 SVG，并对同一张图计算 PageRank：

```bash
./work/run_pagerank.sh \
  --random-graph-nodes 12 \
  --random-edge-prob 0.25 \
  --random-seed 7 \
  --iterations 10
```

生成文件：

- `work/random_pagerank_data.txt`
- `work/random_graph.svg`
- `work/random_graph_ranked.svg`
- `work/random_pagerank_results/`

## 项目结构

```text
.
├── docker-compose.yml
├── README.md
└── work/
    ├── README.md
    ├── pagerank_mapreduce.py
    ├── run_pagerank.sh
    ├── custom_pagerank_data.txt
    ├── report_mapreduce.md
    ├── defense_outline.md
    └── PageRank_MapReduce.ipynb
```

## 答辩材料

- 实验报告：`work/report_mapreduce.md`
- 答辩提纲：`work/defense_outline.md`
- Notebook：`work/PageRank_MapReduce.ipynb`
- 详细运行说明：`work/README.md`

## 停止环境

```bash
docker compose down
```
