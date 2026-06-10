# Spark PageRank MapReduce 实现

## 项目说明

本项目使用 Spark 的 MapReduce 模式实现 PageRank 算法，用于分布式计算网页重要性排名。

## 架构

- **Spark Master**: 主节点 (端口 8080)
- **Spark Worker**: 工作节点 (2个)
- **Jupyter Notebook**: 开发环境 (端口 8888)

## PageRank 算法原理

### MapReduce 实现

1. **Map 阶段**: 每个网页将自己的 PageRank 值均匀分配给它的所有出链邻居
2. **Reduce 阶段**: 每个网页汇总所有传入的 PageRank 值
3. **迭代公式**: PR(u) = (1-d)/N + d * (dangling/N + Σ(PR(v)/out_degree(v)))

其中 `d=0.85`，`N` 为页面总数，`dangling` 为没有出链页面在本轮产生的 PageRank 总量。

### 数据格式

```
网页A,网页B,网页C  // 网页A链接到B和C
网页B,网页C       // 网页B链接到C
```

## 使用方法

### 1. 启动集群

```bash
docker compose up -d
```

### 2. 推荐演示命令（自定义数据）

```bash
./work/run_pagerank.sh \
  --input file:///opt/work/custom_pagerank_data.txt \
  --output file:///opt/work/custom_pagerank_results \
  --iterations 10
```

课堂答辩和 `report_mapreduce.md` 使用的是 `work/custom_pagerank_data.txt`，结果写入 `work/custom_pagerank_results/`。

如需运行内置样例数据，可执行：

```bash
./work/run_pagerank.sh
```

默认命令会自动生成内置样例数据，并将结果写入 `work/pagerank_results/`。

如需演示“随机生成图 → 可视化 → PageRank 计算”的完整流程，可执行：

```bash
./work/run_pagerank.sh \
  --random-graph-nodes 12 \
  --random-edge-prob 0.25 \
  --random-seed 7 \
  --iterations 10
```

该命令会生成：

- `work/random_pagerank_data.txt`: 随机图数据
- `work/random_graph.svg`: 随机图结构可视化
- `work/random_graph_ranked.svg`: 带 PageRank 结果的可视化
- `work/random_pagerank_results/`: 随机图 PageRank 结果

### 3. 查看结果

自定义数据结果保存在 `work/custom_pagerank_results/` 目录：

```bash
cat work/custom_pagerank_results/part-*
```

内置样例结果保存在 `work/pagerank_results/` 目录。

### 4. 访问界面

- Spark UI: http://localhost:8080
- Jupyter: http://localhost:8888

## 代码说明

### 主要函数

- `parse_neighbors()`: 解析网页链接关系
- `compute_contribs()`: Map阶段，计算邻居贡献度
- `generate_random_graph()`: 生成可复现的随机有向图
- `write_graph_svg()`: 生成随机图 SVG 可视化
- `pagerank_mapreduce()`: 主算法，执行 MapReduce 迭代

### 迭代过程

1. 加载链接数据
2. 收集所有页面，包括只作为出链目标出现的页面
3. 初始化每个页面的 PageRank 值为 `1/N`
4. 重复执行 MapReduce:
   - Join 链接和 PageRank
   - Map: 分配贡献度
   - Reduce: 汇总贡献度
   - 将无出链页面的 PageRank 均匀补回所有页面
   - 应用阻尼系数计算新 PageRank
5. 输出最终结果

脚本会在生成样例数据和保存结果前删除旧的 `pagerank_data/`、`pagerank_results/` 输出目录，方便重复运行实验。

## 自定义数据

将数据文件放入 `work/` 目录，格式为:
```
页面1,链接1,链接2,链接3
页面2,链接1
...
```

项目中已经提供了一个示例文件：`work/custom_pagerank_data.txt`。

运行自定义数据时，先启动集群：

```bash
docker compose up -d
```

然后执行推荐演示命令：

```bash
./work/run_pagerank.sh \
  --input file:///opt/work/custom_pagerank_data.txt \
  --output file:///opt/work/custom_pagerank_results \
  --iterations 10
```

注意：`work/` 目录在 Spark 容器中挂载为 `/opt/work`，所以输入路径需要写成 `file:///opt/work/文件名`。

运行完成后，自定义数据的结果保存在 `work/custom_pagerank_results/`。查看结果：

```bash
cat work/custom_pagerank_results/part-*
```

## 随机图可视化实验

随机图模式用于课堂演示算法的通用性：先生成一张随机有向图，再把图保存为 PageRank 输入文件和 SVG 图片，最后对同一张图运行 PageRank。

```bash
./work/run_pagerank.sh \
  --random-graph-nodes 12 \
  --random-edge-prob 0.25 \
  --random-seed 7 \
  --iterations 10
```

参数说明：

- `--random-graph-nodes`: 随机图节点数，至少为 2
- `--random-edge-prob`: 任意一条有向边出现的概率，取值 0 到 1
- `--random-seed`: 随机种子，相同参数会生成相同图，方便复现实验

生成后可直接打开：

```bash
xdg-open work/random_graph.svg
xdg-open work/random_graph_ranked.svg
```

## 停止集群

```bash
docker compose down
```

## 算法复杂度

- 时间: O(k * n * d)，其中 k=迭代次数, n=页面数, d=平均链接数
- 空间: O(n * d)
