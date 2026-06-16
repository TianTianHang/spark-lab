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

### 2. 运行 PageRank 演示

#### 基础演示（小数据集）

```bash
./work/run_pagerank.sh \
  --input file:///opt/work/custom_pagerank_data.txt \
  --output file:///opt/work/custom_pagerank_results \
  --iterations 10
```

#### 真实数据集演示（维基百科投票网络）⭐ 推荐

```bash
./work/run_pagerank.sh \
  --input file:///opt/work/wiki_vote_pagerank_data.txt \
  --output file:///opt/work/wiki_vote_results \
  --iterations 20
```

#### 随机图可视化演示

```bash
./work/run_pagerank.sh \
  --random-graph-nodes 12 \
  --random-edge-prob 0.25 \
  --random-seed 7 \
  --iterations 10
```

#### 内置样例数据

```bash
./work/run_pagerank.sh
```

### 3. 查看结果

```bash
# 查看自定义数据结果
cat work/custom_pagerank_results/part-*

# 查看维基百科投票网络结果（前20名最有影响力的用户）
cat work/wiki_vote_results/part-* | head -20

# 查看内置样例结果
cat work/pagerank_results/part-*

# 查看随机图结果
cat work/random_pagerank_results/part-*
```

### 4. 访问界面

- Spark UI: http://localhost:8080
- Jupyter: http://localhost:8888

## 数据集说明

本项目包含三个演示数据集：

### 1. custom_pagerank_data.txt
- **类型**: 手工设计的小型网站结构图
- **节点数**: 10
- **描述**: 模拟网站页面链接结构（Home, Products, Docs, Blog 等）
- **用途**: 快速理解 PageRank 基本原理

### 2. random_pagerank_data.txt
- **类型**: 随机生成的有向图
- **节点数**: 12
- **描述**: 随机生成的页面链接关系
- **用途**: 展示 PageRank 在随机图上的表现，支持可视化

### 3. wiki_vote_pagerank_data.txt ⭐ 真实数据集
- **类型**: 真实社交网络数据（来自 Stanford SNAP）
- **原始数据集**: Wikipedia Vote Network
- **节点数**: 6,110
- **边数**: 103,689
- **数据来源**: https://snap.stanford.edu/data/wiki-Vote.html
- **描述**: 维基百科管理员投票网络。有向边 A→B 表示用户 A 对用户 B 成为维基百科管理员进行了投票（数据截至 2008 年 1 月）
- **用途**: 
  - 演示 PageRank 在真实大规模社交网络上的应用
  - 识别维基百科社区中最有影响力的用户
  - 展示算法在实际数据上的收敛性和性能

### 数据集对比

| 数据集 | 节点数 | 边数 | 类型 | 适用场景 |
|--------|--------|------|------|----------|
| custom | 10 | ~30 | 手工设计 | 快速理解算法 |
| random | 12 | ~40 | 随机生成 | 展示随机图表现 |
| **wiki_vote** | **6,110** | **103,689** | **真实社交网络** | **大规模实际应用演示** |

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

脚本会在生成样例数据和保存结果前删除旧的输出目录，方便重复运行实验。

## 自定义数据

将数据文件放入 `work/` 目录，格式为:
```
页面1,链接1,链接2,链接3
页面2,链接1
...
```

运行自定义数据时，先启动集群：

```bash
docker compose up -d
```

然后执行：

```bash
./work/run_pagerank.sh \
  --input file:///opt/work/你的数据文件.txt \
  --output file:///opt/work/你的结果目录 \
  --iterations 10
```

注意：`work/` 目录在 Spark 容器中挂载为 `/opt/work`，所以输入路径需要写成 `file:///opt/work/文件名`。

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

生成后可直接打开 SVG 可视化：

```bash
xdg-open work/random_graph.svg
xdg-open work/random_graph_ranked.svg
```

## 演示场景建议

### 1. 课堂快速演示（5分钟）
使用小数据集展示基本原理：
```bash
./work/run_pagerank.sh \
  --input file:///opt/work/custom_pagerank_data.txt \
  --output file:///opt/work/custom_pagerank_results \
  --iterations 10
```

### 2. 真实应用演示（10分钟）⭐
使用维基百科数据展示实际应用价值：
```bash
./work/run_pagerank.sh \
  --input file:///opt/work/wiki_vote_pagerank_data.txt \
  --output file:///opt/work/wiki_vote_results \
  --iterations 20
```
可以展示：
- 识别维基百科社区中最有影响力的用户
- 算法在大规模网络（6000+节点）上的性能
- PageRank 在社交网络分析中的应用

### 3. 可视化演示（15分钟）
生成随机图并可视化 PageRank 结果：
```bash
./work/run_pagerank.sh \
  --random-graph-nodes 12 \
  --random-edge-prob 0.25 \
  --random-seed 7 \
  --iterations 10
```
打开 `work/random_graph_ranked.svg` 查看节点大小和颜色反映的 PageRank 值。

## 停止集群

```bash
docker compose down
```

## 算法复杂度

- 时间: O(k * n * d)，其中 k=迭代次数, n=页面数, d=平均链接数
- 空间: O(n * d)

## 参考文献

**Wiki-Vote 数据集引用**:
- J. Leskovec, D. Huttenlocher, J. Kleinberg. "Signed Networks in Social Media." CHI (2010).
- J. Leskovec, D. Huttenlocher, J. Kleinberg. "Predicting Positive and Negative Links in Online Social Networks." WWW (2010).
