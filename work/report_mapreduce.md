# PageRank MapReduce 实现报告

## 1. 项目概述

本项目基于 Apache Spark (PySpark)，使用 **MapReduce 编程模型**实现了经典的 **PageRank** 算法。集群通过 Docker Compose 搭建，包含 1 个 Spark Master 和 2 个 Spark Worker，数据为模拟的网站链接图。

**实际运行的自定义数据集**（`custom_pagerank_data.txt`）包含 10 个页面节点：

```
Home,Products,Docs,Blog
Products,Home,Docs,Checkout
Docs,Home,Blog,Support
Blog,Docs,Home
Checkout,Home,Support
Support,Docs
About,Home,Blog
Careers,About,Home
News,Blog,Home
Forum,Docs,Support,Home
```

每行表示「页面 → 出链目标列表」的链接关系，例如 `Home` 指向 `Products`、`Docs`、`Blog` 三个页面。

**最终运行结果**（10 次迭代后）：

| 页面 | PageRank |
|------|----------|
| Docs | 0.2831 |
| Home | 0.2365 |
| Blog | 0.1779 |
| Support | 0.1160 |
| Products | 0.0819 |
| Checkout | 0.0382 |
| About | 0.0214 |
| News | 0.0150 |
| Careers | 0.0150 |
| Forum | 0.0150 |

---

## 2. PageRank 算法原理

PageRank 的核心思想：**一个页面的重要性取决于指向它的页面的数量和质量**。

### 2.1 基本公式

```
PR(u) = (1-d)/N + d * ( D/N + sum( PR(v)/L(v) for v in inlinks(u) ) )
```

其中：

- **PR(u)**：页面 u 的 PageRank 值
- **d**：阻尼系数（damping factor），本项目取 **0.85**，模拟用户以 85% 的概率继续点击链接、15% 的概率随机跳转到任意页面
- **N**：页面总数（本数据集 N=10）
- **inlinks(u)**：指向 u 的所有页面集合（入链集合）
- **L(v)**：页面 v 的出链数量
- **D**：dangling mass，即所有无出链页面（dangling pages）的 PageRank 总和，均匀分配给全体页面以保证 rank 守恒

### 2.2 为什么需要处理 dangling pages

如果一个页面没有出链，它的 PageRank 就"无处可去"。标准做法是将这些页面的 rank 总和（dangling mass）均分给所有页面，保证 rank 总和始终为 1.0。本数据集中所有页面都有出链，因此 dangling mass 为 0，但算法中的通用处理不可省略。

### 2.3 迭代收敛

PageRank 是一个**不动点迭代**过程：每轮用上一轮的 rank 值计算新一轮的 rank 值，直到收敛（变化量小于阈值）或达到最大迭代次数。本项目固定迭代 **10 次**。

---

## 3. MapReduce 模式详解

MapReduce 是一种**分而治之**的分布式计算范式。核心思想是将计算拆分为两个阶段：

- **Map**：将输入数据转换为一系列 `(key, value)` 对
- **Reduce**：将相同 key 的 value 聚合

在 PageRank 场景中：

| 阶段 | 输入 | 输出 | 语义 |
|------|------|------|------|
| Map | `(page, ([neighbors], rank))` | `(neighbor, contribution)` | 将 page 的 rank 均分给出链邻居 |
| Reduce | `(page, [contrib1, contrib2, ...])` | `(page, new_rank)` | 汇总所有入链贡献，套用公式得到新 rank |

---

## 4. 代码逐阶段解析

以下按数据流转顺序，详解 `pagerank_mapreduce.py` 中每一阶段对应的 Map/Reduce 语义。

### 4.1 数据加载与解析

```python
links = sc.textFile(data_path) \
    .map(parse_neighbors) \
    .filter(lambda row: row is not None) \
    .reduceByKey(lambda left, right: list(set(left + right))) \
    .cache()
```

**过程**：

1. `textFile`：从文件加载数据，每行一个字符串
2. `map(parse_neighbors)`：解析 `A,B,C` 变成 `(A, [B, C])`
3. `filter`：过滤空行
4. `reduceByKey`：如果同一页面出现在多行，合并其出链列表（去重）
5. `cache`：links 在每次迭代都要用到，缓存到内存避免重复计算

**以自定义数据为例**，解析后得到的 `links` RDD：

```
(Home,     [Products, Docs, Blog])
(Products, [Home, Docs, Checkout])
(Docs,     [Home, Blog, Support])
(Blog,     [Docs, Home])
(Checkout, [Home, Support])
(Support,  [Docs])
(About,    [Home, Blog])
(Careers,  [About, Home])
(News,     [Blog, Home])
(Forum,    [Docs, Support, Home])
```

### 4.2 收集所有页面

```python
source_pages = links.keys()                          # 有出链的页面
destination_pages = links.flatMap(lambda x: x[1])    # 被指向的页面
all_pages = source_pages.union(destination_pages).distinct().cache()
num_pages = all_pages.count()
```

这一步确保**所有参与图的页面都被纳入排名**，即使某个页面只被别人指向而自身没有出链。在本数据集中恰好所有 10 个页面都既是 source 也是 destination，但通用算法中这个步骤不可省略。

### 4.3 初始化 rank

```python
ranks = all_pages.map(lambda page: (page, 1.0 / num_pages))
```

每个页面的初始 rank = 1/N = 1/10 = **0.1**。

### 4.4 迭代核心：MapReduce 循环

```python
for iteration in range(num_iterations):
    links_ranks = links.join(ranks)
```

**Join 的作用**：将链接关系和当前 rank 关联起来。

```
links: (Home, [Products, Docs, Blog])
ranks: (Home, 0.1)
                | join
(Home, ([Products, Docs, Blog], 0.1))
```

每个元素变成 `(page, (neighbors, rank))` 的三元组，为 Map 做好准备。

#### 4.4.1 Map 阶段

```python
def compute_contribs(neighbors, rank):
    if not neighbors:
        return
    contribution = rank / len(neighbors)
    for neighbor in neighbors:
        yield neighbor, contribution

contribs = links_ranks.flatMap(
    lambda url_urls_rank: compute_contribs(
        url_urls_rank[1][0],  # neighbors
        url_urls_rank[1][1]   # rank
    )
)
```

**Map 的核心操作**：每个页面将自己的 rank **均分**给所有出链邻居。

以 `Home`（rank=0.1，出链 3 个）为例：

```
输入: (Home, ([Products, Docs, Blog], 0.1))
    | compute_contribs
输出: (Products, 0.1/3 = 0.0333)
      (Docs,     0.1/3 = 0.0333)
      (Blog,     0.1/3 = 0.0333)
```

以 `Support`（rank=0.1，出链 1 个）为例：

```
输入: (Support, ([Docs], 0.1))
    | compute_contribs
输出: (Docs, 0.1/1 = 0.1)
```

**flatMap** 展开了所有输出，整个 `contribs` RDD 就是所有页面发出的贡献的扁平列表（第 1 次迭代）：

```
(Products, 0.0333)   <-- 来自 Home
(Docs,     0.0333)   <-- 来自 Home
(Blog,     0.0333)   <-- 来自 Home
(Home,     0.0333)   <-- 来自 Products
(Docs,     0.0333)   <-- 来自 Products
(Checkout, 0.0333)   <-- 来自 Products
(Home,     0.0333)   <-- 来自 Docs
(Blog,     0.0333)   <-- 来自 Docs
(Support,  0.0333)   <-- 来自 Docs
(Docs,     0.0333)   <-- 来自 Blog
(Home,     0.0333)   <-- 来自 Blog
(Home,     0.0333)   <-- 来自 Checkout
(Support,  0.0333)   <-- 来自 Checkout
(Docs,     0.1)      <-- 来自 Support（只出链一个，全部给 Docs）
(Home,     0.05)     <-- 来自 About
(Blog,     0.05)     <-- 来自 About
(About,    0.05)     <-- 来自 Careers
(Home,     0.05)     <-- 来自 Careers
(Blog,     0.05)     <-- 来自 News
(Home,     0.05)     <-- 来自 News
(Docs,     0.0333)   <-- 来自 Forum
(Support,  0.0333)   <-- 来自 Forum
(Home,     0.0333)   <-- 来自 Forum
```

> 这就是 **Map** 的语义：**「你有多少 rank，就平均分给谁」**。

#### 4.4.2 Dangling Mass 处理

```python
dangling_mass = ranks.subtractByKey(links).values().sum()
```

`subtractByKey(links)` 找出在 `ranks` 中但不在 `links` 中的页面——即没有出链的页面（dangling nodes）。本数据集中所有页面都有出链，所以 `dangling_mass = 0`。但算法通用处理中这一步不可或缺。

#### 4.4.3 Reduce 阶段

```python
contrib_sums = contribs.reduceByKey(lambda a, b: a + b)
```

**Reduce 的核心操作**：将同一个 key（页面）收到的所有贡献**求和**。

以 `Home` 为例：

```
(Home,     0.0333)   <-- 来自 Products
(Home,     0.0333)   <-- 来自 Docs
(Home,     0.0333)   <-- 来自 Blog
(Home,     0.0333)   <-- 来自 Checkout
(Home,     0.05)     <-- 来自 About
(Home,     0.05)     <-- 来自 Careers
(Home,     0.05)     <-- 来自 News
(Home,     0.0333)   <-- 来自 Forum
            | reduceByKey (求和)
(Home,     0.3)      <-- Home 收到的总贡献
```

同理 `Docs` 收到来自 Home、Products、Blog、Support、Forum 的贡献，合计最高。

> 这就是 **Reduce** 的语义：**「把别人给你的 rank 全部加起来」**。

#### 4.4.4 应用 PageRank 公式

```python
ranks = all_pages.map(lambda page: (page, 0.0)) \
    .leftOuterJoin(contrib_sums) \
    .mapValues(
        lambda zero_and_contrib: base_rank
        + damping_factor * (
            dangling_mass / num_pages + (zero_and_contrib[1] or 0.0)
        )
    )
```

**展开公式**：

```
PR(u) = (1-0.85)/10 + 0.85 * (0/10 + contrib_sum)
      = 0.015 + 0.85 * contrib_sum
```

以 Home 为例（第 1 次迭代，contrib_sum = 0.3）：

```
PR(Home) = 0.015 + 0.85 * 0.3 = 0.015 + 0.255 = 0.27
```

**注意几个工程细节**：

- `all_pages.map(lambda page: (page, 0.0))` 确保所有页面都出现在结果中，即使没有收到任何贡献
- `leftOuterJoin` 允许某些页面在 `contrib_sums` 中不存在（没有任何入链贡献），此时值为 `None`，用 `or 0.0` 兜底
- `base_rank` = (1-0.85)/N = 0.015 是随机跳转的份额

---

## 5. 完整数据流图

```
                    +------------------------------------------+
                    |         输入文件 (每行一个链接关系)          |
                    |   Home,Products,Docs,Blog                 |
                    |   Products,Home,Docs,Checkout             |
                    |   ...                                     |
                    +------------------+-----------------------+
                                       | textFile + map + filter
                                       v
                    +------------------------------------------+
                    |   links RDD: (page, [neighbors])         |
                    |   (Home, [Products, Docs, Blog])          |
                    |   (Support, [Docs])                       |
                    |   ...                                     |
                    +------------------+-----------------------+
                                       | 初始化 ranks = 1/N
                                       v
              +------------------------+------------------------+
              |            迭代循环 (10 次)                      |
              |                                              |
              |   +-----------------------------------+      |
              |   | JOIN links x ranks                  |      |
              |   | (Home, ([P,D,B], 0.1))              |      |
              |   +----------------+------------------+      |
              |                    |                          |
              |       +------------+-----------+              |
              |       |    MAP: compute_contribs |              |
              |       |  均分 rank 给每个出链邻居   |              |
              |       +------------+-----------+              |
              |                    | flatMap                  |
              |                    v                          |
              |   +-----------------------------------+      |
              |   |  contribs: (neighbor, contribution)|      |
              |   |  (Docs, 0.0333)                     |      |
              |   |  (Docs, 0.1)                        |      |
              |   |  ...                                |      |
              |   +----------------+------------------+      |
              |                    |                          |
              |       +------------+-----------+              |
              |       |  REDUCE: reduceByKey     |              |
              |       |  同一页面的贡献求和         |              |
              |       +------------+-----------+              |
              |                    |                          |
              |                    v                          |
              |   +-----------------------------------+      |
              |   |  contrib_sums: (page, total)        |      |
              |   |  (Docs, 0.2667)                     |      |
              |   |  (Home, 0.3)                        |      |
              |   |  ...                                |      |
              |   +----------------+------------------+      |
              |                    |                          |
              |       +------------+-----------+              |
              |       |  应用公式: PR = 0.015 +   |              |
              |       |  0.85 * (dangling/N +    |              |
              |       |  contrib_sum)             |              |
              |       +------------+-----------+              |
              |                    |                          |
              |                    v 新 ranks                  |
              +-----------------------------------------------+
                                       |
                                       v collect + saveAsTextFile
                    +------------------------------------------+
                    |   最终结果                                 |
                    |   Docs: 0.2831 (最高，因为被最多页面指向)   |
                    |   Home: 0.2365                             |
                    |   Blog: 0.1779                             |
                    |   ...                                     |
                    +------------------------------------------+
```

---

## 6. Spark 分布式执行视角

在 Docker 集群中，上述 MapReduce 操作的分布式执行方式如下：

### 6.1 数据分片（Partition）

`textFile` 读取输入文件时，Spark 会将文件按 block（默认 128MB）切分成多个 partition，每个 partition 分配给一个 Executor（Worker）处理。本项目的数据量很小，可能只有一个 partition，但算法本身支持任意规模。

### 6.2 Map 阶段的分布式执行

`flatMap(compute_contribs)` 是一个 **narrow dependency**（窄依赖）操作：

- 每个 partition 独立执行，不需要跨节点通信
- 每个 Executor 只处理自己 partition 内的 `(page, (neighbors, rank))` 数据
- 每条记录独立产出 `(neighbor, contribution)` 对

### 6.3 Reduce 阶段的 Shuffle

`reduceByKey(lambda a, b: a + b)` 触发一个 **shuffle**（宽依赖）：

1. **Map 端**：各 Executor 先在本地做一次 **combiner**（局部聚合），减少需要传输的数据量。例如 Executor 1 上有两条 `(Docs, 0.0333)` 和 `(Docs, 0.1)`，先在本地合并为 `(Docs, 0.1333)`
2. **Shuffle Write**：合并后的数据按 key 的 hash 值写入本地磁盘，分到不同的 reducer bucket
3. **Shuffle Read**：目标 Executor 拉取属于自己的 bucket 数据
4. **Reduce 端**：对拉取到的所有 `(page, partial_sum)` 做最终求和

### 6.4 join 的分布式执行

`links.join(ranks)` 同样触发 shuffle：两个 RDD 按相同的 key hash 分区，相同 key 的数据被送到同一个 Executor 进行关联。

### 6.5 整体执行流程

```
Spark Driver (spark-master)
    |
    |-- 分发任务到 Executor
    |
    +-- spark-worker-1 (Executor 1)
    |       |-- 处理 partition 1 的 map (compute_contribs)
    |       |-- 本地 combiner (局部 reduceByKey)
    |       |-- shuffle write (按 key hash 写入磁盘)
    |
    +-- spark-worker-2 (Executor 2)
            |-- 处理 partition 2 的 map (compute_contribs)
            |-- 本地 combiner (局部 reduceByKey)
            |-- shuffle write (按 key hash 写入磁盘)
            |-- shuffle read (拉取属于本节点的数据)
            |-- 最终 reduce (sum)
```

---

## 7. 迭代过程数值追踪

以第 1 次迭代为例，用实际数据走一遍完整流程：

### 初始状态（所有页面 rank = 0.1）

| 页面 | 出链 | 出链数 |
|------|------|--------|
| Home | Products, Docs, Blog | 3 |
| Products | Home, Docs, Checkout | 3 |
| Docs | Home, Blog, Support | 3 |
| Blog | Docs, Home | 2 |
| Checkout | Home, Support | 2 |
| Support | Docs | 1 |
| About | Home, Blog | 2 |
| Careers | About, Home | 2 |
| News | Blog, Home | 2 |
| Forum | Docs, Support, Home | 3 |

### Map 输出汇总

| 目标页面 | 收到的贡献来源 | 总贡献 |
|----------|---------------|--------|
| Home | Products(0.033) + Docs(0.033) + Blog(0.05) + Checkout(0.05) + About(0.05) + Careers(0.05) + News(0.05) + Forum(0.033) | **0.300** |
| Docs | Home(0.033) + Products(0.033) + Blog(0.05) + Support(0.1) + Forum(0.033) | **0.267** |
| Blog | Home(0.033) + Docs(0.033) + About(0.05) + News(0.05) | **0.167** |
| Products | Home(0.033) | **0.033** |
| Support | Docs(0.033) + Checkout(0.05) + Forum(0.033) | **0.117** |
| Checkout | Products(0.033) | **0.033** |
| About | Careers(0.05) | **0.050** |

### Reduce 后（应用公式 PR = 0.015 + 0.85 * contrib）

| 页面 | contrib_sum | 新 rank |
|------|------------|---------|
| Home | 0.300 | 0.015 + 0.85*0.300 = 0.270 |
| Docs | 0.267 | 0.015 + 0.85*0.267 = 0.242 |
| Blog | 0.167 | 0.015 + 0.85*0.167 = 0.157 |
| Support | 0.117 | 0.015 + 0.85*0.117 = 0.114 |
| Products | 0.033 | 0.015 + 0.85*0.033 = 0.043 |
| About | 0.050 | 0.015 + 0.85*0.050 = 0.058 |
| Checkout | 0.033 | 0.015 + 0.85*0.033 = 0.043 |
| Careers | 0 | 0.015 + 0 = 0.015 |
| News | 0 | 0.015 + 0 = 0.015 |
| Forum | 0 | 0.015 + 0 = 0.015 |

经过 10 轮迭代后，排名稳定为 **Docs > Home > Blog > Support > Products > Checkout > About > Careers = News = Forum**。

---

## 8. 结果分析

### 为什么 Docs 排名最高？

Docs 被 **5 个页面**指向（Home、Products、Blog、Support、Forum），且 Support 只有一个出链指向 Docs（将全部 rank 0.1 给了 Docs），权重集中度高。

### 为什么 Home 排第二？

Home 被 **8 个页面**指向（数量最多），但部分来源的 rank 较低（About、Careers、News 本身 rank 就低），贡献质量不如 Docs 收到的。

### 为什么 Careers、News、Forum 排名最低？

这三个页面**没有任何入链**——没有任何其他页面指向它们。它们的 rank 完全来自随机跳转份额 (1-d)/N = 0.015，这是 PageRank 的下限值。

---

## 9. 随机图可视化扩展

除固定的自定义数据集外，程序还支持随机生成一张有向图，并在计算 PageRank 前后输出 SVG 可视化：

```bash
./work/run_pagerank.sh \
  --random-graph-nodes 12 \
  --random-edge-prob 0.25 \
  --random-seed 7 \
  --iterations 10
```

该流程包含三步：

1. 生成随机有向图，并保存为 `random_pagerank_data.txt`
2. 输出 `random_graph.svg`，展示原始链接结构
3. 运行同一套 MapReduce PageRank 算法，并输出 `random_graph_ranked.svg`

在 `random_graph_ranked.svg` 中，节点越大、颜色越暖，表示 PageRank 越高。这个扩展可以用于课堂演示算法的通用性：只要输入满足邻接表格式，PageRank 计算不依赖固定页面名称或固定图结构。

---

## 10. 总结

本项目的 MapReduce PageRank 实现完整展示了分布式计算中 Map 和 Reduce 两个核心阶段：

1. **Map（flatMap + compute_contribs）**：将每个页面的 rank 按出链数均分，输出 `(邻居, 贡献)` 对。这是一个**一对多**的展开操作，不需要跨节点通信。

2. **Reduce（reduceByKey）**：将每个页面收到的所有贡献求和。这是一个**多对一**的聚合操作，需要通过 shuffle 将相同 key 的数据送到同一个节点。

3. **迭代循环**：每次迭代重复 Map → Reduce → 应用公式的流程，直到 rank 收敛。每次迭代都需要一次 join（shuffle）+ 一次 reduceByKey（shuffle），共 2 次 shuffle。

4. **Dangling 处理**：将无出链页面的 rank 均分给所有页面，保证总 rank 为 1.0。

这套 MapReduce 模式天然适合分布式执行，数据规模增大时只需增加 Worker 节点，算法逻辑无需修改。
