# PageRank MapReduce 答辩提纲

## 1. 开场：实验目标（约 30 秒）

本实验使用 Apache Spark 的 RDD API 实现 PageRank 算法，重点展示如何把迭代式图计算拆成 MapReduce 风格的数据流，并在 Docker Compose 搭建的 Spark 集群中运行。

需要强调三点：

- 算法对象：网站链接图上的 PageRank 排名。
- 分布式模型：Spark Master + 2 个 Worker。
- 核心方法：每轮迭代执行 join、flatMap、reduceByKey 和 PageRank 公式更新。

## 2. 系统架构（约 1 分钟）

项目由四部分组成：

- `docker-compose.yml`：启动 Spark Master、两个 Worker 和 Jupyter。
- `pagerank_mapreduce.py`：PageRank 主程序。
- `custom_pagerank_data.txt`：答辩使用的 10 个页面链接图。
- `report_mapreduce.md`：实验报告和结果分析。

演示命令：

```bash
docker compose up -d
./work/run_pagerank.sh \
  --input file:///opt/work/custom_pagerank_data.txt \
  --output file:///opt/work/custom_pagerank_results \
  --iterations 10
cat work/custom_pagerank_results/part-*
```

扩展演示可以使用随机图：

```bash
./work/run_pagerank.sh \
  --random-graph-nodes 12 \
  --random-edge-prob 0.25 \
  --random-seed 7 \
  --iterations 10
```

该流程会先生成随机图数据和 SVG 图，再对同一张图计算 PageRank。`random_graph.svg` 展示原始链接结构，`random_graph_ranked.svg` 用节点大小和颜色展示 PageRank 高低。

## 3. PageRank 公式（约 1 分钟）

本实验使用公式：

```text
PR(u) = (1-d)/N + d * (dangling_mass/N + sum(PR(v)/out_degree(v)))
```

其中：

- `d = 0.85`：阻尼系数。
- `N = 10`：页面总数。
- `sum(PR(v)/out_degree(v))`：所有入链页面贡献之和。
- `dangling_mass`：无出链页面的 rank 总量，均分给全部页面。

答辩重点：虽然当前数据集中没有 dangling page，但代码仍实现了通用处理，保证 rank 总和保持为 1。

## 4. MapReduce 数据流（约 2 分钟）

每轮迭代包含四步：

1. `links.join(ranks)`：把页面出链表和当前 rank 关联起来。
2. `flatMap(compute_contribs)`：Map 阶段，将页面 rank 均分给所有出链邻居。
3. `reduceByKey(lambda a, b: a + b)`：Reduce 阶段，汇总每个页面收到的贡献。
4. `mapValues(...)`：套用 PageRank 公式，得到新一轮 rank。

可以用 `Home` 举例：

- `Home` 指向 `Products`、`Docs`、`Blog`。
- 如果 `Home` 当前 rank 为 0.1，则每个出链目标收到 `0.1 / 3`。
- 其他页面也做同样贡献分发，最后按目标页面聚合。

## 5. 结果解释（约 1 分钟）

10 次迭代后，排名最高的是：

1. `Docs`
2. `Home`
3. `Blog`
4. `Support`

解释：

- `Docs` 被多个页面指向，并且 `Support` 只有一个出链指向 `Docs`，贡献集中。
- `Home` 入链数量最多，但部分来源页面自身 rank 较低，因此排第二。
- `News`、`Careers`、`Forum` 没有入链，只保留随机跳转带来的基础 rank。

## 6. 常见问题准备

**问：为什么说这是 MapReduce？**

答：`flatMap(compute_contribs)` 负责把每个页面映射成多个 `(neighbor, contribution)`，`reduceByKey` 负责按页面聚合贡献，这是典型的 Map 和 Reduce 两阶段。

**问：为什么需要多次迭代？**

答：PageRank 是不动点迭代，当前轮 rank 依赖上一轮 rank，需要反复传播直到排名趋于稳定。本实验固定迭代 10 次。

**问：为什么要处理 dangling page？**

答：无出链页面不会产生贡献，如果不处理会导致总 rank 流失。将 dangling mass 均分给所有页面可以保持 rank 总和为 1。

**问：Spark 中哪些操作会触发 shuffle？**

答：`join` 和 `reduceByKey` 会触发 shuffle，因为它们需要按 key 把分布在不同 partition 的数据重新组织到一起。

**问：为什么 Docs 比 Home 更高？**

答：Home 入链更多，但 Docs 收到的贡献质量更高，尤其 Support 把全部 rank 给 Docs，所以 Docs 最终排名最高。

**问：随机图演示有什么意义？**

答：固定数据集便于解释结果，随机图则说明算法不依赖特定页面名称或固定结构。只要输入仍是“页面,出链1,出链2”的邻接表格式，同一套 MapReduce 流程就能计算 PageRank。

## 7. 收尾总结（约 30 秒）

本实验完成了从链接图输入、MapReduce 迭代计算、dangling page 处理到结果分析的完整链路。它展示了 Spark RDD 如何表达分布式图算法，也说明了 PageRank 不只看入链数量，还看入链页面本身的重要性和出链分散程度。
