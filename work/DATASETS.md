# PageRank 演示数据集

本目录包含三个用于 PageRank 算法演示的数据集：

## 1. custom_pagerank_data.txt
**类型**: 手工设计的小型网站结构图  
**节点数**: 10  
**描述**: 模拟一个简单的网站链接结构（Home, Products, Docs, Blog 等页面）  
**用途**: 适合快速演示和理解 PageRank 基本原理

## 2. random_pagerank_data.txt
**类型**: 随机生成的有向图  
**节点数**: 12  
**描述**: 随机生成的页面链接关系  
**用途**: 展示 PageRank 在随机图上的表现

## 3. wiki_vote_pagerank_data.txt ⭐ 新增
**类型**: 真实数据集（来自 Stanford SNAP）  
**原始数据集**: Wikipedia Vote Network  
**节点数**: 6,110  
**边数**: 103,689  
**数据来源**: https://snap.stanford.edu/data/wiki-Vote.html  
**描述**: 维基百科管理员投票网络。有向边 A->B 表示用户 A 对用户 B 成为维基百科管理员进行了投票（数据截至 2008 年 1 月）。  
**用途**: 
- 演示 PageRank 在真实大规模社交网络上的应用
- 识别维基百科社区中最有影响力的用户
- 展示算法在实际数据上的收敛性和性能

## 数据格式

所有数据集使用相同的邻接表格式：
```
源节点,目标节点1,目标节点2,目标节点3,...
```

每行代表一个节点及其所有出链（outgoing links）。

## 使用示例

### 在小数据集上运行（快速演示）
```bash
docker compose exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/work/pagerank_mapreduce.py \
  --input file:///opt/work/custom_pagerank_data.txt \
  --iterations 10
```

### 在真实数据集上运行（维基百科投票网络）
```bash
docker compose exec -T spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/work/pagerank_mapreduce.py \
  --input file:///opt/work/wiki_vote_pagerank_data.txt \
  --iterations 20 \
  --output file:///opt/work/wiki_vote_results
```

## 数据集统计对比

| 数据集 | 节点数 | 边数 | 类型 | 来源 |
|--------|--------|------|------|------|
| custom | 10 | ~30 | 手工设计 | 本地 |
| random | 12 | ~40 | 随机生成 | 本地 |
| wiki_vote | 6,110 | 103,689 | 真实社交网络 | Stanford SNAP |

## 参考文献

**Wiki-Vote 数据集引用**:
- J. Leskovec, D. Huttenlocher, J. Kleinberg. "Signed Networks in Social Media." CHI (2010).
- J. Leskovec, D. Huttenlocher, J. Kleinberg. "Predicting Positive and Negative Links in Online Social Networks." WWW (2010).
