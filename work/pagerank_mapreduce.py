#!/usr/bin/env python3

import argparse
import html
import math
import os
import random
import shutil
from urllib.parse import urlparse

from pyspark import SparkContext


def parse_neighbors(line):
    """解析一行链接关系: 页面,出链1,出链2,..."""
    parts = [part.strip() for part in line.split(",") if part.strip()]
    if not parts:
        return None
    return parts[0], parts[1:]


def compute_contribs(neighbors, rank):
    """Map 阶段: 将当前页面的 PageRank 均分给所有出链邻居。"""
    if not neighbors:
        return

    contribution = rank / len(neighbors)
    for neighbor in neighbors:
        yield neighbor, contribution


def delete_local_output(path):
    """删除 file:// 输出目录，避免 Spark saveAsTextFile 因目录已存在失败。"""
    parsed = urlparse(path)
    if parsed.scheme in ("", "file"):
        local_path = parsed.path if parsed.scheme == "file" else path
        if os.path.exists(local_path):
            shutil.rmtree(local_path)


def local_file_path(path):
    """将 file:// 路径转换为本地路径。"""
    parsed = urlparse(path)
    if parsed.scheme not in ("", "file"):
        raise ValueError(f"只支持本地 file:// 路径: {path}")
    return parsed.path if parsed.scheme == "file" else path


def generate_random_graph(num_nodes, edge_probability, seed):
    """生成可复现的随机有向图，返回 (页面列表, 邻接表)。"""
    rng = random.Random(seed)
    pages = [f"Page{i}" for i in range(1, num_nodes + 1)]
    graph = {}

    for source in pages:
        neighbors = [
            target
            for target in pages
            if target != source and rng.random() < edge_probability
        ]
        graph[source] = neighbors

    if not any(graph.values()) and num_nodes > 1:
        graph[pages[0]] = [pages[1]]

    return pages, graph


def write_graph_data(graph, output_path):
    """将邻接表写成 PageRank 输入格式。"""
    local_path = local_file_path(output_path)
    parent_dir = os.path.dirname(local_path)
    if parent_dir:
        os.makedirs(parent_dir, exist_ok=True)
    with open(local_path, "w", encoding="utf-8") as output:
        for page in sorted(graph):
            row = [page] + sorted(graph[page])
            output.write(",".join(row) + "\n")


def write_graph_svg(pages, graph, output_path, ranks=None):
    """用纯 SVG 可视化随机图；如果提供 ranks，则用节点大小和颜色表达 PageRank。"""
    local_path = local_file_path(output_path)
    parent_dir = os.path.dirname(local_path)
    if parent_dir:
        os.makedirs(parent_dir, exist_ok=True)

    width = 900
    height = 700
    center_x = width / 2
    center_y = height / 2
    layout_radius = min(width, height) * 0.34
    rank_values = ranks or {}
    max_rank = max(rank_values.values()) if rank_values else 0.0
    min_rank = min(rank_values.values()) if rank_values else 0.0
    rank_range = max(max_rank - min_rank, 1e-12)

    positions = {}
    for index, page in enumerate(pages):
        angle = 2 * math.pi * index / len(pages) - math.pi / 2
        positions[page] = (
            center_x + layout_radius * math.cos(angle),
            center_y + layout_radius * math.sin(angle),
        )

    def node_radius(page):
        if not rank_values:
            return 22
        normalized = (rank_values.get(page, min_rank) - min_rank) / rank_range
        return 18 + normalized * 24

    def node_color(page):
        if not rank_values:
            return "#4f7cff"
        normalized = (rank_values.get(page, min_rank) - min_rank) / rank_range
        red = round(67 + normalized * 178)
        green = round(117 + normalized * 68)
        blue = round(204 - normalized * 132)
        return f"rgb({red},{green},{blue})"

    lines = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
        "<defs>",
        '<marker id="arrow" markerWidth="10" markerHeight="10" refX="8" refY="3" orient="auto" markerUnits="strokeWidth">',
        '<path d="M0,0 L0,6 L9,3 z" fill="#667085" />',
        "</marker>",
        "</defs>",
        '<rect width="100%" height="100%" fill="#f8fafc" />',
        f'<text x="32" y="44" font-family="Arial, sans-serif" font-size="26" font-weight="700" fill="#182230">{html.escape("随机图 PageRank 可视化" if rank_values else "随机有向图结构")}</text>',
        f'<text x="32" y="72" font-family="Arial, sans-serif" font-size="15" fill="#475467">nodes={len(pages)}, edges={sum(len(neighbors) for neighbors in graph.values())}</text>',
    ]

    if rank_values:
        lines.append('<text x="32" y="96" font-family="Arial, sans-serif" font-size="15" fill="#475467">节点越大、颜色越暖，PageRank 越高</text>')

    for source in pages:
        x1, y1 = positions[source]
        for target in graph[source]:
            x2, y2 = positions[target]
            dx = x2 - x1
            dy = y2 - y1
            distance = math.hypot(dx, dy) or 1.0
            source_radius = node_radius(source)
            target_radius = node_radius(target)
            start_x = x1 + dx / distance * (source_radius + 3)
            start_y = y1 + dy / distance * (source_radius + 3)
            end_x = x2 - dx / distance * (target_radius + 8)
            end_y = y2 - dy / distance * (target_radius + 8)
            lines.append(
                f'<line x1="{start_x:.1f}" y1="{start_y:.1f}" x2="{end_x:.1f}" y2="{end_y:.1f}" '
                'stroke="#667085" stroke-width="1.8" stroke-opacity="0.58" marker-end="url(#arrow)" />'
            )

    for page in pages:
        x, y = positions[page]
        radius = node_radius(page)
        escaped_page = html.escape(page)
        rank_text = f"{rank_values[page]:.4f}" if page in rank_values else ""
        lines.extend([
            f'<circle cx="{x:.1f}" cy="{y:.1f}" r="{radius:.1f}" fill="{node_color(page)}" stroke="#ffffff" stroke-width="3" />',
            f'<text x="{x:.1f}" y="{y + 4:.1f}" text-anchor="middle" font-family="Arial, sans-serif" font-size="13" font-weight="700" fill="#ffffff">{escaped_page}</text>',
        ])
        if rank_text:
            lines.append(
                f'<text x="{x:.1f}" y="{y + radius + 18:.1f}" text-anchor="middle" '
                f'font-family="Arial, sans-serif" font-size="12" fill="#344054">{rank_text}</text>'
            )

    lines.append("</svg>")
    with open(local_path, "w", encoding="utf-8") as output:
        output.write("\n".join(lines) + "\n")


def pagerank_mapreduce(sc, data_path, num_iterations=10):
    """
    MapReduce 实现的 PageRank 算法
    
    Args:
        sc: SparkContext
        data_path: 输入数据路径
        num_iterations: 迭代次数
    """
    
    damping_factor = 0.85

    # 加载初始数据: (url, [link1, link2, ...])
    links = sc.textFile(data_path) \
        .map(parse_neighbors) \
        .filter(lambda row: row is not None) \
        .reduceByKey(lambda left, right: list(set(left + right))) \
        .cache()

    # 所有节点包括只作为出链目标出现的页面，否则无入链节点会在 reduce 后丢失。
    source_pages = links.keys()
    destination_pages = links.flatMap(lambda page_neighbors: page_neighbors[1])
    all_pages = source_pages.union(destination_pages).distinct().cache()
    num_pages = all_pages.count()

    if num_pages == 0:
        raise ValueError("输入数据为空，无法计算 PageRank")

    base_rank = (1.0 - damping_factor) / num_pages

    # 初始化 ranks: 每个节点的初始 rank 为 1/N
    ranks = all_pages.map(lambda page: (page, 1.0 / num_pages))

    print(f"总页面数: {num_pages}")

    # 迭代计算 PageRank
    for iteration in range(num_iterations):
        print(f"迭代 {iteration + 1}/{num_iterations}")

        # MapReduce 过程:
        # Map: 将每个页面的 rank 分配给它的所有链接
        # Reduce: 汇总每个页面收到的 rank

        # Join links 和 ranks
        links_ranks = links.join(ranks)

        # Map阶段: 计算贡献度
        # 输入: (url, ([neighbors], rank))
        # 输出: (neighbor_url, contrib)
        contribs = links_ranks.flatMap(
            lambda url_urls_rank: compute_contribs(
                url_urls_rank[1][0],  # neighbors
                url_urls_rank[1][1]    # rank
            )
        )

        # 没有出链的页面不会产生 contrib，需要把它们的 rank 均匀分配给所有页面。
        dangling_mass = ranks.subtractByKey(links).values().sum()

        # Reduce阶段: 汇总贡献度并应用 PageRank 公式
        # PageRank(u) = (1-d)/N + d * (dangling_mass/N + sum(contribs))
        contrib_sums = contribs.reduceByKey(lambda a, b: a + b)
        ranks = all_pages.map(lambda page: (page, 0.0)) \
            .leftOuterJoin(contrib_sums) \
            .mapValues(
                lambda zero_and_contrib: base_rank
                + damping_factor * (
                    dangling_mass / num_pages + (zero_and_contrib[1] or 0.0)
                )
        )

        # 打印前10个结果
        top_ranks = ranks.top(10, key=lambda x: x[1])
        print(f"Top 10 页面 (迭代 {iteration + 1}):")
        for url, rank in top_ranks:
            print(f"  {url}: {rank:.4f}")
    
    return ranks


def generate_sample_data(sc, output_path):
    """生成示例数据"""
    delete_local_output(output_path)

    data = [
        "A,B,C",
        "B,C",
        "C,A,B",
        "D,B,C",
        "E,A,D",
        "F,E",
        "G,E,F",
        "H,G",
        "I,H",
        "J,H,I"
    ]
    
    rdd = sc.parallelize(data)
    rdd.saveAsTextFile(output_path)
    print(f"示例数据已生成到: {output_path}")


def main():
    parser = argparse.ArgumentParser(description="Spark MapReduce PageRank")
    parser.add_argument(
        "--input",
        help="输入数据路径，例如 file:///opt/work/custom_pagerank_data.txt。不指定时生成并使用内置样例数据。",
    )
    parser.add_argument(
        "--output",
        help="结果输出目录，默认普通模式为 file:///opt/work/pagerank_results，随机图模式为 file:///opt/work/random_pagerank_results。",
    )
    parser.add_argument(
        "--iterations",
        type=int,
        default=10,
        help="PageRank 迭代次数，默认 10。",
    )
    parser.add_argument(
        "--random-graph-nodes",
        type=int,
        help="生成随机有向图的节点数量。指定后会先生成数据和 SVG 可视化，再运行 PageRank。",
    )
    parser.add_argument(
        "--random-edge-prob",
        type=float,
        default=0.25,
        help="随机图中每条有向边出现的概率，默认 0.25。",
    )
    parser.add_argument(
        "--random-seed",
        type=int,
        default=42,
        help="随机图种子，默认 42，保证课堂演示可复现。",
    )
    parser.add_argument(
        "--random-data-output",
        default="file:///opt/work/random_pagerank_data.txt",
        help="随机图数据输出路径，默认 file:///opt/work/random_pagerank_data.txt。",
    )
    parser.add_argument(
        "--graph-svg",
        default="file:///opt/work/random_graph.svg",
        help="随机图结构 SVG 输出路径，默认 file:///opt/work/random_graph.svg。",
    )
    parser.add_argument(
        "--ranked-graph-svg",
        default="file:///opt/work/random_graph_ranked.svg",
        help="带 PageRank 结果的随机图 SVG 输出路径，默认 file:///opt/work/random_graph_ranked.svg。",
    )
    args = parser.parse_args()

    if args.random_graph_nodes is not None and args.input:
        parser.error("--random-graph-nodes 不能和 --input 同时使用")
    if args.random_graph_nodes is not None and args.random_graph_nodes < 2:
        parser.error("--random-graph-nodes 至少为 2")
    if not 0.0 <= args.random_edge_prob <= 1.0:
        parser.error("--random-edge-prob 必须在 0 到 1 之间")

    random_pages = None
    random_graph = None

    if args.random_graph_nodes is not None:
        random_pages, random_graph = generate_random_graph(
            args.random_graph_nodes,
            args.random_edge_prob,
            args.random_seed,
        )
        data_path = args.random_data_output
        write_graph_data(random_graph, data_path)
        write_graph_svg(random_pages, random_graph, args.graph_svg)
        print(f"随机图数据已生成到: {data_path}")
        print(f"随机图结构可视化已生成到: {args.graph_svg}")
    elif args.input:
        data_path = args.input
        print(f"使用自定义数据: {data_path}")
    else:
        data_path = "file:///opt/work/pagerank_data"

    sc = SparkContext(appName="PageRankMapReduce")
    sc.setLogLevel("WARN")

    if args.random_graph_nodes is None and not args.input:
        generate_sample_data(sc, data_path)

    # 运行 PageRank
    print("开始 PageRank 计算...")
    final_ranks = pagerank_mapreduce(sc, data_path, num_iterations=args.iterations)
    
    # 收集并输出最终结果
    print("\n最终 PageRank 结果:")
    results = final_ranks.collect()
    results.sort(key=lambda x: x[1], reverse=True)
    
    for url, rank in results:
        print(f"{url}: {rank:.6f}")

    if random_pages is not None and random_graph is not None:
        write_graph_svg(random_pages, random_graph, args.ranked_graph_svg, dict(results))
        print(f"\nPageRank 结果可视化已生成到: {args.ranked_graph_svg}")

    # 保存结果
    if args.output:
        results_path = args.output
    elif args.random_graph_nodes is not None:
        results_path = "file:///opt/work/random_pagerank_results"
    else:
        results_path = "file:///opt/work/pagerank_results"
    delete_local_output(results_path)
    results_rdd = sc.parallelize(results)
    results_rdd.saveAsTextFile(results_path)
    print(f"\n结果已保存到: {results_path}")

    sc.stop()


if __name__ == "__main__":
    main()
