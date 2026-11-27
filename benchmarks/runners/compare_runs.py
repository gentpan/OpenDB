#!/usr/bin/env python3
"""Describe two frozen experiments while retaining both original raw files."""
import argparse
import json
from pathlib import Path


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--change-note", required=True)
    args = parser.parse_args()
    before, after = (json.loads(path.read_text()) for path in (args.before, args.after))
    if not all(report.get("source_unchanged_during_measurement") for report in (before, after)):
        raise SystemExit("Both measurements must have unchanged-source checks")
    if before["configuration"] != after["configuration"]:
        raise SystemExit("Workload dimensions differ; no automatic speedup comparison")
    for name in ("native_source_sha256", "sqlite_library_sha256", "duckdb_static_sha256"):
        if before["build"][name] != after["build"][name]:
            raise SystemExit(f"Native harness or reference library differs: {name}")
    old = {(s["rows"], s["variant"]): s for s in before["summary"]}
    new = {(s["rows"], s["variant"]): s for s in after["summary"]}
    lines = ["# 同一负载修复前后复测", "", args.change_note, "",
             "两轮均为相同 C harness、SQLite/DuckDB 原生库和负载维度；各轮源摘要内部不变。"
             "原始样本分别保留，没有覆盖旧结果。联合修改不能拆成单项因果收益，"
             "跨轮仍包含 OS 调度、缓存和测量噪声。比值为旧耗时/新耗时，大于 1 表示本轮变快。", "",
             f"旧源摘要：`{before['source_before']['sha256']}`。",
             f"新源摘要：`{after['source_before']['sha256']}`。", "",
             "| 行数 | 状态 | 指标 | 旧 µs | 新 µs | 旧/新 |",
             "| ---: | --- | --- | ---: | ---: | ---: |"]
    names = {"point": "主键点查", "range": "100行主键范围", "group": "分组", "distinct": "DISTINCT", "trend": "12月趋势", "topk": "Top-10"}
    for rows in before["configuration"]["rows"]:
        for variant in ("OpenDB", "OpenDB-column"):
            a, b = old[(rows, variant)], new[(rows, variant)]
            for query, label in names.items():
                x, y = (entry["queries"][query]["median_trial_p50_seconds"] for entry in (a, b))
                lines.append(f"| {rows:,} | {variant} | {label} | {x*1e6:.3f} | {y*1e6:.3f} | {x/y:.2f} |")
    lines += ["", "写入/转换/文件与 RSS、以及 SQLite/DuckDB 本轮成绩见各轮完整报告。"
              "读数据为各轮中位数的中位数；没有冷缓存或海量数据外推。", "",
              f"原始数据：[修复前]({args.before.name})、[修复后]({args.after.name})。"]
    args.output.write_text("\n".join(lines) + "\n")


if __name__ == "__main__":
    main()
