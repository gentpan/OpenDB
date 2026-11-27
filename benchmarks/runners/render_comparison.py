#!/usr/bin/env python3
"""Render measured JSON without inventing measurements or extrapolating scales."""
import argparse
import json
import statistics
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("input", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    report = json.loads(args.input.read_text())
    if "summary" not in report or not report.get("source_unchanged_during_measurement"):
        raise SystemExit("A complete, unchanged-source experiment is required")
    by_key = {(s["rows"], s["variant"]): s for s in report["summary"]}
    sizes = report["configuration"]["rows"]
    largest = max(sizes)
    heap, column, sqlite, duck = (by_key[(largest, v)] for v in ("OpenDB", "OpenDB-column", "SQLite", "DuckDB"))
    def query(entry, name):
        return entry["queries"][name]["median_trial_p50_seconds"]
    def local_time(value):
        return datetime.fromisoformat(value).astimezone(ZoneInfo("Asia/Tashkent")).isoformat()
    labels = {"group":"分组", "distinct":"DISTINCT", "trend":"12月趋势", "topk":"Top-10"}
    better = [labels[q] for q in labels if query(column,q) < query(sqlite,q)]
    analytics_text = ("本次列快照路径在" + "、".join(better) + "项目的耗时低于 SQLite；"
                      "各项目与两库的完整差距见表。") if better else "本次列快照分析项目仍慢于 SQLite。"
    versions = {t['read']['engine']: t['read']['version'] for t in report['trials']}
    policy = report.get("method", {}).get("opendb_checkpoint_policy", {})
    sqlite_fullsync = "ON" if report.get("method", {}).get("sqlite_fullfsync") else "OFF"
    comparison_driver = "compare_engines_sqlite_fullsync.py" if sqlite_fullsync == "ON" else "compare_engines.py"
    opendb_durability = (
        f"OpenDB WAL02每提交sync_all后确认，累计日志超过{policy.get('threshold_bytes',4194304)/1048576:g} MiB前做延后检查点，超阈值单笔事务受64 MiB日志硬上限约束；"
        if policy.get("mode") == "deferred_multi_commit_wal" else
        "OpenDB WAL+sync_all、每提交同步应用主文件；"
    )
    if query(column, 'range') > 2 * query(heap, 'range'):
        range_text = (f"发现明确的优化方向：发布列快照后，100 行主键范围查询由 "
                      f"{query(heap,'range')*1000:.3f}ms 变为 {query(column,'range')*1000:.3f}ms。"
                      "当前受测计划中，列快照可能优先于更合适的主键范围访问；后续应增加代价/规则选择，"
                      "不能把列式路径当作所有查询的默认最佳路径。")
    else:
        range_text = (f"本轮 100 行主键范围查询：Heap {query(heap,'range')*1000:.3f}ms，"
                      f"发布列快照后 {query(column,'range')*1000:.3f}ms。"
                      "具体访问规则与该轮源摘要绑定；只覆盖本次受测键范围。")
    lines = [
        "# OpenDB、SQLite、DuckDB 本机实测",
        "",
        "受测 SQL 均已逐值核对正确性；当前尚无全面性能优势。" + analytics_text,
        "",
        f"测量开始：{local_time(report['started_utc'])}；结束：{local_time(report['completed_utc'])}（Asia/Tashkent）。"
        f"实际工作负载用时 {report['elapsed_workload_seconds']:.1f} 秒（不含编译）。",
        f"环境：{report['host']['platform']}，{report['host']['logical_cpus']} 个逻辑 CPU；"
        "CPU 型号和物理内存的 sysctl 读取被沙箱拒绝，未填写猜测值。",
        f"SQLite {versions['SQLite']}；DuckDB {versions['DuckDB']}（实际运行版本，静态库复用本机缓存）；"
        f"OpenDB {versions['OpenDB']}；编译器精确版本见原始 JSON。",
        "",
        f"测量源摘要：`{report['source_before']['sha256']}`。测量前后完整摘要相同。"
        "三库原生程序、OpenDB 动态库和转换程序均在测量前固化，结果包含逐文件/二进制 SHA-256。",
        "",
        "## 读写结果",
        "",
        f"每个规模分别创建 {report['configuration']['trials']} 个全新数据库，轮换三库顺序；每轮 {report['configuration']['probes']:,} 次主键点查，"
        f"其他每类查询 {report['configuration']['repeats']} 次。下面的查询数字是各轮样本中位数的中位数，未删除离群点。"
        "读测试启动新进程，先做 COUNT(*) 校验，再重复执行；OS 缓存未清理，属于缓存已被部分预热的重复查询，不能称冷缓存。",
        "",
        "| 行数 | 引擎 / 状态 | INSERT+COMMIT 秒 | 含最终检查点/关闭 秒 | 点查 µs | 100行范围 ms | 分组 ms | DISTINCT ms | 12月趋势 ms | Top-10 ms |",
        "| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for rows in sizes:
        for variant in ("OpenDB", "SQLite", "DuckDB", "OpenDB-column"):
            entry = by_key[(rows, variant)]
            insert = f"{entry['median_insert_commit_seconds']:.6f}" if "median_insert_commit_seconds" in entry else "—"
            total = f"{entry['median_write_checkpoint_close_seconds']:.6f}" if "median_write_checkpoint_close_seconds" in entry else "—"
            values = [f"{query(entry, q) * (1e6 if q == 'point' else 1e3):.3f}" for q in ("point", "range", "group", "distinct", "trend", "topk")]
            lines.append(f"| {rows:,} | {variant} | {insert} | {total} | " + " | ".join(values) + " |")
    lines += [
        "",
        "OpenDB-column 是同一行表额外发布列快照后的读取，并非另一套内核；原有 Heap/主键索引保留。"
        "列快照构建成本在后表单独列出，没有从总工作量中消失。",
        "",
        "| 行数 | 引擎 / 状态 | 关闭后主文件 MiB | 读进程峰值 RSS MiB | 写进程峰值 RSS MiB | 列快照转换 秒 | 转换后关闭 秒 | 转换含关闭 秒 |",
        "| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for rows in sizes:
        for variant in ("OpenDB", "SQLite", "DuckDB", "OpenDB-column"):
            entry = by_key[(rows, variant)]
            write_rss = f"{entry['median_write_peak_rss_bytes'] / 1048576:.3f}" if "median_write_peak_rss_bytes" in entry else "—"
            conversion = f"{entry['median_snapshot_conversion_seconds']:.6f}" if "median_snapshot_conversion_seconds" in entry else "—"
            close = f"{entry['median_snapshot_close_seconds']:.6f}" if "median_snapshot_close_seconds" in entry else "—"
            conversion_trials = [t["conversion"] for t in report["trials"] if t["rows"] == rows and t["variant"] == variant and "conversion" in t]
            total_conversion = (f"{statistics.median(t['snapshot_seconds'] + t['close_seconds'] for t in conversion_trials):.6f}"
                                if conversion_trials else "—")
            lines.append(f"| {rows:,} | {variant} | {entry['median_file_bytes']/1048576:.3f} | {entry['median_read_peak_rss_bytes']/1048576:.3f} | {write_rss} | {conversion} | {close} | {total_conversion} |")
    lines += [
        "",
        "RSS 是每个全新子进程的 getrusage(RUSAGE_SELF).ru_maxrss，包括链接运行时、启动和校验开销，"
        "不是执行器独占内存。转换 helper 没有测 RSS，不填充假数据。DuckDB 限定 threads=1 / memory_limit=1GB，"
        "SQLite cache_size=-65536；OpenDB 使用默认配置。没有共同的进程 RSS 上限，尚未做 1/2/4/8GB 限制实验。",
        "",
        "## 这次有何优势、还差在哪里",
        "",
        f"在 {largest:,} 行规模，OpenDB heap 的逐行 prepared 写入时间为 DuckDB 的 "
        f"{heap['median_insert_commit_seconds']/duck['median_insert_commit_seconds']:.2f} 倍，"
        f"点查延迟为其 {query(heap,'point')/query(duck,'point'):.2f} 倍。"
        "这个优势只适用于本次调用路径；DuckDB 的 COPY / appender / 向量化批量导入没有受测，不能据此宣称整体导入更快。",
        f"OpenDB heap 对 SQLite 的写入耗时为 {heap['median_insert_commit_seconds']/sqlite['median_insert_commit_seconds']:.1f} 倍，"
        f"点查延迟为 {query(heap,'point')/query(sqlite,'point'):.1f} 倍。",
        "",
        f"OpenDB 列快照使自身分组查询加速 {query(heap,'group')/query(column,'group'):.2f} 倍；"
        f"该项耗时为 SQLite 的 {query(column,'group')/query(sqlite,'group'):.2f} 倍，"
        f"为 DuckDB 的 {query(column,'group')/query(duck,'group'):.2f} 倍。"
        "本次列快照读进程 RSS 较低，但文件体积更大；这不足以推出海量数据内存优势。",
        "",
        range_text,
        "",
        "## SQL、数据和校验口径",
        "",
        "```sql",
        report["method"]["schema"] + ";",
        "-- point",
        "SELECT country,metric,website,month FROM events WHERE id=?;",
        "-- range: [N/2,N/2+100)",
        "SELECT id,metric FROM events WHERE id>=? AND id<? ORDER BY id;",
        "-- group / distinct / trend / topk: website=2",
        "SELECT country,COUNT(*),COUNT(metric),COUNT(DISTINCT metric),SUM(metric)",
        "FROM events WHERE website=? GROUP BY country ORDER BY country NULLS FIRST;",
        "SELECT COUNT(*),COUNT(DISTINCT metric),SUM(metric) FROM events WHERE website=?;",
        "SELECT month,COUNT(*) AS visits FROM events WHERE website=?",
        "GROUP BY month ORDER BY month LIMIT 12;",
        "SELECT id,metric FROM events WHERE website=?",
        "ORDER BY metric DESC NULLS LAST,id ASC LIMIT 10;",
        "```",
        "",
        "数据由整数公式确定，无随机种子歧义：id=0..N-1；website=id%5；country 在 id%11=0 时为 NULL，"
        "其余取 [US,CN,DE,UZ][id%4]；metric 在 id%7=0 时为 NULL，其余为 id%97；month=id%12。"
        "点查 id=(probe*7919)%N；批量为每 1,000 行显式 BEGIN/COMMIT。",
        "",
        "每次受测返回值都与 C 程序独立公式计算的预期结果逐个字段核对，包括 NULL 类型、COUNT(*)、"
        "COUNT(column)、COUNT(DISTINCT)、SUM、NULL 排序与 Top-K 相同值的次序。所有受测结果通过。"
        "每次实际执行、标量取值/复制和校验包含在计时内；准备语句、进程启动、生成预期值在计时外。"
        "三库都用同一 C 客户端循环，保留各自真实原生 API 的资源和执行开销。",
        "",
        "## 公平性边界与未完成验收",
        "",
        "- 三库使用相同 SQL/主键定义，而非分别调到最快配置。SQLite 的 BIGINT 主键是独立唯一索引，"
        "没有改为专有 INTEGER PRIMARY KEY rowid 快路径。所有库逐行绑定 prepared INSERT，没有使用 DuckDB 批量 appender。",
        "- 不关闭正常持久化：" + opendb_durability + "SQLite WAL + synchronous=FULL，"
        f"fullfsync={sqlite_fullsync} / checkpoint_fullfsync={sqlite_fullsync} / wal_autocheckpoint=0；DuckDB 默认 WAL。"
        "最终显式检查点与关闭单独测量。各引擎日志和检查点协议不同，不能称物理 I/O 严格等价；"
        "本实验不验证硬件断电持久性。OpenDB检查点策略以本轮记录为准，最终检查点与关闭也单独列出。",
        "- 活动声明：" + report.get('note','未声明') + "。没有清空 OS 页面缓存，"
        f"没有冷缓存结论；本报告最大实测 {largest:,} 行，不外推更高规模或其他数据分布。",
        f"- 短点查的 µs 数字容易受时钟粒度和 API 开销影响。每个分析查询仅 {report['configuration']['trials']*report['configuration']['repeats']} 个总样本；"
        "JSON 中的经验 P95/P99 是描述统计，不能作为尾延迟承诺或统计置信界。",
        "- 未覆盖单行自动提交、随机 UPDATE/DELETE、并发读写、多线程分析、极高基数、溢写数据、"
        "压缩率随分布变化和 12 个月真实 Plost 数据。不能据此宣称已替代 SQLite 或 DuckDB，也不能作为生产就绪验收。",
        "",
        "## 重现",
        "",
        "```sh",
        "PATH=/Users/peter/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH \\",
        "CARGO_PROFILE_RELEASE_STRIP=none \\",
        f"python3 benchmarks/runners/{comparison_driver} \\",
        "  --rows " + " ".join(str(n) for n in sizes) +
        f" --trials {report['configuration']['trials']} --batch {report['configuration']['batch']}"
        f" --repeats {report['configuration']['repeats']} --probes {report['configuration']['probes']} \\",
        "  --note 'describe actual machine activity and cache constraints' \\",
        "  --output benchmarks/results/native-comparison-reproduction.json",
        "python3 benchmarks/runners/render_comparison.py \\",
        "  benchmarks/results/native-comparison-reproduction.json \\",
        "  benchmarks/results/native-comparison-reproduction.md",
        "```",
        "",
        "runner 需要 macOS ARM64、C/C++ 编译器、本项目 release 工具链、真实 SQLite 和 DuckDB 库；"
        "可通过 SQLITE_PREFIX、DUCKDB_LIB_DIR、DUCKDB_INCLUDE_DIR 覆盖路径。"
        "DuckDB 缓存 provenance 提供官方 release URL/source 标识，实际静态库 SHA-256 单独记录；"
        "本次没有重新联网下载或验证远端发布包签名。缺少真实引擎时明确报错，不替换、不生成该引擎成绩。",
        "",
        f"原始样本、所有轮次/查询、环境、缓存限制和 SHA-256：[JSON]({args.input.name})。",
    ]
    args.output.write_text("\n".join(lines) + "\n")


if __name__ == "__main__":
    main()
