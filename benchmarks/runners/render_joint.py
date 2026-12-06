#!/usr/bin/env python3
"""Render the fixed joint workload; preserve raw trials and per-trial gates."""
import argparse
import json
from pathlib import Path
import statistics as st
import shlex

VARIANTS = ('OpenDB', 'OpenDB-column', 'SQLite', 'DuckDB')
QUERIES = ('point', 'group', 'distinct', 'trend', 'topk')


def median(values):
    return st.median(list(values))


def quantile(values, p):
    values = sorted(values)
    index = (len(values) - 1) * p
    lo = int(index)
    hi = min(lo + 1, len(values) - 1)
    return values[lo] + (values[hi] - values[lo]) * (index - lo)


def charged_write(t):
    r = t['result']
    return (sum(r['write_seconds']) + sum(r['maintenance_seconds'])
            + t.get('initial_snapshot_seconds', 0) + r['checkpoint_seconds'] + r['close_seconds'])


def cycle(t):
    r = t['result']
    return (r['cycle_seconds_including_oracle'] - r['oracle_seconds']
            + t.get('initial_snapshot_seconds', 0) + r['checkpoint_seconds'] + r['close_seconds'])


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('inputs', nargs='+', type=Path)
    p.add_argument('--output', type=Path, required=True)
    args = p.parse_args()
    if args.output.exists():
        p.error('choose a new report path')
    lines = ['# 原生 SQL 三引擎联合读写对照', '',
             '所有正式表格均为三轮样本的中位数；查询数值为各轮样本P50的中位数。'
             'OpenDB-column表示显式列前缀＋CAT5更新覆盖层＋最新Heap尾部，列段本身不会随写入更新。', '',
             '本报告只覆盖下表实际行数；没有验证未列出的规模、实际并发或生产可用性。'
             '单句柄交替读写，不是并发HTAP。基础事件模型未包含完整访客/会话产品负载，不能据此宣称产品联合目标达标。', '']
    gates = []
    for path in args.inputs:
        data = json.loads(path.read_text())
        assert data['source_unchanged_during_measurement']
        config = data['configuration']
        assert config['trials'] >= 3
        lines += [f'## 每语句{config["statement_rows"]}行：初始写入与静态读取', '',
                  f'原始样本：[{path.name}]({path.name})。相同五列数据、SQL、主键、{config["batch"]}行/提交；所有结果逐值校验。', '',
                  '| 初始行数 | 引擎/路径 | 写入+检查点+关闭 s | 分组 ms | DISTINCT ms | 趋势 ms | Top-10 ms | 主文件 MiB |',
                  '| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |']
        for row in data['summary']:
            qs = row['queries']
            write = row.get('median_write_checkpoint_close_seconds')
            write_text = f"{write:.4f}" if write is not None else "—"
            lines.append(f'| {row["rows"]} | {row["variant"]} | {write_text} | ')
            lines[-1] += ' | '.join(f'{1000 * qs[q]["median_trial_p50_seconds"]:.3f}' for q in ('group', 'distinct', 'trend', 'topk'))
            lines[-1] += f' | {row["median_file_bytes"] / 2**20:.3f} |'
        for rows in config['rows']:
            cs = [t['conversion'] for t in data['trials'] if t['rows'] == rows and 'conversion' in t]
            if cs:
                lines += ['', f'{rows}行显式快照：构建 {median(x["snapshot_seconds"] for x in cs):.4f}s，'
                          f'关闭 {median(x["close_seconds"] for x in cs):.4f}s，'
                          f'含打开/路径验证的完整转换 {median(x.get("total_seconds", x["snapshot_seconds"] + x["close_seconds"]) for x in cs):.4f}s；'
                          f'文件由 {median(x["before_bytes"] for x in cs)/2**20:.3f} 增至 {median(x["after_bytes"] for x in cs)/2**20:.3f} MiB。']
        mixed = data['mixed_trials']
        for rows in config['rows']:
            for updates in (False, True):
                selected = [t for t in mixed if t['rows'] == rows and t['updates'] == updates]
                if not selected:
                    continue
                lines += ['', f'## {rows}行起始：{"追加＋每批已提交热点更新" if updates else "仅追加"}', '',
                    f'{config["mixed_steps"]}批×{config["batch"]}行；每批提交后执行点查和四项分析。列路径每3批显式维护，'
                    f'共{config["mixed_steps"] // 3}个周期，维护前尾部最多{3 * config["batch"]}行。初始快照完整转换成本计入列路径。', '',
                    '| 路径 | 写入 s | 维护 s | 初始快照 s | 周期含维护/最终落盘 s | 分组 ms | DISTINCT ms | 趋势 ms | Top-10 ms |',
                    '| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |']
                for variant in VARIANTS:
                    ts = [t for t in selected if t['variant'] == variant]
                    assert len(ts) == config['trials']
                    ms = lambda q: median(median(t['result'][q + '_seconds']) for t in ts) * 1000
                    lines.append(f'| {variant} | {median(sum(t["result"]["write_seconds"]) for t in ts):.4f} | '
                        f'{median(sum(t["result"]["maintenance_seconds"]) for t in ts):.4f} | '
                        f'{median(t.get("initial_snapshot_seconds", 0) for t in ts):.4f} | '
                        f'{median(cycle(t) for t in ts):.4f} | ' + ' | '.join(f'{ms(q):.3f}' for q in ('group', 'distinct', 'trend', 'topk')) + ' |')
                lines += ['', '| 路径 | 提交 P50/P95/P99 ms | 写事务 P95/P99 ms | 分组 P95/P99 ms | 峰值RSS MiB | DB+WAL采样峰值 MiB | 最终文件 MiB | 打开 s | 最终检查点+关闭 s |',
                          '| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |']
                for variant in VARIANTS:
                    ts = [t for t in selected if t['variant'] == variant]
                    def pooled(q, ps):
                        samples = [x for t in ts for x in t['result'][q + '_seconds']]
                        return '/'.join(f'{1000 * quantile(samples, v):.3f}' for v in ps)
                    lines.append(f'| {variant} | {pooled("commit", (.5,.95,.99))} | {pooled("write", (.95,.99))} | '
                        f'{pooled("group", (.95,.99))} | {median(t["result"]["peak_rss_bytes"] for t in ts)/2**20:.2f} | '
                        f'{median(t["result"]["peak_db_wal_bytes"] for t in ts)/2**20:.3f} | '
                        f'{median(t["result"]["file_bytes"] for t in ts)/2**20:.3f} | '
                        f'{median(t["result"]["open_seconds"] for t in ts):.4f} | '
                        f'{median(t["result"]["checkpoint_seconds"] + t["result"]["close_seconds"] for t in ts):.4f} |')
                lines += ['', '周期为实测cycle减去单独记录的oracle生成时间，再加初始快照转换及最终检查点/关闭；'
                          '打开耗时单列，建表/预备语句及初始数据导入不属于该增量周期。写入包含INSERT、可选UPDATE和COMMIT；'
                          '提交延迟是其中子集。内存为进程RSS，文件峰值仅在步骤边界采样，不是操作系统连续峰值。', '',
                          '| OpenDB路径 | 写入含维护/转换/落盘 ≤ SQLite | 点查P50 ≤ SQLite | 分组 ≤ DuckDB | DISTINCT ≤ DuckDB | 趋势 ≤ DuckDB | Top-10 ≤ DuckDB | 同轮全通过 |',
                          '| --- | --- | --- | --- | --- | --- | --- | --- |']
                for variant in VARIANTS[:2]:
                    checks = []
                    for trial in range(1, config['trials'] + 1):
                        lookup = {t['variant']: t for t in selected if t['trial'] == trial}
                        t, sql, duck = lookup[variant], lookup['SQLite'], lookup['DuckDB']
                        result = {'input': path.name, 'rows': rows, 'updates': updates, 'variant': variant, 'trial': trial,
                                  'write': charged_write(t) <= charged_write(sql),
                                  'point': median(t['result']['point_seconds']) <= median(sql['result']['point_seconds'])}
                        for q in QUERIES[1:]:
                            result[q] = median(t['result'][q + '_seconds']) <= median(duck['result'][q + '_seconds'])
                        result['all'] = all(result[k] for k in ('write', *QUERIES))
                        checks.append(result)
                        gates.append(result)
                    labels = [f'{sum(t[k] for t in checks)}/{len(checks)}' for k in ('write', *QUERIES, 'all')]
                    lines.append('| ' + variant + ' | ' + ' | '.join(labels) + ' |')
                lines += ['', '门槛单元格表示通过轮数/总轮数；每轮查询门槛以该轮P50判断，P95/P99为描述性样本统计，不能作为SLO承诺。']
        lines += ['', '复现命令：', '', '```sh', shlex.join(data['reproduction_command']), '```', '']
    lines += ['## 持久性、资源与结论边界', '',
        '- OpenDB保持WAL提交ACK前sync_all和32 MiB阈值检查点。macOS Rust路径使用F_FULLFSYNC；SQLite使用WAL、synchronous=FULL、fullfsync=ON、checkpoint_fullfsync=ON、禁用自动检查点。DuckDB v2.0.0保留默认WAL、fsync_mode=STANDARD（标准fsync）；原生反汇编还存在独立的fcntl(fd,51)完整同步分支，本轮未启用。因此DuckDB与OpenDB并非相同OS同步策略，三库I/O协议不同，差距不能全部归因于内核效率。',
        '- DuckDB threads=1、memory_limit=1GB；SQLite缓存64 MiB；OpenDB原始页缓存64页、解码缓存计费64 MiB。没有统一进程RSS上限。单线程客户端相同；OS缓存未清空，读前正确性预检会预热，不是冷缓存测试。',
        '- 不移除异常值，使用真实原生库；源码/库/客户端摘要和环境在原始JSON中，测量期间没有构建或正确性工作负载。Heap与列路径分别列出，列构建/维护和文件增长全部保留。',
        '- 容量耗尽可正确回退Heap，但这种回退不代表维持列分析性能；本热点性能组每周期只覆盖一个热点行，不是4096项满载性能测试。旧段未回收；本负载没有后台转换或实际并发读者，不能据此判断引擎的并发能力。',
        '- 除上述固定负载外不能外推。分析门槛若失败，写入速度不能补偿；所有门槛必须由同一构建在同一持续更新状态中同时通过。', '']
    args.output.write_text('\n'.join(lines))
    args.output.with_suffix('.gates.json').write_text(json.dumps(gates, indent=2) + '\n')


if __name__ == '__main__':
    main()
