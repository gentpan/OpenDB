#!/usr/bin/env python3
"""Render crisp SVG architecture & benchmark charts and rasterize to 2x PNG via rsvg-convert."""
import argparse
import html
import json
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
RSVG_BIN = Path("/opt/homebrew/bin/rsvg-convert")

FONT = "system-ui, -apple-system, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif"
MONO = "ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace"

# Crisp light-surface palette (legible on both GitHub light & dark themes)
BG = "#ffffff"
CARD_BG = "#f8fafc"
BORDER = "#cbd5e1"
BORDER_SUBTLE = "#e2e8f0"
TEXT = "#0f172a"
MUTED = "#475569"
GRID = "#e2e8f0"

COLOR_OPENDB = "#2563eb"
COLOR_OPENDB_LIGHT = "#dbeafe"
COLOR_DUCKDB = "#d97706"
COLOR_DUCKDB_LIGHT = "#fef3c7"
COLOR_SQLITE = "#0d9488"
COLOR_SQLITE_LIGHT = "#ccfbf1"
COLOR_SQLITE_FAST = "#14b8a6"
COLOR_ACCENT = "#4f46e5"
COLOR_ACCENT_LIGHT = "#eef2ff"
COLOR_GREEN = "#059669"
COLOR_GREEN_LIGHT = "#d1fae5"


def esc(s: str) -> str:
    return html.escape(str(s), quote=True)


def render_png(svg_text: str, png_path: Path):
    png_path.parent.mkdir(parents=True, exist_ok=True)
    if not RSVG_BIN.is_file():
        raise RuntimeError(f"Missing rsvg-convert at {RSVG_BIN}")
    tmp_svg = png_path.with_suffix(".tmp.svg")
    tmp_svg.write_text(svg_text, encoding="utf-8")
    try:
        res = subprocess.run(
            [str(RSVG_BIN), "--zoom=2", "-o", str(png_path), str(tmp_svg)],
            capture_output=True,
            text=True,
            check=True,
        )
    finally:
        if tmp_svg.exists():
            tmp_svg.unlink()


def build_architecture_svg(summary: dict) -> str:
    odb_ana = summary["OpenDB-Analytics"]
    odb_fsync = summary["OpenDB-Fsync"]
    sql_on = summary["SQLite-FullFsync"]
    pk_us = odb_ana["read"]["point_p50_seconds"] * 1e6
    pk_cold_us = odb_ana["read"]["point_cold_p50_seconds"] * 1e6
    ingest_s = odb_ana["write"]["total_seconds"]
    fsync_s = odb_fsync["write"]["total_seconds"]
    size_mib = odb_ana["compact"]["file_bytes"] / (1024 * 1024)
    url_ms = odb_ana["read"]["warm_median_seconds"]["url_top"] * 1e3
    win_ms = odb_ana["read"]["warm_median_seconds"]["window_stats"] * 1e3
    compact_ms = odb_ana["compact"]["compact_seconds"] * 1e3
    rss_mib = odb_ana["read"]["peak_rss_bytes"] / (1024 * 1024)
    sql_rss_mib = sql_on["read"]["peak_rss_bytes"] / (1024 * 1024)

    w, h = 1160, 565
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" viewBox="0 0 {w} {h}">',
        f'<defs>'
        f'  <marker id="arrow" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">'
        f'    <path d="M 0 1.5 L 9 5 L 0 8.5 z" fill="{MUTED}"/>'
        f'  </marker>'
        f'  <marker id="arrowBlue" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">'
        f'    <path d="M 0 1.5 L 9 5 L 0 8.5 z" fill="{COLOR_OPENDB}"/>'
        f'  </marker>'
        f'</defs>',
        f'<rect width="{w}" height="{h}" rx="14" fill="{BG}" stroke="{BORDER}" stroke-width="1.5"/>',
        # Header
        f'<text x="32" y="40" font-family="{FONT}" font-size="21" font-weight="700" fill="{TEXT}">OpenDB — Single-File Embedded HTAP Architecture</text>',
        f'<text x="32" y="62" font-family="{FONT}" font-size="13" fill="{MUTED}">100% Safe Rust (unsafe_code = "forbid") · Unifying ACID Row Transactions with Auto-Tiered Vectorized Columnar Analytics &amp; Zero-ETL</text>',
        f'<rect x="920" y="24" width="208" height="32" rx="16" fill="{COLOR_OPENDB_LIGHT}" stroke="{COLOR_OPENDB}" stroke-width="1"/>',
        f'<text x="1024" y="45" text-anchor="middle" font-family="{FONT}" font-size="12" font-weight="700" fill="{COLOR_OPENDB}">v0.1.0-alpha.1 · MIT License</text>',
        f'<line x1="32" y1="76" x2="1128" y2="76" stroke="{BORDER_SUBTLE}" stroke-width="1"/>',
    ]

    # Layer 1: Clients & SDKs
    parts.append(f'<text x="32" y="98" font-family="{FONT}" font-size="11" font-weight="700" fill="{MUTED}" letter-spacing="0.8">CLIENTS, PROTOCOLS &amp; EMBEDDED SDKS</text>')
    clients = [
        ("Rust Crate", "Database &amp; Prepared Stmts"),
        ("CLI &amp; REPL", "opendb / migrate / export"),
        ("PGWire v3 Server", "psql / JDBC / SQLAlchemy"),
        ("Python PEP 249", "DB-API 2.0 + Arrow PyCapsule"),
        ("Go database/sql", "Zero-dep Pure Go Driver"),
        ("Node N-API &amp; C11", "Sync/Async + Arrow C ABI"),
    ]
    cw = 172
    gap = 12
    x0 = 32
    for idx, (title, sub) in enumerate(clients):
        cx = x0 + idx * (cw + gap)
        parts.append(f'<rect x="{cx}" y="106" width="{cw}" height="52" rx="8" fill="{CARD_BG}" stroke="{BORDER}" stroke-width="1.2"/>')
        parts.append(f'<text x="{cx + cw/2}" y="128" text-anchor="middle" font-family="{FONT}" font-size="12.5" font-weight="700" fill="{TEXT}">{title}</text>')
        parts.append(f'<text x="{cx + cw/2}" y="146" text-anchor="middle" font-family="{FONT}" font-size="10.5" fill="{MUTED}">{sub}</text>')
        # vertical connector down
        mx = cx + cw / 2
        parts.append(f'<line x1="{mx}" y1="158" x2="{mx}" y2="180" stroke="{MUTED}" stroke-width="1.3" marker-end="url(#arrow)"/>')

    # Layer 2: Unified SQL, Zero-ETL & Ecosystem Gateway
    parts.append(f'<text x="32" y="196" font-family="{FONT}" font-size="11" font-weight="700" fill="{MUTED}" letter-spacing="0.8">UNIFIED QUERY PLANNER, DIALECT COMPATIBILITY &amp; ECOSYSTEM GATEWAY</text>')
    gw = [
        ("Modern SQL &amp; Dialect Layer",
         "CTEs · Window Frames · Hash Join · QUALIFY · GROUP BY ALL",
         "INSERT IGNORE · REPLACE · ON DUPLICATE KEY · Savepoints",
         COLOR_ACCENT_LIGHT, COLOR_ACCENT),
        ("Zero-ETL File &amp; DB Federation",
         "Direct SELECT over *.parquet · *.csv · *.jsonl &amp; glob patterns",
         "Live read_sqlite() &amp; ATTACH DATABASE (.odb + .sqlite w/ WAL)",
         COLOR_OPENDB_LIGHT, COLOR_OPENDB),
        ("One-Command Migrate &amp; Reverse Export",
         "Import: SQLite · MySQL · PostgreSQL · DuckDB · Parquet",
         "Zero lock-in EXPORT DATABASE / export (SQL · Parquet)",
         COLOR_GREEN_LIGHT, COLOR_GREEN),
    ]
    bw = 354
    bgap = 17
    for idx, (title, l1, l2, bgc, stroke) in enumerate(gw):
        bx = 32 + idx * (bw + bgap)
        parts.append(f'<rect x="{bx}" y="204" width="{bw}" height="68" rx="9" fill="{bgc}" stroke="{stroke}" stroke-width="1.2"/>')
        parts.append(f'<text x="{bx + 14}" y="226" font-family="{FONT}" font-size="13" font-weight="700" fill="{TEXT}">{title}</text>')
        parts.append(f'<text x="{bx + 14}" y="245" font-family="{FONT}" font-size="11" fill="{TEXT}">{l1}</text>')
        parts.append(f'<text x="{bx + 14}" y="261" font-family="{FONT}" font-size="11" fill="{MUTED}">{l2}</text>')
        mx = bx + bw / 2
        parts.append(f'<line x1="{mx}" y1="272" x2="{mx}" y2="294" stroke="{MUTED}" stroke-width="1.4" marker-end="url(#arrow)"/>')

    # Layer 3: Hybrid Dual-Storage Execution Core
    parts.append(f'<text x="32" y="310" font-family="{FONT}" font-size="11" font-weight="700" fill="{MUTED}" letter-spacing="0.8">HYBRID DUAL-STORAGE CORE (SAME ACID TRANSACTION &amp; SNAPSHOT)</text>')

    # Left: OLTP Row Engine
    parts.append(f'<rect x="32" y="318" width="398" height="110" rx="10" fill="{CARD_BG}" stroke="{COLOR_SQLITE}" stroke-width="1.6"/>')
    parts.append(f'<text x="48" y="342" font-family="{FONT}" font-size="14" font-weight="700" fill="{TEXT}">OLTP Row Engine &amp; WAL02</text>')
    parts.append(f'<text x="48" y="362" font-family="{FONT}" font-size="11.5" fill="{MUTED}">• B-Tree Primary Key Index ({pk_us:.1f} µs warm / {pk_cold_us:.1f} µs cold p50)</text>')
    parts.append(f'<text x="48" y="380" font-family="{FONT}" font-size="11.5" fill="{MUTED}">• PRAGMA synchronous/fullfsync ({fsync_s:.2f} s fsync / {ingest_s:.2f} s full)</text>')
    parts.append(f'<text x="48" y="398" font-family="{FONT}" font-size="11.5" fill="{MUTED}">• SAVEPOINTs · busy_timeout · Okapi BM25 Full-Text Index</text>')
    parts.append(f'<text x="48" y="416" font-family="{FONT}" font-size="11.5" fill="{MUTED}">• Hot delta overlay preserves immediate read consistency</text>')

    # Middle: Auto-Tier Bridge
    parts.append(f'<line x1="432" y1="373" x2="458" y2="373" stroke="{COLOR_OPENDB}" stroke-width="1.8" marker-end="url(#arrowBlue)"/>')
    parts.append(f'<rect x="462" y="330" width="236" height="86" rx="10" fill="{COLOR_OPENDB_LIGHT}" stroke="{COLOR_OPENDB}" stroke-width="1.5" stroke-dasharray="5,3"/>')
    parts.append(f'<text x="580" y="354" text-anchor="middle" font-family="{FONT}" font-size="12.5" font-weight="700" fill="{COLOR_OPENDB}">Auto-Tiered Compaction</text>')
    parts.append(f'<text x="580" y="373" text-anchor="middle" font-family="{FONT}" font-size="11" fill="{TEXT}">Auto-compacts when hot_rows ≥ 16,384</text>')
    parts.append(f'<text x="580" y="390" text-anchor="middle" font-family="{FONT}" font-size="11" fill="{TEXT}">or CALL opendb_compact_analytics()</text>')
    parts.append(f'<text x="580" y="406" text-anchor="middle" font-family="{MONO}" font-size="10.5" fill="{COLOR_OPENDB}">{compact_ms:.2f} ms manual compact</text>')
    parts.append(f'<line x1="700" y1="373" x2="726" y2="373" stroke="{COLOR_OPENDB}" stroke-width="1.8" marker-end="url(#arrowBlue)"/>')

    # Right: OLAP Columnar Tier
    parts.append(f'<rect x="730" y="318" width="398" height="110" rx="10" fill="{CARD_BG}" stroke="{COLOR_OPENDB}" stroke-width="1.6"/>')
    parts.append(f'<text x="746" y="342" font-family="{FONT}" font-size="14" font-weight="700" fill="{TEXT}">Vectorized Analytics Tier (OLAP)</text>')
    parts.append(f'<text x="746" y="362" font-family="{FONT}" font-size="11.5" fill="{MUTED}">• Dictionary / Bitpack / LZ4 columnar compressed segments</text>')
    parts.append(f'<text x="746" y="380" font-family="{FONT}" font-size="11.5" fill="{MUTED}">• Fast aggregations ({win_ms:.2f} ms window · {url_ms:.2f} ms top-20 / 1M)</text>')
    parts.append(f'<text x="746" y="398" font-family="{FONT}" font-size="11.5" fill="{MUTED}">• External disk-spill sort &amp; hash aggregation operators</text>')
    parts.append(f'<text x="746" y="416" font-family="{FONT}" font-size="11.5" fill="{MUTED}">• Bounded memory ({rss_mib:.1f} MiB RSS vs SQLite {sql_rss_mib:.1f} MiB)</text>')

    parts.append(f'<line x1="231" y1="428" x2="231" y2="454" stroke="{MUTED}" stroke-width="1.4" marker-end="url(#arrow)"/>')
    parts.append(f'<line x1="929" y1="428" x2="929" y2="454" stroke="{MUTED}" stroke-width="1.4" marker-end="url(#arrow)"/>')

    # Layer 4: Single-File Portable Storage
    parts.append(f'<rect x="32" y="458" width="1096" height="84" rx="10" fill="#f1f5f9" stroke="{BORDER}" stroke-width="1.5"/>')
    parts.append(f'<text x="50" y="484" font-family="{FONT}" font-size="14" font-weight="700" fill="{TEXT}">Single-File Portable Storage Engine (.odb / :memory:)</text>')
    pills = [
        f"1M Rows = {size_mib:.1f} MiB Compacted",
        "ChaCha20-Poly1305 AEAD + rekey",
        "512 MiB WAL02 + CRC64 Checksums",
        "VACUUM / VACUUM INTO / Backup",
    ]
    pill_gap = 12
    pill_w = (1096 - 36 - pill_gap * 3) / 4
    px = 50
    for pill in pills:
        parts.append(f'<rect x="{px:.1f}" y="497" width="{pill_w:.1f}" height="28" rx="6" fill="{BG}" stroke="{BORDER}" stroke-width="1"/>')
        parts.append(f'<text x="{px + pill_w/2:.1f}" y="515" text-anchor="middle" font-family="{FONT}" font-size="11.5" font-weight="600" fill="{TEXT}">{esc(pill)}</text>')
        px += pill_w + pill_gap

    parts.append("</svg>")
    return "\n".join(parts)


def build_olap_svg(summary: dict) -> str:
    odb = summary["OpenDB-Analytics"]["read"]["warm_median_seconds"]
    duck = summary["DuckDB"]["read"]["warm_median_seconds"]
    sql = summary["SQLite-FullFsync"]["read"]["warm_median_seconds"]

    queries = [
        ("global_uv", "Global UV & Distincts"),
        ("url_top", "URL Top-20 Ranking"),
        ("country_uv", "Country UV Breakdown"),
        ("referrer_uv", "Referrer UV Breakdown"),
        ("daily_uv", "7-Day Daily Trend"),
        ("window_stats", "Time-Window Aggregate"),
    ]

    w, h = 1160, 610
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" viewBox="0 0 {w} {h}">',
        f'<rect width="{w}" height="{h}" rx="14" fill="{BG}" stroke="{BORDER}" stroke-width="1.5"/>',
        f'<text x="32" y="40" font-family="{FONT}" font-size="21" font-weight="700" fill="{TEXT}">OLAP Analytical Query Performance — 1,000,000 Web Events</text>',
        f'<text x="32" y="62" font-family="{FONT}" font-size="13" fill="{MUTED}">3-trial warm medians (milliseconds, lower is better) · Apple M5 Max · Identical 11-col schema, identical SQL &amp; FNV-1a verified</text>',
        f'<line x1="32" y1="76" x2="1128" y2="76" stroke="{BORDER_SUBTLE}" stroke-width="1"/>',
    ]

    # Legend
    legend_items = [
        (32, COLOR_OPENDB, "OpenDB v0.1.0-alpha.1 (Analytics Tier)"),
        (332, COLOR_DUCKDB, "DuckDB v2.0.0 (threads=1, memory_limit=1GB)"),
        (672, COLOR_SQLITE, "SQLite 3.54.1 (WAL, synchronous=FULL, fullfsync=ON)"),
    ]
    for lx, col, label in legend_items:
        parts.append(f'<rect x="{lx}" y="88" width="14" height="14" rx="3" fill="{col}"/>')
        parts.append(f'<text x="{lx + 21}" y="100" font-family="{FONT}" font-size="12" font-weight="600" fill="{TEXT}">{esc(label)}</text>')

    # Left Panel: All 3 Engines (0..180 ms)
    lx0, ly0, lw, lh = 32, 118, 538, 412
    parts.append(f'<rect x="{lx0}" y="{ly0}" width="{lw}" height="{lh}" rx="10" fill="{CARD_BG}" stroke="{BORDER}" stroke-width="1.2"/>')
    parts.append(f'<text x="{lx0 + 16}" y="{ly0 + 26}" font-family="{FONT}" font-size="14" font-weight="700" fill="{TEXT}">All 3 Engines Comparison (0 – 180 ms scale)</text>')

    plot_x = lx0 + 150
    plot_w = 278
    max_ms_left = 180.0
    parts.append(f'<line x1="{plot_x}" y1="{ly0 + 44}" x2="{plot_x}" y2="{ly0 + lh - 34}" stroke="{BORDER}" stroke-width="1"/>')
    for tick in (0, 45, 90, 135, 180):
        tx = plot_x + (tick / max_ms_left) * plot_w
        parts.append(f'<line x1="{tx:.1f}" y1="{ly0 + 44}" x2="{tx:.1f}" y2="{ly0 + lh - 34}" stroke="{GRID}" stroke-width="1"/>')
        parts.append(f'<text x="{tx:.1f}" y="{ly0 + lh - 16}" text-anchor="middle" font-family="{FONT}" font-size="10.5" fill="{MUTED}">{tick}</text>')
    parts.append(f'<text x="{plot_x + plot_w / 2:.1f}" y="{ly0 + lh - 3}" text-anchor="middle" font-family="{FONT}" font-size="10" fill="{MUTED}">milliseconds (lower is better)</text>')

    row_step = 54
    start_y = ly0 + 54
    for idx, (qk, qlabel) in enumerate(queries):
        gy = start_y + idx * row_step
        o_ms = odb[qk] * 1e3
        d_ms = duck[qk] * 1e3
        s_ms = sql[qk] * 1e3
        parts.append(f'<text x="{plot_x - 10}" y="{gy + 25}" text-anchor="end" font-family="{FONT}" font-size="11.5" font-weight="600" fill="{TEXT}">{esc(qlabel)}</text>')
        for b_idx, (val_ms, col, suffix) in enumerate((
            (o_ms, COLOR_OPENDB, f"{o_ms:.2f} ms ({s_ms/o_ms:.1f}× vs SQLite)"),
            (d_ms, COLOR_DUCKDB, f"{d_ms:.2f} ms"),
            (s_ms, COLOR_SQLITE, f"{s_ms:.2f} ms"),
        )):
            by = gy + b_idx * 13
            bw = max(2.5, (val_ms / max_ms_left) * plot_w)
            parts.append(f'<rect x="{plot_x}" y="{by}" width="{bw:.1f}" height="10" rx="2.5" fill="{col}"/>')
            parts.append(f'<text x="{plot_x + bw + 6:.1f}" y="{by + 8.5}" font-family="{MONO}" font-size="10" fill="{TEXT if b_idx == 0 else MUTED}" font-weight="{"700" if b_idx == 0 else "400"}">{esc(suffix)}</text>')

    # Right Panel: Head-to-Head Zoom OpenDB vs DuckDB (0..32 ms)
    rx0, ry0, rw, rh = 590, 118, 538, 412
    parts.append(f'<rect x="{rx0}" y="{ry0}" width="{rw}" height="{rh}" rx="10" fill="{CARD_BG}" stroke="{BORDER}" stroke-width="1.2"/>')
    parts.append(f'<text x="{rx0 + 16}" y="{ry0 + 26}" font-family="{FONT}" font-size="14" font-weight="700" fill="{TEXT}">Zoom: OpenDB vs DuckDB Single-Thread (0 – 32 ms)</text>')

    rplot_x = rx0 + 150
    rplot_w = 278
    max_ms_right = 32.0
    parts.append(f'<line x1="{rplot_x}" y1="{ry0 + 44}" x2="{rplot_x}" y2="{ry0 + rh - 34}" stroke="{BORDER}" stroke-width="1"/>')
    for tick in (0, 8, 16, 24, 32):
        tx = rplot_x + (tick / max_ms_right) * rplot_w
        parts.append(f'<line x1="{tx:.1f}" y1="{ry0 + 44}" x2="{tx:.1f}" y2="{ry0 + rh - 34}" stroke="{GRID}" stroke-width="1"/>')
        parts.append(f'<text x="{tx:.1f}" y="{ry0 + rh - 16}" text-anchor="middle" font-family="{FONT}" font-size="10.5" fill="{MUTED}">{tick}</text>')
    parts.append(f'<text x="{rplot_x + rplot_w / 2:.1f}" y="{ry0 + rh - 3}" text-anchor="middle" font-family="{FONT}" font-size="10" fill="{MUTED}">milliseconds (lower is better)</text>')

    for idx, (qk, qlabel) in enumerate(queries):
        gy = start_y + idx * row_step + 3
        o_ms = odb[qk] * 1e3
        d_ms = duck[qk] * 1e3
        speedup = d_ms / o_ms
        parts.append(f'<text x="{rplot_x - 10}" y="{gy + 21}" text-anchor="end" font-family="{FONT}" font-size="11.5" font-weight="600" fill="{TEXT}">{esc(qlabel)}</text>')
        for b_idx, (val_ms, col, suffix) in enumerate((
            (o_ms, COLOR_OPENDB, f"{o_ms:.2f} ms ({speedup:.1f}× faster)"),
            (d_ms, COLOR_DUCKDB, f"{d_ms:.2f} ms"),
        )):
            by = gy + b_idx * 17
            bw = max(3.0, (val_ms / max_ms_right) * rplot_w)
            parts.append(f'<rect x="{rplot_x}" y="{by}" width="{bw:.1f}" height="13" rx="3" fill="{col}"/>')
            parts.append(f'<text x="{rplot_x + bw + 6:.1f}" y="{by + 10.5}" font-family="{MONO}" font-size="10.5" fill="{COLOR_OPENDB if b_idx == 0 else MUTED}" font-weight="{"700" if b_idx == 0 else "400"}">{esc(suffix)}</text>')

    # Footer note
    sum_odb = sum(odb[q] for q, _ in queries) * 1e3
    sum_duck = sum(duck[q] for q, _ in queries) * 1e3
    sum_sql = sum(sql[q] for q, _ in queries) * 1e3
    parts.append(f'<rect x="32" y="544" width="1096" height="48" rx="8" fill="#f1f5f9" stroke="{BORDER_SUBTLE}" stroke-width="1"/>')
    parts.append(f'<text x="48" y="564" font-family="{FONT}" font-size="11.5" font-weight="600" fill="{TEXT}">Sum of 6 Analytical Queries: OpenDB {sum_odb:.2f} ms vs DuckDB (1T) {sum_duck:.2f} ms ({sum_duck/sum_odb:.2f}×) vs SQLite {sum_sql:.2f} ms ({sum_sql/sum_odb:.1f}×)</text>')
    parts.append(f'<text x="48" y="582" font-family="{FONT}" font-size="11" fill="{MUTED}">Note: Single-threaded prepared SQL across all engines (DuckDB threads=1, memory_limit=1GB; OpenDB 128 MiB analytics cache / 256 MiB stream; SQLite cache_size=-65536). MySQL unavailable locally.</text>')

    parts.append("</svg>")
    return "\n".join(parts)


def _draw_mini_hbar(parts, x, y, w, h, title, subtitle, rows, max_val, fmt_fn):
    parts.append(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="10" fill="{CARD_BG}" stroke="{BORDER}" stroke-width="1.2"/>')
    parts.append(f'<text x="{x + 16}" y="{y + 24}" font-family="{FONT}" font-size="13.5" font-weight="700" fill="{TEXT}">{esc(title)}</text>')
    parts.append(f'<text x="{x + 16}" y="{y + 41}" font-family="{FONT}" font-size="11" fill="{MUTED}">{esc(subtitle)}</text>')

    px = x + 178
    pw = w - 356
    start_y = y + 56
    step = (h - 68) / max(len(rows), 1)
    bar_h = 15 if len(rows) <= 4 else 13
    for idx, (label, val, col, note) in enumerate(rows):
        ry = start_y + idx * step
        bw = max(3.0, (val / max_val) * pw)
        parts.append(f'<text x="{px - 10}" y="{ry + bar_h - 3}" text-anchor="end" font-family="{FONT}" font-size="11" font-weight="600" fill="{TEXT}">{esc(label)}</text>')
        parts.append(f'<rect x="{px}" y="{ry}" width="{bw:.1f}" height="{bar_h}" rx="3.5" fill="{col}"/>')
        txt = fmt_fn(val) + (f" {note}" if note else "")
        parts.append(f'<text x="{px + bw + 7:.1f}" y="{ry + bar_h - 3}" font-family="{MONO}" font-size="10.5" font-weight="600" fill="{TEXT}">{esc(txt)}</text>')


def build_oltp_resources_svg(summary: dict) -> str:
    odb_a = summary["OpenDB-Analytics"]
    odb_h = summary["OpenDB-Heap"]
    odb_fsync = summary["OpenDB-Fsync"]
    odb_norm = summary["OpenDB-Normal"]
    sql_on = summary["SQLite-FullFsync"]
    sql_off = summary["SQLite-Default"]
    sql_norm = summary["SQLite-Normal"]
    duck = summary["DuckDB"]

    w, h = 1160, 706
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" viewBox="0 0 {w} {h}">',
        f'<rect width="{w}" height="{h}" rx="14" fill="{BG}" stroke="{BORDER}" stroke-width="1.5"/>',
        f'<text x="32" y="40" font-family="{FONT}" font-size="21" font-weight="700" fill="{TEXT}">OLTP Latency, Durability Modes &amp; Resource Efficiency (1M Rows)</text>',
        f'<text x="32" y="62" font-family="{FONT}" font-size="13" fill="{MUTED}">3-trial medians on Apple M5 Max · Apples-to-apples matched F_FULLFSYNC, POSIX fsync, and WAL NORMAL tiers</text>',
        f'<line x1="32" y1="76" x2="1128" y2="76" stroke="{BORDER_SUBTLE}" stroke-width="1"/>',
    ]

    # Top-Left: PK Point Lookup p50
    pk_rows = [
        ("OpenDB (Warm p50)", odb_a["read"]["point_p50_seconds"] * 1e6, COLOR_OPENDB, "(3× vs SQLite)"),
        ("OpenDB (Cold p50)", odb_a["read"]["point_cold_p50_seconds"] * 1e6, COLOR_ACCENT, "(no prior OLAP)"),
        ("SQLite 3.54.1 (Warm)", sql_on["read"]["point_p50_seconds"] * 1e6, COLOR_SQLITE, f"({sql_on['read']['point_cold_p50_seconds']*1e6:.1f} µs cold)"),
        ("DuckDB v2.0.0 (1T)", duck["read"]["point_p50_seconds"] * 1e6, COLOR_DUCKDB, "(91× slower)"),
    ]
    _draw_mini_hbar(
        parts, 32, 92, 538, 222,
        "Primary-Key Point Lookup (p50 µs, lower is better)",
        "1,000 WHERE id=? probes · cache_size=-65536 (64 MiB)",
        pk_rows, 100.0, lambda v: f"{v:.1f} µs"
    )

    # Top-Right: 1M-Row Write + Checkpoint + Close
    wr_rows = [
        ("OpenDB (fullfsync=OFF)", odb_fsync["write"]["total_seconds"], COLOR_OPENDB, "(25% faster vs SQLite)"),
        ("SQLite (fullfsync=OFF)", sql_off["write"]["total_seconds"], COLOR_SQLITE_FAST, "(matched fsync)"),
        ("OpenDB (F_FULLFSYNC)", odb_a["write"]["total_seconds"], COLOR_ACCENT, "(incl. auto-tier)"),
        ("SQLite (fullfsync=ON)", sql_on["write"]["total_seconds"], COLOR_SQLITE, "(matched flush)"),
        ("DuckDB (1T, prep SQL)", duck["write"]["total_seconds"], COLOR_DUCKDB, "(28× slower)"),
    ]
    _draw_mini_hbar(
        parts, 590, 92, 538, 222,
        "1M-Row Transactional Ingest Total (seconds, lower is better)",
        "1,000-row BEGIN/COMMIT txs + checkpoint + close (NORMAL: 0.76s vs 0.70s)",
        wr_rows, 30.0, lambda v: f"{v:.2f} s"
    )

    # Bottom-Left: File Size (MiB)
    sz_rows = [
        ("OpenDB (.odb)", odb_a["compact"]["file_bytes"] / (1024 * 1024), COLOR_OPENDB, "(smallest)"),
        ("DuckDB (1-file)", duck["read"]["file_bytes"] / (1024 * 1024), COLOR_DUCKDB, "(2.8× OpenDB)"),
        ("SQLite 3.54.1", sql_on["read"]["file_bytes"] / (1024 * 1024), COLOR_SQLITE, "(10.2× OpenDB)"),
    ]
    _draw_mini_hbar(
        parts, 32, 330, 538, 204,
        "On-Disk Database Size for 1M Events (MiB, lower is better)",
        "Measured after checkpoint + close with WAL = 0 bytes",
        sz_rows, 110.0, lambda v: f"{v:.1f} MiB"
    )

    # Bottom-Right: Peak Read RSS (MiB)
    rss_rows = [
        ("OpenDB (Analytics)", odb_a["read"]["peak_rss_bytes"] / (1024 * 1024), COLOR_OPENDB, "(4.1× lower)"),
        ("OpenDB (Heap)", odb_h["read"]["peak_rss_bytes"] / (1024 * 1024), COLOR_ACCENT, ""),
        ("DuckDB v2.0.0 (1T)", duck["read"]["peak_rss_bytes"] / (1024 * 1024), COLOR_DUCKDB, ""),
        ("SQLite 3.54.1", sql_on["read"]["peak_rss_bytes"] / (1024 * 1024), COLOR_SQLITE, "(4.1× OpenDB)"),
    ]
    _draw_mini_hbar(
        parts, 590, 330, 538, 204,
        "Peak Read Process Memory RSS (MiB, lower is better)",
        "OS rusage ru_maxrss across cold + 5 warm OLAP + 1,000 PK probes",
        rss_rows, 370.0, lambda v: f"{v:.1f} MiB"
    )

    # Footer Summary Callout (All Sync Modes Mutations & Mixed HTAP + Tail Note)
    u_odb_full = odb_a["mutate"]["update_p50_seconds"] * 1e3
    d_odb_full = odb_a["mutate"]["delete_p50_seconds"] * 1e3
    u_sql_full = sql_on["mutate"]["update_p50_seconds"] * 1e3
    d_sql_full = sql_on["mutate"]["delete_p50_seconds"] * 1e3

    u_odb_fsync = odb_fsync["mutate"]["update_p50_seconds"] * 1e6
    d_odb_fsync = odb_fsync["mutate"]["delete_p50_seconds"] * 1e6
    u_sql_fsync = sql_off["mutate"]["update_p50_seconds"] * 1e6
    d_sql_fsync = sql_off["mutate"]["delete_p50_seconds"] * 1e6

    u_odb_norm = odb_norm["mutate"]["update_p50_seconds"] * 1e6
    d_odb_norm = odb_norm["mutate"]["delete_p50_seconds"] * 1e6
    u_sql_norm = sql_norm["mutate"]["update_p50_seconds"] * 1e6
    d_sql_norm = sql_norm["mutate"]["delete_p50_seconds"] * 1e6
    u_duck = duck["mutate"]["update_p50_seconds"] * 1e6
    d_duck = duck["mutate"]["delete_p50_seconds"] * 1e6

    mix_on_tx = odb_norm["mixed"]["tx_commit_p50_seconds"] * 1e3
    mix_on_url = odb_norm["mixed"]["url_top_p50_seconds"] * 1e3
    mix_sn_tx = sql_norm["mixed"]["tx_commit_p50_seconds"] * 1e3
    mix_sn_url = sql_norm["mixed"]["url_top_p50_seconds"] * 1e3
    mix_dk_tx = duck["mixed"]["tx_commit_p50_seconds"] * 1e3
    mix_dk_url = duck["mixed"]["url_top_p50_seconds"] * 1e3

    p95_warm = odb_a["read"]["point_p95_seconds"] * 1e6
    p95_cold = odb_a["read"]["point_cold_p95_seconds"] * 1e6

    parts.append(f'<rect x="32" y="550" width="1096" height="136" rx="10" fill="#f1f5f9" stroke="{BORDER}" stroke-width="1.2"/>')
    parts.append(f'<text x="48" y="574" font-family="{FONT}" font-size="12.5" font-weight="700" fill="{TEXT}">Autocommit Mutations, Mixed HTAP &amp; Tail Latency Disclosure</text>')
    parts.append(
        f'<text x="48" y="596" font-family="{FONT}" font-size="11.5" fill="{TEXT}">'
        f'• <tspan font-weight="600">Autocommit UPDATE / DELETE (p50):</tspan> '
        f'WAL NORMAL: OpenDB {u_odb_norm:.0f}/{d_odb_norm:.0f} µs vs SQLite {u_sql_norm:.0f}/{d_sql_norm:.0f} µs '
        f'| POSIX fsync: OpenDB {u_odb_fsync:.0f}/{d_odb_fsync:.0f} µs vs SQLite {u_sql_fsync:.0f}/{d_sql_fsync:.0f} µs</text>'
    )
    parts.append(
        f'<text x="48" y="617" font-family="{FONT}" font-size="11.5" fill="{TEXT}">'
        f'  <tspan font-weight="600">Hardware F_FULLFSYNC:</tspan> OpenDB {u_odb_full:.2f}/{d_odb_full:.2f} ms ≈ SQLite {u_sql_full:.2f}/{d_sql_full:.2f} ms '
        f'| DuckDB (1T, default WAL): {u_duck:.0f}/{d_duck:.0f} µs</text>'
    )
    parts.append(
        f'<text x="48" y="639" font-family="{FONT}" font-size="11.5" fill="{TEXT}">'
        f'• <tspan font-weight="600">Mixed HTAP (1k tx + live Top-20 under WAL NORMAL):</tspan> '
        f'OpenDB tx {mix_on_tx:.2f} ms, read {mix_on_url:.2f} ms '
        f'| SQLite tx {mix_sn_tx:.2f} ms, read {mix_sn_url:.2f} ms (17× slower read) '
        f'| DuckDB tx {mix_dk_tx:.2f} ms, read {mix_dk_url:.2f} ms</text>'
    )
    parts.append(
        f'<text x="48" y="662" font-family="{FONT}" font-size="11" fill="{MUTED}">'
        f'• Tail Disclosure: OpenDB PK p95 is {p95_warm:.0f} µs warm / {p95_cold:.0f} µs cold (~6% first-per-segment column merge; &gt;90% probes hit 1–2 µs), vs SQLite p95 5–7 µs.</text>'
    )

    parts.append("</svg>")
    return "\n".join(parts)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=ROOT / "benchmarks/results/standard-htap-20261206-v2/results.json")
    parser.add_argument("--out-dir", type=Path, default=ROOT / "docs/assets")
    args = parser.parse_args()

    data = json.loads(args.input.read_text(encoding="utf-8"))
    summary = data["summary"]

    render_png(build_architecture_svg(summary), args.out_dir / "architecture.png")
    render_png(build_olap_svg(summary), args.out_dir / "benchmark-olap.png")
    render_png(build_oltp_resources_svg(summary), args.out_dir / "benchmark-oltp-resources.png")
    print(f"Rendered 3 charts into {args.out_dir}")


if __name__ == "__main__":
    main()
