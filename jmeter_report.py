#!/usr/bin/env python3
"""
jmeter_report.py
================
One-file JMeter results pipeline: JTL -> Parquet -> DuckDB -> PNG charts.

It accepts any JMeter CSV JTL (column order/casing does not matter), keeps the
raw values as text while loading so unusual response codes never break the
import, normalises the columns, writes a Parquet copy, loads a DuckDB table,
and renders the charts that the JMeter HTML dashboard produces.

Usage
-----
    python jmeter_report.py all --jtl results.jtl --db jmeter.duckdb \
        --parquet jmeter_samples.parquet --out-dir charts
    python jmeter_report.py ingest --jtl results.jtl
    python jmeter_report.py stats
    python jmeter_report.py charts
    python jmeter_report.py report --md jmeter_report.md
    python jmeter_report.py selftest

Notes
-----
* Only CSV JTLs are supported. Configure JMeter with
  ``jmeter.save.saveservice.output_format=csv``.
* Transaction controllers are detected from the "Number of samples in
  transaction ..." response message. If that is unavailable, labels without a
  hyphen are treated as transactions.
* Chart buckets default to 60 s, matching JMeter's report generator
  (``granularity = 60000`` in ``content/js/graph.js``).
* Unit tests live in ``test_jmeter_report.py``; the ``selftest`` command
  delegates to that module.
"""

# ===========================================================================
# TABLE OF CONTENTS - debugging index
# ===========================================================================
# Keep this list in sync when functions are added or renamed. Line numbers are
# intentionally omitted (they go stale immediately); for current line numbers:
#     grep -nE "^class |^def |^    def " jmeter_report.py
#
# CONFIGURATION (top of file)
#   COLUMN_ALIASES ................ canonical column -> accepted JTL aliases
#   REQUIRED ...................... timestamp, label, elapsed
#   REPORT_TEMPLATE ............... Markdown skeleton filled by the renderer
#   CHART_ORDER ................... JMeter dashboard chart order
#   DEFAULT_* / ANOMALY_* ......... report defaults and detection thresholds
#   ANOMALY_DOT_* ................. red-dot color/size
#
# TIMING
#   TIMINGS / CHART_TIMINGS / DUCKDB_TIME   console timing accumulators
#   _timed ........................ context manager for a named layer
#   _TimedConnection .............. proxies DuckDB execute time
#   _print_timings ................ console timing summary
#
# 1. SQL HELPERS
#   _qident ....................... quote a SQL identifier
#   _qstr ......................... quote a SQL string literal
#   _norm ......................... lower-case/depunctuate a column name
#   _bucket_expr .................. FLOOR(timestamp/g)*g bucket SQL
#   _r6_case_sql .................. R-6 percentile CASE expression
#   _r6_curve ..................... vectorised R-6 curve (percentiles 0..100)
#   _resolve_columns .............. map canonical names to actual JTL columns
#
# 2. INGESTION - JTL -> normalised rows -> Parquet + DuckDB
#   _list_jtl_files ............... file or directory -> JTL file list
#   _looks_like_xml ............... reject XML JTLs early
#   _source_sql ................... read_csv_auto(...) source expression
#   _describe_columns ............. read the JTL column list
#   _derived_success .............. derive success from response code
#   _build_normalised_sql ......... canonical 18-column SELECT
#     ref / optional_varchar / optional_bigint   (nested cast helpers)
#   _normalise_timestamp_units .... seconds/microseconds/nanoseconds -> ms
#   _mark_top_level_controllers ... fallback controller detection by label
#   _create_views ................. jmeter_transactions/requests/successful
#   ingest ........................ main ingestion entry point
#
# 2b. JMX TEST PLAN CONTEXT
#   JmxConfig ..................... load-shaping context parsed from a .jmx
#   parse_jmx ..................... XML -> JmxConfig (patterns, schedules, timers)
#   _resolve_jmx .................. explicit --jmx or auto-discover next to JTL
#   _jmx_tag / _jmx_props / _jmx_enabled / _jmx_humanize
#   _jmx_schedule_rows / _jmx_loops / _jmx_number / _jmx_add_timer
#   _render_jmx_config ............ Section 2 thread/ramp/timer/target tables
#
# 3. STATISTICS
#   _statistics_sql ............... pure R-6 statistics SELECT
#   _statistics_frame ............. read-only statistics frame (no table write)
#   build_statistics .............. R-6 stats table + optional CSV/Parquet export
#
# 4. PLOT HELPERS
#   _fetch ........................ SQL -> pandas DataFrame
#   _localise ..................... UTC epoch -> local display time
#   _finish ....................... titles, grid, legend, save/close
#   _line_chart ................... line/point chart
#   _scatter_chart ................ scatter chart
#   _bar_chart .................... simple bar chart
#   _grouped_bar_chart ............ grouped bars (response distribution)
#   _versus_request_df ............ JMeter Vs-Request 1 s end-time aggregation
#   _severity_color ............... severity palette for bands/callouts
#   _local_dt ..................... epoch ms -> local naive datetime
#   _mark_anomaly_legend .......... severity legend proxies
#   _annotate_highlight ........... callout box for a finding
#   _time_highlights .............. merged time-window bands + peak markers
#   _series_highlights ............ whole-run series emphasis (percentile curve)
#   _high_x_highlights ............ high-load / high-thread region
#   _tail_highlights / _category_highlights   histogram tail / bar highlight
#   _draw_anomaly_dot ............. red dot for a DuckDB anomaly point
#
# 5. CHART BUILDERS - one per dashboard chart, plus the driver
#   chart_response_time_over_time
#   chart_response_time_percentiles_over_time
#   chart_active_threads_over_time
#   chart_bytes_throughput_over_time
#   chart_latencies_over_time
#   chart_connect_time_over_time
#   chart_hits_per_second
#   chart_codes_per_second
#   chart_transactions_per_second
#   chart_total_tps
#   chart_response_time_percentiles
#   chart_response_time_distribution
#   chart_time_vs_threads
#   chart_response_time_vs_request
#   chart_latencies_vs_request
#   chart_synthetic_distribution
#   generate_charts ............... run all 16 builders, isolate failures
#
# 6. MARKDOWN ANOMALY REPORT
#   6a. TYPES AND FORMATTING
#       Finding ................... one evidence row (no causal claims)
#       ReportData ................ everything collected from DuckDB
#       _num / _signed_pct ........ number and percentage formatting
#       _fmt_time ................. local HH:MM:SS or date+time
#       _md_cell / _md_table ...... Markdown escaping and table builder
#   6b. DATA COLLECTION
#       _empty_series ............. empty series frame
#       _series_frame ............. bucket/scope/value/n frame
#       _sum_series ............... sum a column per bucket
#       _weighted_series .......... n-weighted average per bucket
#       _label_series ............. per-label series
#       _sampled_source ........... DuckDB reservoir sampling subquery
#       _collect_report_data ...... run all report queries -> ReportData
#   6c. ANOMALY DETECTION
#       _robust_stats ............. median + MAD/IQR/std scale
#       _windows .................. merge consecutive flagged buckets
#       _change_severity .......... High/Medium/Low from change and z
#       _detect_series ............ spike/dip detection per series
#       _detect_trends ............ first-third vs last-third shift
#       _detect_errors ............ failed-request bursts
#       _detect_label_outliers .... label p95/error rate vs TOTAL
#       _load_relation_rows ....... low/high request-rate medians
#       _detect_load_relation ..... response/latency vs request rate
#       _thread_relation .......... low/high thread-level averages
#       _detect_thread_relation ... response time vs threads
#       _detect_distribution_shift  first half vs second half
#       _detect_synthetic ......... share above 1500 ms
#       _detect_findings .......... run every detector -> findings
#       _finding_sort_key ......... severity then magnitude ordering
#       build_highlights .......... group findings per chart for PNG overlays
#   6d. RENDERING
#       _render_summary ........... executive summary + top signals
#       _render_overview .......... run overview table
#       _render_stats ............. per-transaction statistics table
#       _render_anomalies ......... coverage table + windows by chart
#       _render_distribution ...... load/distribution summary tables
#       _render_data_quality ...... missing columns, sampling, zero series
#       _render_report ............ fill REPORT_TEMPLATE
#       generate_markdown ......... public entry point -> one .md file
#
# 7. SELF-TESTS (separate file; see test_jmeter_report.py)
#   run_selftests ................. delegates to test_jmeter_report.py
#   test_jmeter_report.py ......... 42 unittest cases (including TOC guard)
#
# 8. CLI
#   build_parser .................. argparse definition
#   main .......................... dispatch all/ingest/stats/charts/report
# ===========================================================================

from __future__ import annotations

import argparse
import re
import sys
import time
import xml.etree.ElementTree as ET
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
import matplotlib

matplotlib.use("Agg")
import matplotlib.dates as mdates  # noqa: E402
import matplotlib.pyplot as plt  # noqa: E402

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

DEFAULT_TABLE = "jmeter_samples"
DEFAULT_GRANULARITY_MS = 60_000
VERSUS_REQUEST_GRANULARITY_MS = 1_000
LOCAL_TZ = datetime.now().astimezone().tzinfo

# --- Console timing ----------------------------------------------------------
TIMINGS: list[tuple[str, float]] = []
CHART_TIMINGS: list[tuple[str, float]] = []
DUCKDB_TIME = {"seconds": 0.0}


@contextmanager
def _timed(label: str):
    start = time.perf_counter()
    try:
        yield
    finally:
        TIMINGS.append((label, time.perf_counter() - start))


class _TimedConnection:
    """Proxy that accumulates time spent in DuckDB execute calls."""

    def __init__(self, con):
        self._con = con

    def execute(self, query, *args, **kwargs):
        start = time.perf_counter()
        try:
            return self._con.execute(query, *args, **kwargs)
        finally:
            DUCKDB_TIME["seconds"] += time.perf_counter() - start

    def close(self):
        return self._con.close()

    def __getattr__(self, name):
        return getattr(self._con, name)


def _print_timings(total: float) -> None:
    if not TIMINGS and not CHART_TIMINGS:
        return
    print("\n===== TIMING =====")
    width = 38

    def pct(seconds):
        return (seconds / total * 100.0) if total > 0 else 0.0

    for label, seconds in TIMINGS:
        print(
            f"  {label:<{width}} {seconds:>9.3f} s  {pct(seconds):>5.1f}%"
        )
    duck = DUCKDB_TIME["seconds"]
    if duck:
        print(
            f"  {'DuckDB execute time':<{width}} {duck:>9.3f} s  "
            f"{pct(duck):>5.1f}%"
        )
    print(
        f"  {'TOTAL command':<{width}} {total:>9.3f} s  100.0%"
    )
    if CHART_TIMINGS:
        print("\n  Chart times (query + render):")
        for title, seconds in sorted(
            CHART_TIMINGS, key=lambda item: -item[1]
        ):
            print(
                f"    {title:<{width - 2}} {seconds:>9.3f} s  "
                f"{pct(seconds):>5.1f}%"
            )
    print(
        "  (Layers overlap; DuckDB execute time overlaps ingest/"
        "statistics/chart queries.)"
    )

# --- Markdown anomaly report ------------------------------------------------
DEFAULT_SAMPLE_ROWS = 200_000
DEFAULT_TOP_N = 25
ANOMALY_Z = 3.5             # robust z-score threshold (median/MAD)
ANOMALY_MIN_REL = 0.20      # ignore changes smaller than 20% of baseline
RAMP_GUARD_FRACTION = 0.10  # ignore dips in the first/last 10% of buckets
REPORT_SEED = 42

OPTIONAL_COLUMNS = (
    "response_code", "response_message", "thread_name", "failure_message",
    "bytes", "sent_bytes", "all_threads", "latency", "connect",
)

REPORT_TEMPLATE = """# JMeter Performance Report

- **Generated:** {{GENERATED}}
- **Source:** {{SOURCE}}
- **Run window:** {{WINDOW}}
- **Rows:** {{ROWS}} ({{CONTROLLERS}} transaction samples, {{REQUESTS}} request samples)
- **Analysis scope:** {{SCOPE}}
- **Bucket size:** {{GRANULARITY}}
- **Downsampling:** {{SAMPLING}}

> **Scope:** This report uses JTL-derived metrics only. It lists observations, statistical thresholds, and evidence windows, and does not draw causal conclusions.

## 1. Executive summary

{{SUMMARY}}

## 2. Run overview

{{OVERVIEW}}

{{JMX_CONFIG}}

## 3. Per-transaction statistics (all labels in scope)

{{STATS}}

## 4. Anomalies by dashboard chart

{{ANOMALIES}}

## 5. Distribution and load relationships

{{DISTRIBUTION}}

## 6. Data quality and sampling

{{DATA_QUALITY}}

---
*Generated by `jmeter_report.py`. Percentiles use R-6 (JMeter-compatible) throughout. Values are rounded for readability.*
"""

CHART_ORDER = [
    "Response Time Over Time",
    "Response Time Percentiles Over Time",
    "Active Threads",
    "Bytes Throughput",
    "Latencies",
    "Connect Time",
    "Hits Per Second",
    "Codes Per Second",
    "Transactions Per Second",
    "Total Transactions Per Second",
    "Response Time Percentiles",
    "Response Time Distribution",
    "Time VS Threads",
    "Response Time Vs Request",
    "Latencies Vs Request",
    "Synthetic Response Times Distribution",
]

SEVERITY_RANK = {"High": 0, "Medium": 1, "Low": 2}
SEVERITY_COLORS = {"High": "#dc3c3d", "Medium": "#f18a59", "Low": "#fbb315"}
SEVERITY_ALPHA = 0.12
HIGHLIGHT_MAX_ANNOTATIONS = 4
HIGHLIGHT_MAX_WINDOWS = 6

# Red dots marking DuckDB-detected anomalies on charts.
ANOMALY_DOT_COLOR = "#ff0000"
ANOMALY_DOT_SIZE = 46
_ANOMALY_ONLY = False


# canonical name -> accepted normalised column names
COLUMN_ALIASES = {
    "timestamp": ["timestamp", "timestampms", "time", "starttime"],
    "elapsed": ["elapsed", "elapsedtime", "responsetime", "duration"],
    "label": ["label", "samplename", "name", "transaction"],
    "response_code": ["responsecode", "responsecode", "code", "httpcode", "status"],
    "response_message": ["responsemessage", "message", "statusmessage"],
    "thread_name": ["threadname", "thread", "threadgroup"],
    "data_type": ["datatype"],
    "success": ["success", "successful", "ok"],
    "failure_message": ["failuremessage", "errormessage", "error"],
    "bytes": ["bytes", "bytestransferred", "receivedbytes", "size"],
    "sent_bytes": ["sentbytes", "sentbytestransferred"],
    "grp_threads": ["grpthreads", "groupthreads"],
    "all_threads": ["allthreads", "activethreads", "threads"],
    "url": ["url", "requesturl", "sampleurl"],
    "latency": ["latency", "latencytime"],
    "idle_time": ["idletime", "idle"],
    "connect": ["connect", "connecttime"],
}

REQUIRED = ("timestamp", "label", "elapsed")


# ---------------------------------------------------------------------------
# Small SQL helpers
# ---------------------------------------------------------------------------


def _qident(name: str) -> str:
    """Quote a SQL identifier."""
    return '"' + str(name).replace('"', '""') + '"'


def _qstr(value) -> str:
    """Quote a SQL string literal."""
    return "'" + str(value).replace("'", "''") + "'"


def _norm(name: str) -> str:
    """Normalise a column name for alias matching."""
    return re.sub(r"[^a-z0-9]", "", str(name).lower())


def _bucket_expr(granularity_ms: int) -> str:
    """Epoch-millisecond bucket expression, aligned like JMeter's report."""
    return (
        f"CAST(FLOOR(timestamp / {granularity_ms}.0) * {granularity_ms} AS BIGINT)"
    )


def _r6_case_sql(alias: str, h_col: str) -> str:
    """SQL for the R-6 (Weibull) percentile, matching Commons-Math/JMeter.

    Requires ``r`` (window-ranked rows with ``rn``/``elapsed``) and ``c``
    (per-group ``n`` and ``h_*`` columns) in the surrounding query.
    """
    return (
        "CASE\n"
        f"            WHEN {h_col} <= 1 THEN MIN(CASE WHEN r.rn = 1 THEN r.elapsed END)\n"
        f"            WHEN {h_col} >= c.n THEN MIN(CASE WHEN r.rn = c.n THEN r.elapsed END)\n"
        "            ELSE\n"
        f"                MIN(CASE WHEN r.rn = FLOOR({h_col}) THEN r.elapsed END)\n"
        f"                + ({h_col} - FLOOR({h_col})) *\n"
        f"                  (MIN(CASE WHEN r.rn = FLOOR({h_col}) + 1 THEN r.elapsed END)\n"
        f"                   - MIN(CASE WHEN r.rn = FLOOR({h_col}) THEN r.elapsed END))\n"
        "        END"
        f" AS {alias}"
    )


def _r6_curve(values, percentiles) -> np.ndarray:
    """Vectorised R-6 percentile curve for percentiles 0..100."""
    ordered = np.sort(np.asarray(values, dtype=float))
    n = len(ordered)
    if n == 0:
        return np.array([], dtype=float)
    h = np.clip((n + 1) * np.asarray(percentiles, dtype=float) / 100.0, 1, n)
    lower = np.floor(h).astype(int)
    fraction = h - lower
    lo_idx = np.clip(lower - 1, 0, n - 1)
    hi_idx = np.clip(lower, 0, n - 1)
    return ordered[lo_idx] + fraction * (ordered[hi_idx] - ordered[lo_idx])


def _resolve_columns(actual_columns):
    """Map canonical column names to the actual columns in a JTL."""
    by_norm = {_norm(c): c for c in actual_columns}
    mapping = {}
    for canonical, aliases in COLUMN_ALIASES.items():
        for alias in aliases:
            if alias in by_norm:
                mapping[canonical] = by_norm[alias]
                break
    return mapping


# ---------------------------------------------------------------------------
# Ingestion: JTL -> normalised table -> Parquet -> DuckDB
# ---------------------------------------------------------------------------


def _list_jtl_files(path) -> list[str]:
    p = Path(path)
    if not p.exists():
        raise FileNotFoundError(f"JTL input not found: {p}")
    if p.is_dir():
        files = sorted(list(p.glob("*.jtl")) + list(p.glob("*.csv")))
        if not files:
            raise FileNotFoundError(f"No .jtl or .csv files found in directory: {p}")
        return [str(f) for f in files]
    return [str(p)]


def _looks_like_xml(path) -> bool:
    with open(path, "rb") as handle:
        head = handle.read(512).lstrip().lower()
    return head.startswith(b"<?xml") or head.startswith(b"<testresults")


def _source_sql(files) -> str:
    paths = ", ".join(_qstr(Path(f).resolve().as_posix()) for f in files)
    # With all_varchar there is no type inference; the header defines the
    # columns. For a single large JTL, sample_size=-1 forces a full-file schema
    # pass twice (DESCRIBE + CREATE) and roughly triples ingest time. Keep -1
    # only for multi-file directory unions where schemas may differ.
    sample_size = -1 if len(files) > 1 else 20_480
    return (
        f"read_csv_auto([{paths}], header = true, all_varchar = true, "
        f"sample_size = {sample_size}, union_by_name = true)"
    )


def _describe_columns(con, source_sql: str) -> list[str]:
    rows = con.execute(f"DESCRIBE SELECT * FROM {source_sql}").fetchall()
    return [row[0] for row in rows]


def _derived_success(code_ref: str | None) -> str:
    """Infer success from the HTTP status when the success column is absent."""
    if not code_ref:
        return "TRUE"
    return (
        "CASE\n"
        f"            WHEN {code_ref} IS NULL THEN TRUE\n"
        f"            WHEN regexp_matches(CAST({code_ref} AS VARCHAR), '^[23][0-9][0-9]$') THEN TRUE\n"
        "            ELSE FALSE\n"
        "        END"
    )


def _build_normalised_sql(source_sql: str, actual_columns) -> str:
    mapping = _resolve_columns(actual_columns)
    missing = [name for name in REQUIRED if name not in mapping]
    if missing:
        raise ValueError(
            "JTL is missing required column(s): "
            + ", ".join(missing)
            + f". Found columns: {actual_columns}"
        )

    def ref(canonical):
        column = mapping.get(canonical)
        return _qident(column) if column else None

    label_ref = ref("label")
    code_ref = ref("response_code")
    message_ref = ref("response_message")
    success_ref = ref("success")

    def optional_varchar(canonical):
        column = ref(canonical)
        return f"CAST({column} AS VARCHAR)" if column else "CAST(NULL AS VARCHAR)"

    def optional_bigint(canonical):
        column = ref(canonical)
        return f"TRY_CAST({column} AS BIGINT)" if column else "CAST(NULL AS BIGINT)"

    ts_ref = ref("timestamp")
    timestamp_expr = (
        "COALESCE("
        f"TRY_CAST(TRY_CAST({ts_ref} AS DOUBLE) AS BIGINT), "
        f"EPOCH_MS(TRY_CAST({ts_ref} AS TIMESTAMP))"
        ")"
    )

    elapsed_expr = f"TRY_CAST({ref('elapsed')} AS BIGINT)"

    if success_ref:
        success_expr = (
            "CASE\n"
            f"            WHEN lower(trim({success_ref})) IN ('true','1','yes','y','t') THEN TRUE\n"
            f"            WHEN lower(trim({success_ref})) IN ('false','0','no','n','f') THEN FALSE\n"
            f"            WHEN trim({success_ref}) = '' THEN {_derived_success(code_ref)}\n"
            "            ELSE NULL\n"
            "        END"
        )
    else:
        success_expr = _derived_success(code_ref)

    message_expr = message_ref or "CAST(NULL AS VARCHAR)"
    controller_expr = (
        "CASE\n"
        f"            WHEN {message_expr} LIKE 'Number of samples in transaction%' THEN TRUE\n"
        "            ELSE FALSE\n"
        "        END"
    )

    columns = [
        ("timestamp", timestamp_expr),
        ("elapsed", elapsed_expr),
        ("label", f"CAST({label_ref} AS VARCHAR)"),
        ("response_code", optional_varchar("response_code")),
        ("response_message", optional_varchar("response_message")),
        ("thread_name", optional_varchar("thread_name")),
        ("data_type", optional_varchar("data_type")),
        ("success", success_expr),
        ("failure_message", optional_varchar("failure_message")),
        ("bytes", optional_bigint("bytes")),
        ("sent_bytes", optional_bigint("sent_bytes")),
        ("grp_threads", optional_bigint("grp_threads")),
        ("all_threads", optional_bigint("all_threads")),
        ("url", optional_varchar("url")),
        ("latency", optional_bigint("latency")),
        ("idle_time", optional_bigint("idle_time")),
        ("connect", optional_bigint("connect")),
        ("is_controller", controller_expr),
    ]
    select_list = ",\n        ".join(f"{expr} AS {name}" for name, expr in columns)
    return (
        "SELECT * FROM (\n"
        "    SELECT\n"
        f"        {select_list}\n"
        f"    FROM {source_sql}\n"
        ") WHERE timestamp IS NOT NULL"
    )


def _normalise_timestamp_units(con, table: str) -> str | None:
    """Scale timestamps to milliseconds when the JTL used s/us/ns."""
    max_ts = con.execute(f"SELECT MAX(timestamp) FROM {table}").fetchone()[0]
    if max_ts is None:
        return None
    if 0 < max_ts < 100_000_000_000:  # seconds
        con.execute(f"UPDATE {table} SET timestamp = timestamp * 1000")
        return "seconds->milliseconds"
    if max_ts >= 100_000_000_000_000_000:  # nanoseconds
        con.execute(f"UPDATE {table} SET timestamp = timestamp // 1000000")
        return "nanoseconds->milliseconds"
    if max_ts >= 100_000_000_000_000:  # microseconds
        con.execute(f"UPDATE {table} SET timestamp = timestamp // 1000")
        return "microseconds->milliseconds"
    return None


def _mark_top_level_controllers(con, table: str) -> None:
    """Fallback controller detection when no transaction messages exist.

    JMeter appends ``-<n>`` to nested sample labels, so a label without a
    hyphen is treated as a top-level transaction (including single-sampler
    transactions such as ``Feed`` and ``search``). If the JTL contains no
    hyphenated labels at all, there is no hierarchy to exploit: leave
    everything as a request so hits/statistics still work.
    """
    child_rows = con.execute(
        f"SELECT COUNT(*) FROM {table} WHERE label LIKE '%-%'"
    ).fetchone()[0]
    if child_rows == 0:
        return
    con.execute(
        f"UPDATE {table} SET is_controller = TRUE WHERE label NOT LIKE '%-%'"
    )


def _create_views(con, table: str) -> None:
    con.execute(
        f"""
        CREATE OR REPLACE VIEW jmeter_transactions AS
        SELECT * FROM {table}
        WHERE is_controller
           OR NOT EXISTS (SELECT 1 FROM {table} WHERE is_controller)
        """
    )
    con.execute(
        f"""
        CREATE OR REPLACE VIEW jmeter_requests AS
        SELECT * FROM {table}
        WHERE NOT is_controller
           OR NOT EXISTS (SELECT 1 FROM {table} WHERE is_controller)
        """
    )
    con.execute(
        """
        CREATE OR REPLACE VIEW jmeter_successful_requests AS
        SELECT * FROM jmeter_requests WHERE success IS TRUE
        """
    )


def ingest(jtl_path, db_path, parquet_path, table: str = DEFAULT_TABLE) -> dict:
    """Load one or more JTL files into DuckDB and write a Parquet copy."""
    files = _list_jtl_files(jtl_path)
    for file in files:
        if _looks_like_xml(file):
            raise ValueError(
                f"XML JTL is not supported: {file}. "
                "Save results as CSV (jmeter.save.saveservice.output_format=csv)."
            )

    db_path = Path(db_path)
    parquet_path = Path(parquet_path)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    parquet_path.parent.mkdir(parents=True, exist_ok=True)

    source_sql = _source_sql(files)
    con = _TimedConnection(duckdb.connect(str(db_path)))
    try:
        with _timed("Ingest: JTL read + normalise"):
            actual_columns = _describe_columns(con, source_sql)
            normalised_sql = _build_normalised_sql(source_sql, actual_columns)
            con.execute(f"CREATE OR REPLACE TABLE {table} AS {normalised_sql}")

        with _timed("Ingest: controller/timestamp fixes"):
            controller_rows = con.execute(
                f"SELECT COUNT(*) FROM {table} WHERE is_controller"
            ).fetchone()[0]
            if controller_rows == 0:
                _mark_top_level_controllers(con, table)

            scaled = _normalise_timestamp_units(con, table)

            rows = con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            controllers = con.execute(
                f"SELECT COUNT(*) FROM {table} WHERE is_controller"
            ).fetchone()[0]
            requests = rows - controllers

        with _timed("Ingest: views"):
            _create_views(con, table)

        with _timed("Ingest: Parquet write"):
            con.execute(
                f"COPY {table} TO {_qstr(parquet_path.resolve().as_posix())} "
                "(FORMAT PARQUET, COMPRESSION ZSTD)"
            )

        with _timed("Ingest: metadata"):
            con.execute(
                f"""
                CREATE OR REPLACE TABLE jmeter_metadata AS
                SELECT
                    {_qstr(', '.join(Path(f).name for f in files))} AS source,
                    {rows} AS rows,
                    {controllers} AS controller_rows,
                    {requests} AS request_rows,
                    {_qstr(scaled or "already milliseconds")} AS timestamp_scaling,
                    current_timestamp AS ingested_at
                """
            )
        return {
            "rows": rows,
            "controllers": controllers,
            "requests": requests,
            "parquet": str(parquet_path),
            "source": ", ".join(files),
            "scaled": scaled,
        }
    finally:
        con.close()


# ---------------------------------------------------------------------------
# Statistics
# ---------------------------------------------------------------------------


def _statistics_sql(relation: str) -> str:
    """Return the R-6 statistics SELECT without writing a table."""
    percentile_cases = ",\n            ".join(
        [
            _r6_case_sql("median", "c.h_median"),
            _r6_case_sql("p90", "c.h_p90"),
            _r6_case_sql("p95", "c.h_p95"),
            _r6_case_sql("p99", "c.h_p99"),
        ]
    )
    return f"""
        WITH ranked AS (
            SELECT
                group_label,
                elapsed,
                ROW_NUMBER() OVER (PARTITION BY group_label ORDER BY elapsed) AS rn,
                COUNT(*) OVER (PARTITION BY group_label) AS n
            FROM (
                SELECT label AS group_label, elapsed
                FROM {relation}
                WHERE elapsed IS NOT NULL
                UNION ALL
                SELECT 'TOTAL', elapsed
                FROM {relation}
                WHERE elapsed IS NOT NULL
            )
        ),
        base AS (
            SELECT
                CASE WHEN GROUPING(label) = 1 THEN 'TOTAL' ELSE label END AS group_label,
                COUNT(*) AS samples,
                COUNT(*) FILTER (WHERE success IS FALSE) AS failures,
                AVG(elapsed) AS average,
                MIN(elapsed) AS min_elapsed,
                MAX(elapsed) AS max_elapsed,
                COALESCE(SUM(bytes), 0) AS total_bytes,
                COALESCE(SUM(sent_bytes), 0) AS total_sent_bytes,
                MIN(timestamp) AS first_timestamp,
                MAX(timestamp + elapsed) AS last_timestamp
            FROM {relation}
            GROUP BY GROUPING SETS ((label), ())
        ),
        calc AS (
            SELECT
                group_label,
                n,
                (n + 1) * 0.50 AS h_median,
                (n + 1) * 0.90 AS h_p90,
                (n + 1) * 0.95 AS h_p95,
                (n + 1) * 0.99 AS h_p99
            FROM ranked
            GROUP BY group_label, n
        ),
        pct AS (
            SELECT
                c.group_label,
                {percentile_cases}
            FROM calc c
            JOIN ranked r ON r.group_label = c.group_label
            GROUP BY c.group_label, c.n, c.h_median, c.h_p90, c.h_p95, c.h_p99
        ),
        durations AS (
            SELECT
                b.*,
                p.median,
                p.p90,
                p.p95,
                p.p99,
                NULLIF(b.last_timestamp - b.first_timestamp, 0) / 1000.0
                    AS duration_seconds
            FROM base b
            LEFT JOIN pct p ON p.group_label = b.group_label
        )
        SELECT
            group_label AS label,
            samples,
            failures,
            ROUND(failures * 100.0 / NULLIF(samples, 0), 2) AS error_pct,
            ROUND(average, 2) AS average,
            ROUND(median, 2) AS median,
            ROUND(p90, 2) AS p90,
            ROUND(p95, 2) AS p95,
            ROUND(p99, 2) AS p99,
            min_elapsed,
            max_elapsed,
            ROUND(samples / duration_seconds, 2) AS throughput,
            ROUND(total_bytes / 1024.0 / duration_seconds, 2) AS received_kb_per_sec,
            ROUND(total_sent_bytes / 1024.0 / duration_seconds, 2) AS sent_kb_per_sec
        FROM durations
    """


def _statistics_frame(con, include_sub_samples: bool = False) -> pd.DataFrame:
    """Compute statistics without writing the jmeter_statistics table."""
    relation = "jmeter_samples" if include_sub_samples else "jmeter_transactions"
    order = "ORDER BY CASE WHEN label = 'TOTAL' THEN 1 ELSE 0 END, label"
    return con.execute(f"SELECT * FROM ({_statistics_sql(relation)}) stats {order}").df()


def build_statistics(con, out_dir=None, include_sub_samples: bool = False,
                     write_files: bool = True, verbose: bool = True):
    """Build the JMeter statistics table and (optionally) export CSV + Parquet."""
    relation = "jmeter_samples" if include_sub_samples else "jmeter_transactions"
    with _timed("Statistics: query"):
        con.execute(
            f"CREATE OR REPLACE TABLE jmeter_statistics AS {_statistics_sql(relation)}"
        )

        order = "ORDER BY CASE WHEN label = 'TOTAL' THEN 1 ELSE 0 END, label"
        df = con.execute(f"SELECT * FROM jmeter_statistics {order}").df()

    if write_files:
        if out_dir is None:
            raise ValueError("out_dir is required when write_files=True")
        out_dir = Path(out_dir)
        out_dir.mkdir(parents=True, exist_ok=True)
        parquet_path = out_dir / "statistics.parquet"
        csv_path = out_dir / "statistics.csv"
        with _timed("Statistics: export"):
            con.execute(
                f"COPY (SELECT * FROM jmeter_statistics {order}) "
                f"TO {_qstr(parquet_path.resolve().as_posix())} "
                "(FORMAT PARQUET, COMPRESSION ZSTD)"
            )
            con.execute(
                f"COPY (SELECT * FROM jmeter_statistics {order}) "
                f"TO {_qstr(csv_path.resolve().as_posix())} "
                "(FORMAT CSV, HEADER, DELIMITER ',')"
            )
        if verbose:
            print("\n===== JMETER STATISTICS =====")
            print(df.to_string(index=False))
            print(f"\nWrote {csv_path} and {parquet_path}")
    elif verbose:
        print("\n===== JMETER STATISTICS =====")
        print(df.to_string(index=False))

    return df


# ---------------------------------------------------------------------------
# Plot helpers
# ---------------------------------------------------------------------------


def _fetch(con, sql: str) -> pd.DataFrame:
    return con.execute(sql).df()


def _localise(df: pd.DataFrame, column: str = "time") -> pd.DataFrame:
    df = df.copy()
    df[column] = (
        pd.to_datetime(df[column], utc=True)
        .dt.tz_convert(LOCAL_TZ)
        .dt.tz_localize(None)
    )
    return df


def _severity_color(severity: str) -> str:
    return SEVERITY_COLORS.get(severity, "#6b6b6b")


def _local_dt(ms):
    return datetime.fromtimestamp(float(ms) / 1000.0, LOCAL_TZ).replace(tzinfo=None)


def _mark_anomaly_legend(ax, severities):
    from matplotlib.patches import Patch

    handles = []
    for severity in ("High", "Medium", "Low"):
        if severity in severities:
            color = _severity_color(severity)
            handles.append(
                Patch(
                    facecolor=color,
                    edgecolor=color,
                    alpha=0.35,
                    label=f"{severity} anomaly",
                )
            )
    ax._anomaly_handles = handles


def _annotate_highlight(ax, x, y, text, color, offset=(10, 10),
                        ha="left", va="bottom", xycoords="data"):
    if text.count("\n") >= 1:
        offset = (offset[0], max(offset[1], 8))
    ax.annotate(
        text,
        (x, y),
        xycoords=xycoords,
        xytext=offset,
        textcoords="offset points",
        fontsize=8.5,
        color="#191919",
        horizontalalignment=ha,
        verticalalignment=va,
        zorder=6,
        bbox=dict(
            boxstyle="round,pad=0.3", fc="white", ec=color, alpha=0.95
        ),
    )


def _time_highlights(ax, df, x, y, series, findings, date_axis=True,
                     series_map=None):
    """Shade merged anomaly windows and mark the peak point on the series."""
    if df is None or df.empty or not findings:
        return
    values = pd.Series(df[x]).dropna()
    if values.empty:
        return
    unique = values.drop_duplicates().sort_values()
    if len(unique) > 1:
        diffs = unique.diff().dropna()
        if date_axis:
            bucket_ms = float(diffs.dt.total_seconds().median() * 1000.0)
            span_ms = float(
                (unique.iloc[-1] - unique.iloc[0]).total_seconds() * 1000.0
            )
        else:
            bucket_ms = float(diffs.median())
            span_ms = float(unique.iloc[-1] - unique.iloc[0])
    else:
        bucket_ms = 0.0
        span_ms = 0.0

    resolved = []
    for finding in sorted(
        findings, key=lambda item: SEVERITY_RANK.get(item.severity, 9)
    ):
        target = None
        if series_map:
            target = series_map.get(finding.metric)
        if target is None and series:
            scope = str(finding.scope)
            if scope in set(df[series].astype(str)):
                target = scope
        resolved.append((finding, target))

    focus = {target for _, target in resolved if target}
    if series and focus:
        series_names = set(df[series].astype(str))
        if len(series_names) <= 8:
            for line in ax.get_lines():
                name = str(line.get_label())
                if name in focus:
                    line.set_linewidth(2.4)
                    line.set_zorder(3)
                elif name in series_names:
                    line.set_alpha(0.30)
                    line.set_linewidth(1.2)

    bands = []
    for finding in sorted(findings, key=lambda item: item.start_ms):
        start, end = float(finding.start_ms), float(finding.end_ms)
        if bands and start <= bands[-1]["end"] + max(bucket_ms, 1.0):
            bands[-1]["end"] = max(bands[-1]["end"], end)
            if SEVERITY_RANK.get(finding.severity, 9) < SEVERITY_RANK.get(
                bands[-1]["severity"], 9
            ):
                bands[-1]["severity"] = finding.severity
        else:
            bands.append({"start": start, "end": end, "severity": finding.severity})

    selected = sorted(
        bands,
        key=lambda band: (SEVERITY_RANK.get(band["severity"], 9), band["start"]),
    )[:HIGHLIGHT_MAX_WINDOWS]
    pad = max(bucket_ms * 0.25, span_ms * 0.005)
    for band in sorted(
        selected, key=lambda item: -SEVERITY_RANK.get(item["severity"], 9)
    ):
        if span_ms and (band["end"] - band["start"]) >= 0.9 * span_ms:
            continue
        color = _severity_color(band["severity"])
        lo = band["start"] - pad
        hi = band["end"] + bucket_ms + pad
        if date_axis:
            lo, hi = _local_dt(lo), _local_dt(hi)
        ax.axvspan(
            lo, hi, facecolor=color, alpha=SEVERITY_ALPHA,
            edgecolor=color, linewidth=0.8, zorder=0,
        )

    severities = set()
    annotations = 0
    dot_labelled = False
    for finding, target in resolved:
        severities.add(finding.severity)
        color = _severity_color(finding.severity)
        # Trend findings describe a sustained shift; a peak marker would sit
        # on the maximum, not the trend's last-third value. Use a compact
        # top-left badge instead (the band still carries the window).
        if finding.z == 0.0 and finding.direction in ("increase", "decrease"):
            if annotations < HIGHLIGHT_MAX_ANNOTATIONS:
                label = target if target is not None else finding.scope
                _annotate_highlight(
                    ax, 0.01, 0.96 - 0.06 * annotations,
                    f"Sustained {finding.direction}: {label}",
                    color, offset=(2, 0), ha="left", va="top",
                    xycoords=("axes fraction", "axes fraction"),
                )
                annotations += 1
            continue
        if target is None and series is not None:
            if annotations < HIGHLIGHT_MAX_ANNOTATIONS:
                _annotate_highlight(
                    ax, 0.5, 0.95 - 0.05 * annotations,
                    f"{finding.severity}: {finding.scope}",
                    color, offset=(0, -2), ha="center", va="top",
                    xycoords=("axes fraction", "axes fraction"),
                )
                annotations += 1
            continue

        subset = df
        if target is not None and series:
            subset = subset[subset[series].astype(str) == target]
        if date_axis:
            lo, hi = _local_dt(finding.start_ms), _local_dt(finding.end_ms)
            subset = subset[(subset[x] >= lo) & (subset[x] <= hi)]
        else:
            subset = subset[
                (subset[x] >= finding.start_ms) & (subset[x] <= finding.end_ms)
            ]
        subset = subset.dropna(subset=[x, y])
        if subset.empty:
            continue

        if np.isfinite(finding.baseline):
            right_ms = finding.end_ms + bucket_ms
            left = _local_dt(finding.start_ms) if date_axis else finding.start_ms
            right = _local_dt(right_ms) if date_axis else right_ms
            ax.hlines(
                finding.baseline, left, right, colors="#666666",
                linewidth=0.8, alpha=0.55, zorder=2,
            )

        peak = subset[y].idxmin() if finding.direction in (
            "dip", "decrease"
        ) else subset[y].idxmax()
        px, py = subset.loc[peak, x], subset.loc[peak, y]
        _draw_anomaly_dot(
            ax, px, py,
            label=None if dot_labelled else "DuckDB anomaly",
        )
        dot_labelled = True
        if annotations < HIGHLIGHT_MAX_ANNOTATIONS:
            change = (
                _signed_pct(finding.change_pct)
                if finding.change_pct is not None
                else "n/a"
            )
            label = target if target is not None else finding.scope
            xmin, xmax = df[x].min(), df[x].max()
            near_right = px >= xmin + (xmax - xmin) * 0.75
            ymin, ymax = ax.get_ylim()
            near_top = py >= ymin + (ymax - ymin) * 0.80
            _annotate_highlight(
                ax, px, py,
                f"{finding.severity}: {label}\n"
                f"{change} | {_num(finding.observed)}{finding.unit}",
                color,
                offset=(-10 if near_right else 10, -10 if near_top else 10),
                ha="right" if near_right else "left",
                va="top" if near_top else "bottom",
            )
            annotations += 1
    _mark_anomaly_legend(ax, severities)


def _series_highlights(ax, df, x, y, series, findings, point_x=None):
    """Emphasise a whole-run series outlier (e.g. a label percentile curve)."""
    if df is None or df.empty or not findings:
        return
    ordered = sorted(
        findings, key=lambda item: SEVERITY_RANK.get(item.severity, 9)
    )
    focus = {str(item.scope) for item in ordered}
    if series and focus:
        series_names = set(df[series].astype(str))
        if len(series_names) <= 8:
            for line in ax.get_lines():
                name = str(line.get_label())
                if name in focus:
                    line.set_linewidth(2.4)
                    line.set_zorder(3)
                elif name in series_names:
                    line.set_alpha(0.30)
                    line.set_linewidth(1.2)

    highest = ordered[0]
    highest_color = _severity_color(highest.severity)
    if point_x is not None:
        upper = float(np.max(pd.to_numeric(df[x], errors="coerce").dropna()))
        ax.axvspan(
            point_x, upper, color="#f2f2f2", alpha=0.85, zorder=0
        )
        ax.axvline(
            point_x, color=highest_color, linewidth=1.0, alpha=0.9, zorder=2
        )

    severities = set()
    annotations = 0
    dot_labelled = False
    for finding in ordered:
        scope = str(finding.scope)
        subset = df[df[series].astype(str) == scope] if series else df
        if subset.empty:
            continue
        color = _severity_color(finding.severity)
        ax.plot(
            subset[x], subset[y], color=color, linewidth=3.0,
            alpha=0.65, zorder=4,
        )
        ax.axhline(
            finding.baseline, color="#666666", linewidth=0.8, alpha=0.55,
            zorder=2,
        )
        if point_x is not None:
            point = subset[subset[x] == point_x]
            if not point.empty:
                px, py = point[x].iloc[0], point[y].iloc[0]
                _draw_anomaly_dot(
                    ax, px, py,
                    label=None if dot_labelled else "DuckDB anomaly",
                )
                dot_labelled = True
                if annotations < HIGHLIGHT_MAX_ANNOTATIONS:
                    ymin, ymax = ax.get_ylim()
                    near_top = py >= ymin + (ymax - ymin) * 0.80
                    _annotate_highlight(
                        ax, px, py,
                        f"{finding.severity}: {scope}\n"
                        f"p95 {_num(finding.observed)} ms vs "
                        f"{_num(finding.baseline)} ms",
                        color, offset=(-10, -10 if near_top else 10),
                        ha="right", va="top" if near_top else "bottom",
                    )
                    annotations += 1
        severities.add(finding.severity)
    _mark_anomaly_legend(ax, severities)


def _high_x_highlights(ax, df, x, y, findings, region_label):
    """Neutral wash plus a severity bracket over the high-x region."""
    if df is None or df.empty or not findings:
        return
    values = pd.to_numeric(df[x], errors="coerce").dropna()
    if values.empty:
        return
    cuts = [item.x_cut for item in findings if item.x_cut is not None]
    cutoff = float(min(cuts)) if cuts else float(values.quantile(0.75))
    minimum, maximum = float(values.min()), float(values.max())
    if maximum <= cutoff or cutoff <= minimum:
        return
    highest = min(
        findings, key=lambda item: SEVERITY_RANK.get(item.severity, 9)
    )
    color = _severity_color(highest.severity)
    ax.axvspan(cutoff, maximum, color="#f2f2f2", alpha=0.85, zorder=0)
    ax.axvline(cutoff, color=color, linewidth=1.2, alpha=0.9, zorder=2)
    high = df[pd.to_numeric(df[x], errors="coerce") >= cutoff].dropna(
        subset=[x, y]
    )
    if not high.empty:
        peak = high[y].idxmax()
        px, py = high.loc[peak, x], high.loc[peak, y]
        _draw_anomaly_dot(ax, px, py, label="DuckDB anomaly")
        ax.hlines(
            highest.baseline, minimum, cutoff, colors="#666666",
            linewidth=0.8, alpha=0.55, zorder=2,
        )
        ax.hlines(
            highest.observed, cutoff, maximum, colors=color,
            linewidth=1.0, alpha=0.9, zorder=2,
        )
        change = (
            _signed_pct(highest.change_pct)
            if highest.change_pct is not None
            else "n/a"
        )
        near_right = px >= minimum + (maximum - minimum) * 0.75
        ymin, ymax = ax.get_ylim()
        near_top = py >= ymin + (ymax - ymin) * 0.80
        _annotate_highlight(
            ax, px, py,
            f"{highest.severity}: {region_label}\n"
            f"{change} | median {_num(highest.observed)}{highest.unit}",
            color,
            offset=(-10 if near_right else 10, -10 if near_top else 10),
            ha="right" if near_right else "left",
            va="top" if near_top else "bottom",
        )
    _mark_anomaly_legend(ax, {item.severity for item in findings})


def _tail_highlights(ax, x_values, findings, threshold=1500, bin_width=100):
    """Neutral wash plus a severity divider for the slow tail of a histogram."""
    if not findings or len(x_values) == 0:
        return
    highest = min(
        findings, key=lambda item: SEVERITY_RANK.get(item.severity, 9)
    )
    cuts = [item.x_cut for item in findings if item.x_cut is not None]
    threshold = float(min(cuts)) if cuts else float(threshold)
    color = _severity_color(highest.severity)
    upper = float(np.max(x_values)) + float(bin_width)
    ax.axvspan(threshold, upper, color="#f2f2f2", alpha=0.85, zorder=0)
    ax.axvline(threshold, color=color, linewidth=1.2, alpha=0.9, zorder=1)
    _annotate_highlight(
        ax, threshold, 0.95,
        f"{highest.severity}: slow tail\n>= {threshold:.0f} ms",
        color, offset=(4, -10), va="top",
        xycoords=("data", "axes fraction"),
    )
    _mark_anomaly_legend(ax, {item.severity for item in findings})


def _category_highlights(ax, categories, findings):
    """Outline the highlighted category bar (used by the synthetic chart)."""
    if not findings:
        return
    highest = min(
        findings, key=lambda item: SEVERITY_RANK.get(item.severity, 9)
    )
    color = _severity_color(highest.severity)
    for index, category in enumerate(categories):
        label = str(category)
        if "1500" in label and ">" in label and index < len(ax.patches):
            ax.patches[index].set_edgecolor(color)
            ax.patches[index].set_linewidth(2.5)
            height = ax.patches[index].get_height()
            _draw_anomaly_dot(
                ax, index, height, label="DuckDB anomaly"
            )
            _annotate_highlight(
                ax, index, height,
                f"{highest.severity}: slow requests", color,
            )
            break
    _mark_anomaly_legend(ax, {item.severity for item in findings})


def _draw_anomaly_dot(ax, x, y, label=None):
    """Red dot for a DuckDB-detected anomaly point."""
    ax.scatter(
        [x], [y], s=ANOMALY_DOT_SIZE, color=ANOMALY_DOT_COLOR,
        edgecolors="white", linewidths=0.8, zorder=8, label=label,
    )


def _finish(fig, ax, title, xlabel, ylabel, out_path, legend_title=None):
    if _ANOMALY_ONLY:
        title = f"{title} (anomalies only)"
    ax.set_title(title)
    ax.set_xlabel(xlabel)
    ax.set_ylabel(ylabel)
    ax.grid(True, alpha=0.3)
    handles, _ = ax.get_legend_handles_labels()
    handles = list(handles) + list(getattr(ax, "_anomaly_handles", []))
    if handles:
        ax.legend(
            handles=handles,
            title=legend_title,
            loc="upper left",
            bbox_to_anchor=(1.01, 1),
            frameon=True,
        )
    fig.tight_layout()
    fig.savefig(out_path, dpi=150, bbox_inches="tight")
    plt.close(fig)
    return out_path


def _line_chart(
    df,
    x,
    y,
    series,
    title,
    xlabel,
    ylabel,
    out_path,
    legend_title=None,
    date_axis=True,
    marker=False,
    highlights=None,
    highlight_mode="time",
    series_map=None,
    highlight_point_x=None,
    highlight_region_label="High-load region",
):
    if df.empty:
        print(f"  skip {Path(out_path).name}: no data")
        return None
    if _ANOMALY_ONLY and series and highlights:
        names = set(df[series].astype(str))
        scopes = {
            str(finding.scope)
            for finding in highlights
            if str(finding.scope) in names
        }
        if scopes:
            df = df[df[series].astype(str).isin(scopes)].copy()
            if df.empty:
                print(
                    f"  skip {Path(out_path).name}: no anomaly labels"
                )
                return None
    if date_axis:
        df = _localise(df, x)
    fig, ax = plt.subplots(figsize=(16, 7))
    plot_kwargs = {"linewidth": 1.6}
    if marker:
        plot_kwargs.update(marker="o", markersize=4)
    if series:
        for name, group in df.groupby(series, sort=True):
            ax.plot(group[x], group[y], label=str(name), **plot_kwargs)
    else:
        ax.plot(df[x], df[y], label=ylabel, **plot_kwargs)
    if highlights:
        if highlight_mode == "time":
            _time_highlights(
                ax, df, x, y, series, highlights,
                date_axis=date_axis, series_map=series_map,
            )
        elif highlight_mode == "series":
            _series_highlights(
                ax, df, x, y, series, highlights,
                point_x=highlight_point_x,
            )
        elif highlight_mode == "high_x":
            _high_x_highlights(
                ax, df, x, y, highlights, highlight_region_label
            )
    if date_axis:
        ax.xaxis.set_major_formatter(mdates.DateFormatter("%H:%M:%S"))
        ax.tick_params(axis="x", rotation=45)
    return _finish(
        fig, ax, title, xlabel, ylabel, out_path, legend_title=legend_title
    )


def _scatter_chart(
    df, x, y, series, title, xlabel, ylabel, out_path,
    legend_title=None, highlights=None,
):
    if df.empty:
        print(f"  skip {Path(out_path).name}: no data")
        return None
    fig, ax = plt.subplots(figsize=(16, 7))
    for name, group in df.groupby(series, sort=True):
        ax.scatter(group[x], group[y], label=str(name), s=18, alpha=0.7)
    if highlights:
        _high_x_highlights(
            ax, df, x, y, highlights, "High request-rate region"
        )
    return _finish(
        fig, ax, title, xlabel, ylabel, out_path, legend_title=legend_title
    )


def _bar_chart(categories, values, title, xlabel, ylabel, out_path,
               highlights=None):
    fig, ax = plt.subplots(figsize=(16, 7))
    ax.bar([str(c) for c in categories], values, color="#1f77b4")
    if highlights:
        _category_highlights(ax, categories, highlights)
    ax.tick_params(axis="x", rotation=20)
    return _finish(fig, ax, title, xlabel, ylabel, out_path)


def _grouped_bar_chart(
    df, x, y, series, title, xlabel, ylabel, out_path,
    legend_title=None, bin_width=None, highlights=None,
):
    if df.empty:
        print(f"  skip {Path(out_path).name}: no data")
        return None
    pivot = df.pivot_table(
        index=x, columns=series, values=y, aggfunc="sum", fill_value=0
    )
    x_values = pivot.index.to_numpy()
    columns = list(pivot.columns)
    count = len(columns)
    if bin_width is None:
        unique = np.sort(np.unique(x_values))
        bin_width = float(np.min(np.diff(unique))) if len(unique) > 1 else 1.0
    bar_width = bin_width / max(count, 1)
    offsets = (np.arange(count) - (count - 1) / 2.0) * bar_width

    fig, ax = plt.subplots(figsize=(16, 7))
    containers = []
    for index, column in enumerate(columns):
        containers.append(
            ax.bar(
                x_values + offsets[index],
                pivot[column].to_numpy(),
                width=bar_width,
                label=str(column),
            )
        )
    if highlights:
        cuts = [item.x_cut for item in highlights if item.x_cut is not None]
        cutoff = float(min(cuts)) if cuts else 1500.0
        color = _severity_color(
            min(
                highlights,
                key=lambda item: SEVERITY_RANK.get(item.severity, 9),
            ).severity
        )
        for container in containers:
            for bar, bin_edge in zip(container, x_values):
                if float(bin_edge) >= cutoff:
                    bar.set_edgecolor(color)
                    bar.set_linewidth(2.0)
        _tail_highlights(ax, x_values, highlights, bin_width=bin_width)
    ax.tick_params(axis="x", rotation=45)
    return _finish(
        fig, ax, title, xlabel, ylabel, out_path, legend_title=legend_title
    )


def _versus_request_df(con, value_column: str, value_alias: str) -> pd.DataFrame:
    """JMeter's Response Time/Latency Vs Request aggregation.

    Samples are bucketed by *end* time into 1-second intervals. Every request
    in an interval is counted, then samples are grouped by that count and the
    median of the requested value is taken per success/failure series.
    """
    return _fetch(
        con,
        f"""
        WITH b AS (
            SELECT
                success,
                {value_column} AS value,
                (timestamp + elapsed)
                    - ((timestamp + elapsed) % {VERSUS_REQUEST_GRANULARITY_MS})
                    AS interval
            FROM jmeter_requests
        ),
        counts AS (
            SELECT interval, COUNT(*) AS requests_per_second
            FROM b
            GROUP BY interval
        ),
        joined AS (
            SELECT b.success, b.value, c.requests_per_second
            FROM b
            JOIN counts c USING (interval)
        )
        SELECT
            requests_per_second,
            CASE
                WHEN success IS TRUE THEN 'Successes'
                ELSE 'Failures'
            END AS result,
            MEDIAN(value) AS {value_alias}
        FROM joined
        GROUP BY requests_per_second, result
        ORDER BY requests_per_second, result
        """,
    )


# ---------------------------------------------------------------------------
# Charts (mirrors JMeter's content/js/graph.js titles)
# ---------------------------------------------------------------------------


def chart_response_time_over_time(con, out_dir, granularity, relation,
                                  highlights=None):
    bucket = _bucket_expr(granularity)
    df = _fetch(
        con,
        f"""
        SELECT EPOCH_MS(bucket_ms) AS time, label, AVG(elapsed) AS response_time_ms
        FROM (
            SELECT label, {bucket} AS bucket_ms, elapsed
            FROM {relation}
            WHERE elapsed IS NOT NULL
        )
        GROUP BY bucket_ms, label
        ORDER BY bucket_ms, label
        """,
    )
    return _line_chart(
        df, "time", "response_time_ms", "label",
        "Response Time Over Time", "Time", "Response time (ms)",
        Path(out_dir) / "response_time_over_time.png", "Transaction",
        date_axis=True, marker=True, highlights=highlights,
    )


def chart_response_time_percentiles_over_time(con, out_dir, granularity, relation,
                                               highlights=None):
    bucket = _bucket_expr(granularity)
    percentile_cases = ",\n                ".join(
        [
            _r6_case_sql("median", "c.h_median"),
            _r6_case_sql("p90", "c.h_p90"),
            _r6_case_sql("p95", "c.h_p95"),
            _r6_case_sql("p99", "c.h_p99"),
        ]
    )
    df = _fetch(
        con,
        f"""
        WITH ranked AS (
            SELECT
                bucket_ms,
                elapsed,
                ROW_NUMBER() OVER (PARTITION BY bucket_ms ORDER BY elapsed) AS rn,
                COUNT(*) OVER (PARTITION BY bucket_ms) AS n
            FROM (
                SELECT {bucket} AS bucket_ms, elapsed
                FROM jmeter_successful_requests
                WHERE elapsed IS NOT NULL
            )
        ),
        calc AS (
            SELECT
                bucket_ms,
                n,
                (n + 1) * 0.50 AS h_median,
                (n + 1) * 0.90 AS h_p90,
                (n + 1) * 0.95 AS h_p95,
                (n + 1) * 0.99 AS h_p99
            FROM ranked
            GROUP BY bucket_ms, n
        ),
        pct AS (
            SELECT
                c.bucket_ms,
                MIN(r.elapsed) AS min_ms,
                {percentile_cases},
                MAX(r.elapsed) AS max_ms
            FROM calc c
            JOIN ranked r ON r.bucket_ms = c.bucket_ms
            GROUP BY c.bucket_ms, c.n, c.h_median, c.h_p90, c.h_p95, c.h_p99
        )
        SELECT
            EPOCH_MS(bucket_ms) AS time,
            min_ms, median, p90, p95, p99, max_ms
        FROM pct
        ORDER BY bucket_ms
        """,
    )
    if df.empty:
        print("  skip response_time_percentiles_over_time.png: no data")
        return None
    long = df.melt(id_vars="time", var_name="percentile", value_name="response_time_ms")
    order = ["min_ms", "median", "p90", "p95", "p99", "max_ms"]
    long["percentile"] = pd.Categorical(long["percentile"], order, ordered=True)
    long = long.sort_values(["percentile", "time"])
    return _line_chart(
        long, "time", "response_time_ms", "percentile",
        "Response Time Percentiles Over Time (successful requests only)",
        "Time", "Response time (ms)",
        Path(out_dir) / "response_time_percentiles_over_time.png", "Percentile",
        highlights=highlights,
        series_map={"Response time (p95)": "p95", "Response time (p99)": "p99"},
    )


def chart_active_threads_over_time(con, out_dir, granularity, relation,
                                   highlights=None):
    bucket = _bucket_expr(granularity)
    df = _fetch(
        con,
        f"""
        SELECT EPOCH_MS(bucket_ms) AS time, thread_group, AVG(all_threads) AS threads
        FROM (
            SELECT
                {bucket} AS bucket_ms,
                COALESCE(regexp_replace(thread_name, '-[0-9]+$', ''), 'all') AS thread_group,
                all_threads
            FROM jmeter_samples
            WHERE all_threads IS NOT NULL
        )
        GROUP BY bucket_ms, thread_group
        ORDER BY bucket_ms, thread_group
        """,
    )
    return _line_chart(
        df, "time", "threads", "thread_group",
        "Active Threads Over Time", "Time", "Active threads",
        Path(out_dir) / "active_threads_over_time.png", "Thread group",
        highlights=highlights,
    )


def chart_bytes_throughput_over_time(con, out_dir, granularity, relation,
                                     highlights=None):
    bucket = _bucket_expr(granularity)
    seconds = granularity / 1000.0
    df = _fetch(
        con,
        f"""
        SELECT
            EPOCH_MS(bucket_ms) AS time,
            SUM(COALESCE(bytes, 0)) / {seconds} AS "Bytes received/s",
            SUM(COALESCE(sent_bytes, 0)) / {seconds} AS "Bytes sent/s"
        FROM (
            SELECT {bucket} AS bucket_ms, bytes, sent_bytes
            FROM jmeter_requests
        )
        GROUP BY bucket_ms
        ORDER BY bucket_ms
        """,
    )
    if df.empty:
        print("  skip bytes_throughput_over_time.png: no data")
        return None
    long = df.melt(id_vars="time", var_name="series", value_name="bytes_per_sec")
    return _line_chart(
        long, "time", "bytes_per_sec", "series",
        "Bytes Throughput Over Time", "Time", "Bytes per second",
        Path(out_dir) / "bytes_throughput_over_time.png", "Series",
        highlights=highlights,
        series_map={
            "Bytes received/s": "Bytes received/s",
            "Bytes sent/s": "Bytes sent/s",
        },
    )


def chart_latencies_over_time(con, out_dir, granularity, relation,
                              highlights=None):
    bucket = _bucket_expr(granularity)
    df = _fetch(
        con,
        f"""
        SELECT EPOCH_MS(bucket_ms) AS time, label, AVG(latency) AS latency_ms
        FROM (
            SELECT label, {bucket} AS bucket_ms, latency
            FROM {relation}
            WHERE latency IS NOT NULL
        )
        GROUP BY bucket_ms, label
        ORDER BY bucket_ms, label
        """,
    )
    return _line_chart(
        df, "time", "latency_ms", "label",
        "Latencies Over Time", "Time", "Latency (ms)",
        Path(out_dir) / "latencies_over_time.png", "Transaction", marker=True,
        highlights=highlights,
    )


def chart_connect_time_over_time(con, out_dir, granularity, relation,
                                 highlights=None):
    bucket = _bucket_expr(granularity)
    df = _fetch(
        con,
        f"""
        SELECT EPOCH_MS(bucket_ms) AS time, label, AVG(connect) AS connect_ms
        FROM (
            SELECT label, {bucket} AS bucket_ms, connect
            FROM {relation}
            WHERE connect IS NOT NULL
        )
        GROUP BY bucket_ms, label
        ORDER BY bucket_ms, label
        """,
    )
    return _line_chart(
        df, "time", "connect_ms", "label",
        "Connect Time Over Time", "Time", "Connect time (ms)",
        Path(out_dir) / "connect_time_over_time.png", "Transaction", marker=True,
        highlights=highlights,
    )


def chart_hits_per_second(con, out_dir, granularity, relation, highlights=None):
    bucket = _bucket_expr(granularity)
    seconds = granularity / 1000.0
    df = _fetch(
        con,
        f"""
        SELECT EPOCH_MS(bucket_ms) AS time, COUNT(*) / {seconds} AS hits_per_second
        FROM (SELECT {bucket} AS bucket_ms FROM jmeter_requests)
        GROUP BY bucket_ms
        ORDER BY bucket_ms
        """,
    )
    return _line_chart(
        df, "time", "hits_per_second", None,
        "Hits Per Second", "Time", "Hits per second",
        Path(out_dir) / "hits_per_second.png", marker=True,
        highlights=highlights,
    )


def chart_codes_per_second(con, out_dir, granularity, relation, highlights=None):
    bucket = _bucket_expr(granularity)
    seconds = granularity / 1000.0
    df = _fetch(
        con,
        f"""
        SELECT
            EPOCH_MS(bucket_ms) AS time,
            COALESCE(response_code, 'unknown') AS response_code,
            COUNT(*) / {seconds} AS per_second
        FROM (
            SELECT {bucket} AS bucket_ms, response_code
            FROM jmeter_requests
        )
        GROUP BY bucket_ms, response_code
        ORDER BY bucket_ms, response_code
        """,
    )
    return _line_chart(
        df, "time", "per_second", "response_code",
        "Codes Per Second", "Time", "Responses per second",
        Path(out_dir) / "codes_per_second.png", "Response code",
        highlights=highlights,
    )


def chart_transactions_per_second(con, out_dir, granularity, relation,
                                   highlights=None):
    bucket = _bucket_expr(granularity)
    seconds = granularity / 1000.0
    df = _fetch(
        con,
        f"""
        SELECT EPOCH_MS(bucket_ms) AS time, label, COUNT(*) / {seconds} AS tps
        FROM (
            SELECT label, {bucket} AS bucket_ms
            FROM {relation}
        )
        GROUP BY bucket_ms, label
        ORDER BY bucket_ms, label
        """,
    )
    return _line_chart(
        df, "time", "tps", "label",
        "Transactions Per Second", "Time", "Transactions per second",
        Path(out_dir) / "transactions_per_second.png", "Transaction",
        highlights=highlights,
    )


def chart_total_tps(con, out_dir, granularity, relation, highlights=None):
    bucket = _bucket_expr(granularity)
    seconds = granularity / 1000.0
    df = _fetch(
        con,
        f"""
        SELECT
            EPOCH_MS(bucket_ms) AS time,
            SUM(CASE WHEN success IS TRUE THEN 1 ELSE 0 END) / {seconds} AS "Success",
            SUM(CASE WHEN success IS FALSE THEN 1 ELSE 0 END) / {seconds} AS "Failure"
        FROM (
            SELECT {bucket} AS bucket_ms, success
            FROM jmeter_samples
        )
        GROUP BY bucket_ms
        ORDER BY bucket_ms
        """,
    )
    if df.empty:
        print("  skip total_transactions_per_second.png: no data")
        return None
    long = df.melt(id_vars="time", var_name="series", value_name="tps")
    return _line_chart(
        long, "time", "tps", "series",
        "Total Transactions Per Second", "Time", "Transactions per second",
        Path(out_dir) / "total_transactions_per_second.png", "Result",
        highlights=highlights,
        series_map={"Failures/s": "Failure"},
    )


def chart_response_time_percentiles(con, out_dir, granularity, relation,
                                    highlights=None):
    raw = con.execute(
        f"SELECT label, elapsed FROM {relation} WHERE elapsed IS NOT NULL"
    ).df()
    if raw.empty:
        print("  skip response_time_percentiles.png: no data")
        return None
    percentiles = list(range(101))
    frames = []
    for label, group in raw.groupby("label", sort=True):
        frames.append(
            pd.DataFrame(
                {
                    "label": label,
                    "percentile": percentiles,
                    "response_time_ms": _r6_curve(
                        group["elapsed"].to_numpy(), percentiles
                    ),
                }
            )
        )
    df = pd.concat(frames, ignore_index=True)
    return _line_chart(
        df, "percentile", "response_time_ms", "label",
        "Response Time Percentiles", "Percentile", "Response time (ms)",
        Path(out_dir) / "response_time_percentiles.png", "Transaction",
        date_axis=False, highlights=highlights,
        highlight_mode="series", highlight_point_x=95,
    )


def chart_response_time_distribution(con, out_dir, granularity, relation,
                                      highlights=None):
    df = _fetch(
        con,
        f"""
        SELECT label, FLOOR(elapsed / 100.0) * 100 AS bin_ms, COUNT(*) AS count
        FROM {relation}
        WHERE elapsed IS NOT NULL
        GROUP BY label, bin_ms
        ORDER BY label, bin_ms
        """,
    )
    return _grouped_bar_chart(
        df, "bin_ms", "count", "label",
        "Response Time Distribution", "Response times in ms",
        "Number of responses",
        Path(out_dir) / "response_time_distribution.png", "Transaction",
        bin_width=100, highlights=highlights,
    )


def chart_time_vs_threads(con, out_dir, granularity, relation,
                          highlights=None):
    df = _fetch(
        con,
        f"""
        SELECT label, all_threads, AVG(elapsed) AS average_response_time_ms
        FROM {relation}
        WHERE all_threads IS NOT NULL AND elapsed IS NOT NULL
        GROUP BY label, all_threads
        ORDER BY label, all_threads
        """,
    )
    return _line_chart(
        df, "all_threads", "average_response_time_ms", "label",
        "Time VS Threads", "Number of active threads",
        "Average response times in ms",
        Path(out_dir) / "time_vs_threads.png", "Transaction",
        date_axis=False, marker=True, highlights=highlights,
        highlight_mode="high_x", highlight_region_label="High-thread region",
    )


def chart_response_time_vs_request(con, out_dir, granularity, relation,
                                    highlights=None):
    df = _versus_request_df(con, "elapsed", "median_response_time_ms")
    return _scatter_chart(
        df, "requests_per_second", "median_response_time_ms", "result",
        "Response Time Vs Request", "Global number of requests per second",
        "Median Response Time in ms",
        Path(out_dir) / "response_time_vs_request.png", "Result",
        highlights=highlights,
    )


def chart_latencies_vs_request(con, out_dir, granularity, relation,
                                highlights=None):
    df = _versus_request_df(con, "latency", "median_latency_ms")
    return _scatter_chart(
        df, "requests_per_second", "median_latency_ms", "result",
        "Latencies Vs Request", "Global number of requests per second",
        "Median Latency in ms",
        Path(out_dir) / "latencies_vs_request.png", "Result",
        highlights=highlights,
    )


def chart_synthetic_distribution(con, out_dir, granularity, relation,
                                  highlights=None):
    if con.execute("SELECT COUNT(*) FROM jmeter_requests").fetchone()[0] == 0:
        print("  skip synthetic_response_times_distribution.png: no data")
        return None
    df = _fetch(
        con,
        """
        SELECT
            COALESCE(SUM(CASE WHEN elapsed <= 500 THEN 1 ELSE 0 END), 0) AS "<= 500 ms",
            COALESCE(SUM(CASE WHEN elapsed > 500 AND elapsed <= 1500 THEN 1 ELSE 0 END), 0) AS "500-1500 ms",
            COALESCE(SUM(CASE WHEN elapsed > 1500 THEN 1 ELSE 0 END), 0) AS "> 1500 ms",
            COALESCE(SUM(CASE WHEN success IS FALSE THEN 1 ELSE 0 END), 0) AS "Errors"
        FROM jmeter_requests
        """,
    )
    if df.empty:
        print("  skip synthetic_response_times_distribution.png: no data")
        return None
    row = df.iloc[0]
    return _bar_chart(
        row.index.tolist(), row.tolist(),
        "Synthetic Response Times Distribution", "Response time range", "Requests",
        Path(out_dir) / "synthetic_response_times_distribution.png",
        highlights=highlights,
    )


CHART_BUILDERS = [
    ("response_time_over_time", "Response Time Over Time", chart_response_time_over_time),
    ("response_time_percentiles_over_time", "Response Time Percentiles Over Time", chart_response_time_percentiles_over_time),
    ("active_threads_over_time", "Active Threads", chart_active_threads_over_time),
    ("bytes_throughput_over_time", "Bytes Throughput", chart_bytes_throughput_over_time),
    ("latencies_over_time", "Latencies", chart_latencies_over_time),
    ("connect_time_over_time", "Connect Time", chart_connect_time_over_time),
    ("hits_per_second", "Hits Per Second", chart_hits_per_second),
    ("codes_per_second", "Codes Per Second", chart_codes_per_second),
    ("transactions_per_second", "Transactions Per Second", chart_transactions_per_second),
    ("total_transactions_per_second", "Total Transactions Per Second", chart_total_tps),
    ("response_time_percentiles", "Response Time Percentiles", chart_response_time_percentiles),
    ("response_time_distribution", "Response Time Distribution", chart_response_time_distribution),
    ("time_vs_threads", "Time VS Threads", chart_time_vs_threads),
    ("response_time_vs_request", "Response Time Vs Request", chart_response_time_vs_request),
    ("latencies_vs_request", "Latencies Vs Request", chart_latencies_vs_request),
    ("synthetic_response_times_distribution", "Synthetic Response Times Distribution", chart_synthetic_distribution),
]


def generate_charts(con, out_dir, granularity=DEFAULT_GRANULARITY_MS,
                    include_sub_samples: bool = False, highlights=None,
                    anomaly_only: bool = False):
    """Render charts from DuckDB findings.

    ``highlights`` is an optional mapping of chart title -> list[Finding].
    With ``anomaly_only``, charts with no findings are skipped and per-label
    charts keep only labels that have findings.
    """
    global _ANOMALY_ONLY
    previous_anomaly_only = _ANOMALY_ONLY
    _ANOMALY_ONLY = bool(anomaly_only)
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    relation = "jmeter_samples" if include_sub_samples else "jmeter_transactions"
    produced = []
    charts_start = time.perf_counter()
    try:
        for name, title, builder in CHART_BUILDERS:
            chart_highlights = (highlights or {}).get(title, [])
            if anomaly_only and not chart_highlights:
                print(f"  skip {name}: no anomalies")
                continue
            chart_start = time.perf_counter()
            try:
                path = builder(
                    con, out_dir, granularity, relation,
                    highlights=chart_highlights,
                )
                if path:
                    produced.append(path)
                    print(f"  wrote {path}")
            except Exception as exc:  # one bad chart must not abort all
                print(f"  FAILED {name}: {exc}", file=sys.stderr)
            finally:
                CHART_TIMINGS.append(
                    (title, time.perf_counter() - chart_start)
                )
        TIMINGS.append(
            ("Charts: total", time.perf_counter() - charts_start)
        )
        return produced
    finally:
        _ANOMALY_ONLY = previous_anomaly_only


# ---------------------------------------------------------------------------
# Markdown anomaly report
# ---------------------------------------------------------------------------


@dataclass
class Finding:
    """One degradation signal. Facts only: no causal interpretation."""

    severity: str
    chart: str
    metric: str
    scope: str
    start_ms: float
    end_ms: float
    observed: float
    baseline: float
    change_pct: float | None
    samples: int
    z: float
    direction: str
    detail: str
    unit: str = ""
    x_cut: float | None = None


@dataclass
class JmxConfig:
    """Load-shaping context read from a JMeter .jmx test plan."""

    path: str
    test_plan: str = ""
    thread_groups: list[dict] = field(default_factory=list)
    throughput_timers: list[dict] = field(default_factory=list)
    constant_timers: list[dict] = field(default_factory=list)
    timers: list[dict] = field(default_factory=list)
    targets: list[dict] = field(default_factory=list)
    transaction_controllers: list[str] = field(default_factory=list)
    error: str | None = None


@dataclass
class ReportData:
    generated: datetime
    source: str
    timestamp_scaling: str
    start_ms: float | None
    end_ms: float | None
    rows: int
    controllers: int
    requests: int
    failures: int
    duration_s: float
    granularity_ms: int
    sample_rows: int
    bucket_count: int
    label_count: int
    scope_description: str
    jmx: JmxConfig | None
    optional_missing: list[str]
    null_elapsed: int
    error_codes: list[tuple[str, int]]
    stats: pd.DataFrame
    series: dict[str, pd.DataFrame]
    request_buckets: pd.DataFrame
    versus: pd.DataFrame
    time_vs_threads: pd.DataFrame
    distribution: pd.DataFrame
    shift: pd.DataFrame


def _num(value, digits: int = 2) -> str:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return "n/a"
    if not np.isfinite(number):
        return "n/a"
    return f"{number:,.{digits}f}"


def _signed_pct(value) -> str:
    if value is None:
        return "n/a"
    try:
        number = float(value)
    except (TypeError, ValueError):
        return "n/a"
    if not np.isfinite(number):
        return "n/a"
    return f"{number:+.1f}%"


def _fmt_time(ms, with_date: bool = False) -> str:
    if ms is None:
        return "n/a"
    try:
        value = float(ms)
    except (TypeError, ValueError):
        return "n/a"
    if not np.isfinite(value):
        return "n/a"
    moment = datetime.fromtimestamp(value / 1000.0, LOCAL_TZ)
    return moment.strftime("%Y-%m-%d %H:%M:%S" if with_date else "%H:%M:%S")


def _md_cell(value) -> str:
    text = "n/a" if value is None else str(value)
    return text.replace("|", "\\|").replace("\n", " ").strip()


def _md_table(headers, rows) -> str:
    if not rows:
        return "_No rows._"
    lines = [
        "| " + " | ".join(_md_cell(h) for h in headers) + " |",
        "|" + "|".join(["---"] * len(headers)) + "|",
    ]
    for row in rows:
        lines.append("| " + " | ".join(_md_cell(c) for c in row) + " |")
    return "\n".join(lines)


def _empty_series() -> pd.DataFrame:
    return pd.DataFrame(columns=["bucket_ms", "scope", "value", "n"])


def _series_frame(bucket_ms, values, scope, n_values=None) -> pd.DataFrame:
    frame = pd.DataFrame(
        {
            "bucket_ms": list(bucket_ms),
            "scope": scope,
            "value": list(values),
            "n": list(n_values) if n_values is not None else 1,
        }
    )
    return frame.dropna(subset=["value"]).reset_index(drop=True)


def _sum_series(frame, value_col, scale=1.0, scope="All") -> pd.DataFrame:
    if frame is None or frame.empty:
        return _empty_series()
    grouped = frame.groupby("bucket_ms")
    values = grouped[value_col].sum() * scale
    counts = grouped["n"].sum()
    return _series_frame(values.index, values.to_numpy(), scope, counts.to_numpy())


def _weighted_series(frame, value_col, scale=1.0, scope="All") -> pd.DataFrame:
    if frame is None or frame.empty:
        return _empty_series()
    frame = frame.dropna(subset=[value_col])
    if frame.empty:
        return _empty_series()
    numerator = (frame[value_col] * frame["n"]).groupby(frame["bucket_ms"]).sum()
    denominator = frame.groupby("bucket_ms")["n"].sum()
    values = (numerator / denominator) * scale
    return _series_frame(values.index, values.to_numpy(), scope, denominator.to_numpy())


def _label_series(frame, value_col, scale=1.0) -> pd.DataFrame:
    if frame is None or frame.empty:
        return _empty_series()
    out = pd.DataFrame(
        {
            "bucket_ms": frame["bucket_ms"].to_numpy(),
            "scope": frame["label"].to_numpy(),
            "value": pd.to_numeric(frame[value_col], errors="coerce").to_numpy()
            * scale,
            "n": pd.to_numeric(frame["n"], errors="coerce").to_numpy(),
        }
    )
    return out.dropna(subset=["value"]).reset_index(drop=True)


def _sampled_source(relation: str, sample_rows: int) -> str:
    """DuckDB reservoir downsampling. seed keeps reports reproducible."""
    if sample_rows and sample_rows > 0:
        return (
            f"(SELECT * FROM {relation} USING SAMPLE "
            f"reservoir({int(sample_rows)} ROWS) REPEATABLE ({REPORT_SEED}))"
        )
    return relation


def _jmx_tag(element) -> str:
    return element.tag.rsplit("}", 1)[-1]


def _jmx_props(element) -> dict:
    return {
        child.get("name"): (child.text or "").strip()
        for child in element
        if child.get("name")
    }


def _jmx_humanize(value: str) -> str:
    text = str(value).rsplit(".", 1)[-1].replace("_", " ")
    return re.sub(r"(?<!^)(?=[A-Z])", " ", text).strip()


def _jmx_enabled(element) -> bool:
    return (element.get("enabled", "true") or "true").lower() != "false"


def _jmx_schedule_rows(element, width: int) -> list[list[float]]:
    """Read nested collectionProp schedule rows (plugin thread/timer format)."""
    best = []
    for collection in element.iter():
        if _jmx_tag(collection) != "collectionProp":
            continue
        rows = []
        for child in collection:
            if _jmx_tag(child) != "collectionProp":
                continue
            values = []
            for prop in child:
                text = (prop.text or "").strip()
                if not text:
                    continue
                try:
                    values.append(float(text))
                except ValueError:
                    continue
            if len(values) >= width:
                rows.append(values[:width])
        if len(rows) > len(best):
            best = rows
    return best


def _jmx_loops(element) -> str:
    controller = next(
        (
            item
            for item in element.iter()
            if item.get("name") == "ThreadGroup.main_controller"
        ),
        None,
    )
    if controller is None:
        return ""
    loops = next(
        (
            (item.text or "").strip()
            for item in controller.iter()
            if item.get("name") == "LoopController.loops"
        ),
        "",
    )
    forever = next(
        (
            (item.text or "").strip().lower()
            for item in controller.iter()
            if item.get("name") == "LoopController.continue_forever"
        ),
        "false",
    )
    if forever == "true" or loops == "-1":
        return "forever"
    return loops


def _jmx_number(value, digits: int = 0) -> str:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return str(value) if value not in (None, "") else "-"
    if abs(number - round(number)) < 1e-9:
        return f"{int(round(number)):,}"
    return f"{number:,.{digits}f}" if digits else f"{number:,.2f}"


def _jmx_add_timer(bucket, name, kind, delay, spread) -> None:
    key = (name, kind, delay, spread)
    for item in bucket:
        if (item["name"], item["type"], item["delay"], item["range"]) == key:
            item["count"] += 1
            return
    bucket.append(
        {
            "name": name,
            "type": kind,
            "delay": delay,
            "range": spread,
            "count": 1,
        }
    )


def _resolve_jmx(jmx_path, jtl_path):
    """Explicit --jmx wins; otherwise look next to the JTL."""
    if jmx_path:
        path = Path(jmx_path)
        if not path.exists():
            raise FileNotFoundError(f"JMX input not found: {path}")
        return path
    if not jtl_path:
        return None
    source = Path(jtl_path)
    if source.is_file():
        candidate = source.with_suffix(".jmx")
        return candidate if candidate.exists() else None
    if source.is_dir():
        candidates = sorted(source.glob("*.jmx"))
        if len(candidates) == 1:
            return candidates[0]
    return None


def parse_jmx(jmx_path) -> JmxConfig:
    """Extract load-shaping JMX elements relevant to the charts.

    Only XML is read; scripts and assertions are ignored. Parse failures are
    recorded on the config instead of aborting the report.
    """
    path = Path(jmx_path)
    config = JmxConfig(path=path.name)
    try:
        root = ET.parse(str(path)).getroot()
    except Exception as exc:  # malformed or unreadable JMX
        config.error = str(exc)
        return config

    plan = next(
        (item for item in root.iter() if _jmx_tag(item) == "TestPlan"),
        None,
    )
    if plan is not None:
        config.test_plan = plan.get("testname", "") or ""

    targets_seen = set()
    controllers_seen = set()
    for element in root.iter():
        if not _jmx_enabled(element):
            continue
        tag = _jmx_tag(element)
        cls = element.get("testclass", "") or tag
        name = element.get("testname", "") or cls
        props = _jmx_props(element)

        domain = props.get("HTTPSampler.domain", "")
        if domain:
            protocol = props.get("HTTPSampler.protocol", "") or "http"
            port = props.get("HTTPSampler.port", "") or ""
            key = (protocol, domain, port)
            if key not in targets_seen:
                targets_seen.add(key)
                config.targets.append(
                    {"protocol": protocol, "host": domain, "port": port}
                )

        if cls == "TransactionController" or tag == "TransactionController":
            if name not in controllers_seen:
                controllers_seen.add(name)
                config.transaction_controllers.append(name)
            continue

        if "UltimateThreadGroup" in cls:
            rows = _jmx_schedule_rows(element, 5)
            schedule = [
                {
                    "start_threads": row[0],
                    "initial_delay": row[1],
                    "startup": row[2],
                    "hold": row[3],
                    "shutdown": row[4],
                }
                for row in rows
            ]
            config.thread_groups.append(
                {
                    "name": name,
                    "type": "Ultimate Thread Group",
                    "threads": max(
                        (row["start_threads"] for row in schedule), default=""
                    ),
                    "ramp_up": "",
                    "duration": max(
                        (
                            row["initial_delay"]
                            + row["startup"]
                            + row["hold"]
                            + row["shutdown"]
                            for row in schedule
                        ),
                        default="",
                    ),
                    "delay": "",
                    "loops": "",
                    "notes": "Schedule below" if schedule else "No schedule rows",
                    "schedule": schedule,
                }
            )
        elif "ConcurrencyThreadGroup" in cls:
            config.thread_groups.append(
                {
                    "name": name,
                    "type": "Concurrency Thread Group",
                    "threads": props.get("TargetLevel", "")
                    or props.get("ThreadGroup.num_threads", ""),
                    "ramp_up": props.get("RampUp", "")
                    or props.get("ThreadGroup.ramp_time", ""),
                    "duration": props.get("Hold", "")
                    or props.get("ThreadGroup.duration", ""),
                    "delay": "",
                    "loops": "",
                    "notes": (
                        f"Steps: {props.get('Steps')}"
                        if props.get("Steps")
                        else ""
                    ),
                    "schedule": [],
                }
            )
        elif "SteppingThreadGroup" in cls:
            config.thread_groups.append(
                {
                    "name": name,
                    "type": "Stepping Thread Group",
                    "threads": props.get("ThreadGroup.num_threads", "")
                    or props.get("ThreadGroup.threads", ""),
                    "ramp_up": props.get("ThreadGroup.ramp_time", ""),
                    "duration": props.get("ThreadGroup.hold", "")
                    or props.get("ThreadGroup.duration", ""),
                    "delay": "",
                    "loops": "",
                    "notes": (
                        f"Steps: {props.get('ThreadGroup.steps')}"
                        if props.get("ThreadGroup.steps")
                        else ""
                    ),
                    "schedule": [],
                }
            )
        elif cls == "ThreadGroup" or tag == "ThreadGroup":
            scheduler = (
                props.get("ThreadGroup.scheduler", "") or ""
            ).lower() == "true"
            config.thread_groups.append(
                {
                    "name": name,
                    "type": "Thread Group",
                    "threads": props.get("ThreadGroup.num_threads", ""),
                    "ramp_up": props.get("ThreadGroup.ramp_time", ""),
                    "duration": props.get("ThreadGroup.duration", "")
                    if scheduler
                    else "",
                    "delay": props.get("ThreadGroup.delay", "") or "0",
                    "loops": _jmx_loops(element),
                    "notes": "" if scheduler else "Scheduler off",
                    "schedule": [],
                }
            )
        elif "ThreadGroup" in cls:
            config.thread_groups.append(
                {
                    "name": name,
                    "type": _jmx_humanize(cls),
                    "threads": next(
                        (
                            value
                            for key, value in props.items()
                            if "num_threads" in key
                            or key.endswith("Threads")
                            or key == "TargetLevel"
                        ),
                        "",
                    ),
                    "ramp_up": next(
                        (
                            value
                            for key, value in props.items()
                            if "ramp" in key.lower()
                        ),
                        "",
                    ),
                    "duration": next(
                        (
                            value
                            for key, value in props.items()
                            if "duration" in key.lower()
                            or "hold" in key.lower()
                        ),
                        "",
                    ),
                    "delay": "",
                    "loops": "",
                    "notes": "Custom thread group",
                    "schedule": [],
                }
            )

        if (
            "ThroughputShapingTimer" in cls
            or "VariableThroughputTimer" in cls
        ):
            rows = _jmx_schedule_rows(element, 3)
            steps = [
                {
                    "start_rps": row[0],
                    "end_rps": row[1],
                    "duration": row[2],
                }
                for row in rows
            ]
            config.throughput_timers.append(
                {
                    "name": name,
                    "steps": steps,
                    "total_duration": sum(
                        step["duration"] for step in steps
                    ),
                    "peak_rps": max(
                        (step["end_rps"] for step in steps), default=""
                    ),
                }
            )
        elif "ConstantThroughputTimer" in cls:
            config.constant_timers.append(
                {
                    "name": name,
                    "target": props.get("throughput", "")
                    or props.get("ConstantThroughputTimer.throughput", ""),
                    "mode": props.get("calcMode", "")
                    or props.get("ConstantThroughputTimer.calcMode", ""),
                }
            )
        elif cls == "TestAction" or tag == "TestAction":
            action = props.get("ActionProcessor.action", "")
            duration = props.get("ActionProcessor.duration", "")
            action_name = {
                "0": "Stop",
                "1": "Pause",
                "2": "Stop Now",
            }.get(action, f"Action {action}".strip())
            if duration:
                _jmx_add_timer(
                    config.timers,
                    name,
                    f"{action_name} (TestAction)",
                    f"{_jmx_number(duration, 0)} ms",
                    "",
                )
        elif (
            cls.endswith("Timer") or tag.endswith("Timer")
        ) and "Throughput" not in cls:
            delay = props.get("ConstantTimer.delay", "") or props.get(
                "Timer.delay", ""
            )
            spread = props.get("RandomTimer.range", "")
            _jmx_add_timer(
                config.timers,
                name,
                _jmx_humanize(cls),
                f"{_jmx_number(delay, 0)} ms" if delay else "",
                f"{_jmx_number(spread, 0)} ms" if spread else "",
            )

    return config


def _collect_report_data(con, granularity: int, include_sub_samples: bool,
                         sample_rows: int, stats_df=None,
                         jmx_path=None) -> ReportData:
    jmx = parse_jmx(jmx_path) if jmx_path else None
    bucket_expr = _bucket_expr(granularity)
    seconds = granularity / 1000.0

    rows = con.execute("SELECT COUNT(*) FROM jmeter_samples").fetchone()[0]
    effective_sample_rows = (
        0 if (sample_rows and rows and sample_rows >= rows) else sample_rows
    )
    controller_rows = con.execute(
        "SELECT COUNT(*) FROM jmeter_samples WHERE is_controller"
    ).fetchone()[0]
    has_controllers = controller_rows > 0
    null_elapsed = con.execute(
        "SELECT COUNT(*) FROM jmeter_samples WHERE elapsed IS NULL"
    ).fetchone()[0]

    bounds = con.execute(
        "SELECT MIN(timestamp), MAX(timestamp + elapsed) FROM jmeter_samples"
    ).fetchone()
    start_ms, end_ms = bounds
    duration_s = (
        (float(end_ms) - float(start_ms)) / 1000.0
        if start_ms is not None and end_ms is not None
        else 0.0
    )

    source, scaling = "n/a", "n/a"
    try:
        meta = con.execute(
            "SELECT source, timestamp_scaling FROM jmeter_metadata LIMIT 1"
        ).fetchone()
        if meta:
            source, scaling = meta
    except Exception:
        pass

    bucket_df = con.execute(
        f"""
        SELECT {bucket_expr} AS bucket_ms,
               label,
               is_controller,
               COUNT(*) AS n,
               COUNT(*) FILTER (WHERE success IS FALSE) AS errors,
               AVG(elapsed) AS avg_elapsed,
               AVG(latency) AS avg_latency,
               AVG(connect) AS avg_connect,
               SUM(COALESCE(bytes, 0)) AS rx_bytes,
               SUM(COALESCE(sent_bytes, 0)) AS tx_bytes,
               AVG(all_threads) AS avg_threads
        FROM jmeter_samples
        GROUP BY bucket_ms, label, is_controller
        ORDER BY bucket_ms, label
        """
    ).df()

    if has_controllers and not include_sub_samples:
        request_filter = "AND NOT is_controller"
        label_df = bucket_df[bucket_df["is_controller"] == True]  # noqa: E712
        request_df = bucket_df[bucket_df["is_controller"] == False]  # noqa: E712
    else:
        request_filter = ""
        label_df = bucket_df
        request_df = bucket_df

    percentile_cases = ",\n            ".join(
        [
            _r6_case_sql("p95", "c.h_p95"),
            _r6_case_sql("p99", "c.h_p99"),
        ]
    )
    percentile_df = con.execute(
        f"""
        WITH base AS (
            SELECT {bucket_expr} AS bucket_ms, elapsed
            FROM jmeter_samples
            WHERE elapsed IS NOT NULL AND success IS TRUE {request_filter}
        ),
        ranked AS (
            SELECT
                bucket_ms,
                elapsed,
                ROW_NUMBER() OVER (PARTITION BY bucket_ms ORDER BY elapsed) AS rn,
                COUNT(*) OVER (PARTITION BY bucket_ms) AS n
            FROM base
        ),
        calc AS (
            SELECT
                bucket_ms,
                n,
                (n + 1) * 0.95 AS h_p95,
                (n + 1) * 0.99 AS h_p99
            FROM ranked
            GROUP BY bucket_ms, n
        ),
        pct AS (
            SELECT
                c.bucket_ms,
                c.n,
                {percentile_cases}
            FROM calc c
            JOIN ranked r ON r.bucket_ms = c.bucket_ms
            GROUP BY c.bucket_ms, c.n, c.h_p95, c.h_p99
        )
        SELECT bucket_ms, p95, p99, n
        FROM pct
        ORDER BY bucket_ms
        """
    ).df()

    codes_df = con.execute(
        f"""
        SELECT {bucket_expr} AS bucket_ms,
               COALESCE(response_code, 'unknown') AS response_code,
               COUNT(*) AS n,
               COUNT(*) FILTER (WHERE success IS FALSE) AS errors
        FROM jmeter_samples
        WHERE 1 = 1 {request_filter}
        GROUP BY bucket_ms, response_code
        ORDER BY bucket_ms
        """
    ).df()

    versus_df = con.execute(
        f"""
        WITH b AS (
            SELECT (timestamp + elapsed)
                       - ((timestamp + elapsed) % {VERSUS_REQUEST_GRANULARITY_MS})
                       AS second_ms,
                   elapsed,
                   latency
            FROM jmeter_samples
            WHERE elapsed IS NOT NULL {request_filter}
        )
        SELECT second_ms,
               COUNT(*) AS requests,
               MEDIAN(elapsed) AS median_elapsed,
               MEDIAN(latency) AS median_latency
        FROM b
        GROUP BY second_ms
        ORDER BY second_ms
        """
    ).df()

    metric_filter = "AND is_controller" if has_controllers and not include_sub_samples else ""
    time_vs_threads_df = con.execute(
        f"""
        SELECT label,
               all_threads,
               AVG(elapsed) AS avg_elapsed,
               COUNT(*) AS n
        FROM jmeter_samples
        WHERE all_threads IS NOT NULL AND elapsed IS NOT NULL {metric_filter}
        GROUP BY label, all_threads
        ORDER BY label, all_threads
        """
    ).df()

    sampled = _sampled_source("jmeter_samples", effective_sample_rows)
    distribution_df = con.execute(
        f"""
        SELECT FLOOR(elapsed / 100.0) * 100 AS bin_ms, COUNT(*) AS n
        FROM {sampled} sampled
        WHERE elapsed IS NOT NULL {request_filter}
        GROUP BY bin_ms
        ORDER BY bin_ms
        """
    ).df()

    shift_df = con.execute(
        f"""
        WITH selected AS (
            SELECT timestamp, elapsed
            FROM {sampled} sampled
            WHERE elapsed IS NOT NULL {request_filter}
        ),
        bounds AS (
            SELECT MIN(timestamp) AS lo, MAX(timestamp) AS hi
            FROM jmeter_samples
        )
        SELECT CASE
                   WHEN selected.timestamp < (bounds.lo + bounds.hi) / 2.0
                   THEN 'first half'
                   ELSE 'second half'
               END AS half,
               COUNT(*) AS n,
               quantile_cont(elapsed, 0.50) AS median_ms,
               COUNT(*) FILTER (WHERE elapsed > 1500) AS slow
        FROM selected, bounds
        GROUP BY half
        ORDER BY half
        """
    ).df()

    error_codes = con.execute(
        """
        SELECT COALESCE(response_code, 'unknown') AS code, COUNT(*) AS n
        FROM jmeter_samples
        WHERE success IS FALSE
        GROUP BY code
        ORDER BY n DESC
        LIMIT 5
        """
    ).fetchall()

    optional_missing = []
    for column in OPTIONAL_COLUMNS:
        present = con.execute(
            f"SELECT COUNT({column}) FROM jmeter_samples"
        ).fetchone()[0]
        if present == 0:
            optional_missing.append(column)

    if stats_df is None:
        stats_df = _statistics_frame(con, include_sub_samples=include_sub_samples)

    pct_scope = (
        "Successful samples" if include_sub_samples else "Successful requests"
    )
    series = {
        "Response time (avg)": _label_series(label_df, "avg_elapsed"),
        "Response time (p95)": _series_frame(
            percentile_df["bucket_ms"], percentile_df["p95"],
            pct_scope, percentile_df["n"],
        ),
        "Response time (p99)": _series_frame(
            percentile_df["bucket_ms"], percentile_df["p99"],
            pct_scope, percentile_df["n"],
        ),
        "Latency (avg)": _label_series(label_df, "avg_latency"),
        "Connect time (avg)": _label_series(label_df, "avg_connect"),
        "Hits/s": _sum_series(
            request_df, "n", scale=1.0 / seconds, scope="Request samples"
        ),
        "Bytes received/s": _sum_series(
            request_df, "rx_bytes", scale=1.0 / seconds,
            scope="Request samples",
        ),
        "Bytes sent/s": _sum_series(
            request_df, "tx_bytes", scale=1.0 / seconds,
            scope="Request samples",
        ),
        "Active threads": _weighted_series(
            bucket_df, "avg_threads", scope="All samples"
        ),
        "Transactions/s": _label_series(label_df, "n", scale=1.0 / seconds),
        # JMeter's Total TPS chart counts every sample row, not only controllers.
        "Total TPS": _sum_series(
            bucket_df, "n", scale=1.0 / seconds, scope="All samples"
        ),
        "Failures/s": _sum_series(
            bucket_df, "errors", scale=1.0 / seconds, scope="All samples"
        ),
        "Errors/s": _sum_series(
            request_df, "errors", scale=1.0 / seconds, scope="Request samples"
        ),
    }

    request_buckets = (
        request_df.groupby("bucket_ms", as_index=False)
        .agg(n=("n", "sum"), errors=("errors", "sum"))
        if not request_df.empty
        else pd.DataFrame(columns=["bucket_ms", "n", "errors"])
    )

    controllers = int(bucket_df.loc[bucket_df["is_controller"], "n"].sum())
    failures = int(bucket_df["errors"].sum())
    labels = label_df["label"].nunique() if not label_df.empty else 0
    if include_sub_samples:
        scope_description = "All labels"
    elif has_controllers:
        scope_description = "Transaction controllers"
    else:
        scope_description = "All labels (no controllers detected)"

    return ReportData(
        generated=datetime.now(LOCAL_TZ),
        source=source,
        timestamp_scaling=scaling,
        start_ms=float(start_ms) if start_ms is not None else None,
        end_ms=float(end_ms) if end_ms is not None else None,
        rows=int(rows),
        controllers=controllers,
        requests=int(rows) - controllers,
        failures=failures,
        duration_s=duration_s,
        granularity_ms=granularity,
        sample_rows=sample_rows,
        bucket_count=int(bucket_df["bucket_ms"].nunique()) if not bucket_df.empty else 0,
        label_count=int(labels),
        scope_description=scope_description,
        jmx=jmx,
        optional_missing=optional_missing,
        null_elapsed=int(null_elapsed),
        error_codes=[(str(code), int(count)) for code, count in error_codes],
        stats=stats_df,
        series=series,
        request_buckets=request_buckets,
        versus=versus_df,
        time_vs_threads=time_vs_threads_df,
        distribution=distribution_df,
        shift=shift_df,
    )


def _robust_stats(values):
    """Median and a MAD-based scale, with IQR/std fallbacks."""
    array = np.asarray(values, dtype=float)
    array = array[np.isfinite(array)]
    if array.size == 0:
        return 0.0, 0.0
    median = float(np.median(array))
    mad = float(np.median(np.abs(array - median)))
    scale = 1.4826 * mad
    if scale <= 1e-12:
        q75, q25 = np.percentile(array, [75, 25])
        scale = float(q75 - q25) / 1.349
    if scale <= 1e-12:
        scale = float(np.std(array))
    return median, max(scale, 0.0)


def _windows(indices, gap: int = 1):
    """Merge consecutive bucket indices into windows."""
    groups = []
    for index in indices:
        if groups and index - groups[-1][-1] <= gap:
            groups[-1].append(index)
        else:
            groups.append([index])
    return groups


def _change_severity(change_pct, z) -> str:
    magnitude = abs(change_pct) / 100.0 if change_pct is not None else 0.0
    if magnitude >= 0.75 or z >= 10:
        return "High"
    if magnitude >= 0.40 or z >= 6:
        return "Medium"
    return "Low"


def _detect_series(series, chart, metric, unit="", min_abs=0.0,
                   min_rel=ANOMALY_MIN_REL, spikes=True, dips=True,
                   ramp_guard=True):
    findings = []
    if series is None or series.empty:
        return findings
    for scope, group in series.groupby("scope", sort=False):
        group = group.sort_values("bucket_ms").reset_index(drop=True)
        if len(group) < 5 or float(group["n"].sum()) < 10:
            continue
        values = group["value"].to_numpy(dtype=float)
        first_bucket = float(group["bucket_ms"].iloc[0])
        last_bucket = float(group["bucket_ms"].iloc[-1])
        span = max(last_bucket - first_bucket, 1.0)
        guard_low = first_bucket + span * RAMP_GUARD_FRACTION
        guard_high = last_bucket - span * RAMP_GUARD_FRACTION
        middle = (group["bucket_ms"] >= guard_low) & (
            group["bucket_ms"] <= guard_high
        )
        baseline_values = values[middle.to_numpy()] if middle.sum() >= 3 else values
        baseline, scale = _robust_stats(baseline_values)
        if not np.isfinite(baseline):
            continue

        flagged = []
        for index, value in enumerate(values):
            change = value - baseline
            relative = (
                abs(change) / abs(baseline)
                if abs(baseline) > 1e-12
                else (float("inf") if abs(change) > 1e-12 else 0.0)
            )
            if abs(change) < min_abs or relative < min_rel:
                continue
            z = abs(change) / scale if scale > 1e-12 else float("inf")
            if z < ANOMALY_Z:
                continue
            bucket = float(group["bucket_ms"].iloc[index])
            # The first/last bucket is usually partial coverage; skip it.
            if len(group) > 4 and bucket in (first_bucket, last_bucket):
                continue
            if change < 0:
                if not dips:
                    continue
                if ramp_guard and not (guard_low <= bucket <= guard_high):
                    continue
            elif not spikes:
                continue
            flagged.append(index)

        for window in _windows(flagged):
            peak = max(window, key=lambda i: abs(values[i] - baseline))
            observed = float(values[peak])
            change = observed - baseline
            change_pct = (
                (change / baseline) * 100.0 if abs(baseline) > 1e-12 else None
            )
            z = abs(change) / scale if scale > 1e-12 else float("inf")
            direction = "spike" if change >= 0 else "dip"
            severity = _change_severity(change_pct, z)
            # A one-bucket spike is noisy evidence; keep High for very large moves.
            if (
                len(window) == 1
                and severity == "High"
                and abs(change_pct or 0.0) < 200.0
            ):
                severity = "Medium"
            findings.append(
                Finding(
                    severity=severity,
                    chart=chart,
                    metric=metric,
                    scope=str(scope),
                    start_ms=float(group["bucket_ms"].iloc[window[0]]),
                    end_ms=float(group["bucket_ms"].iloc[window[-1]]),
                    observed=observed,
                    baseline=baseline,
                    change_pct=change_pct,
                    samples=int(group["n"].iloc[window].sum()),
                    z=z,
                    direction=direction,
                    detail=(
                        f"{direction.capitalize()} vs robust baseline across "
                        f"{len(window)} bucket(s); robust z={z:.1f}."
                    ),
                    unit=unit,
                )
            )
    return findings


def _detect_trends(series, chart, metric, unit="", trend="both"):
    findings = []
    if series is None or series.empty:
        return findings
    for scope, group in series.groupby("scope", sort=False):
        group = group.sort_values("bucket_ms").reset_index(drop=True)
        if len(group) < 6:
            continue
        first_bucket = float(group["bucket_ms"].iloc[0])
        last_bucket = float(group["bucket_ms"].iloc[-1])
        span = max(last_bucket - first_bucket, 1.0)
        middle = group[
            (group["bucket_ms"] >= first_bucket + span * RAMP_GUARD_FRACTION)
            & (group["bucket_ms"] <= last_bucket - span * RAMP_GUARD_FRACTION)
        ]
        if len(middle) < 6:
            middle = group
        chunk = max(2, len(middle) // 3)
        early = float(np.median(middle["value"].iloc[:chunk]))
        late = float(np.median(middle["value"].iloc[-chunk:]))
        if abs(early) <= 1e-12:
            continue
        ratio = late / early
        if not (ratio >= 1.5 or ratio <= 0.667):
            continue
        if trend == "up" and ratio < 1.0:
            continue
        if trend == "down" and ratio > 1.0:
            continue
        direction = "increase" if ratio >= 1.0 else "decrease"
        severity = "High" if (ratio >= 2.0 or ratio <= 0.5) else "Medium"
        findings.append(
            Finding(
                severity=severity,
                chart=chart,
                metric=metric,
                scope=str(scope),
                start_ms=float(middle["bucket_ms"].iloc[0]),
                end_ms=float(middle["bucket_ms"].iloc[-1]),
                observed=late,
                baseline=early,
                change_pct=(ratio - 1.0) * 100.0,
                samples=int(middle["n"].sum()),
                z=0.0,
                direction=direction,
                detail=(
                    f"Sustained {direction}: first-third median {early:.2f} -> "
                    f"last-third median {late:.2f} ({ratio:.2f}x)."
                ),
                unit=unit,
            )
        )
    return findings


def _detect_errors(request_buckets, chart="Codes Per Second"):
    findings = []
    if request_buckets is None or request_buckets.empty:
        return findings
    frame = request_buckets.sort_values("bucket_ms").reset_index(drop=True)
    flagged = [
        index
        for index in range(len(frame))
        if frame["errors"].iloc[index] > 0 and frame["n"].iloc[index] >= 10
    ]
    for window in _windows(flagged):
        errors = int(frame["errors"].iloc[window].sum())
        samples = int(frame["n"].iloc[window].sum())
        rate = errors / samples if samples else 0.0
        severity = "High" if rate >= 0.02 else "Medium" if rate >= 0.005 else "Low"
        findings.append(
            Finding(
                severity=severity,
                chart=chart,
                metric="Failed requests",
                scope="All requests",
                start_ms=float(frame["bucket_ms"].iloc[window[0]]),
                end_ms=float(frame["bucket_ms"].iloc[window[-1]]),
                observed=errors,
                baseline=0.0,
                change_pct=None,
                samples=samples,
                z=0.0,
                direction="errors",
                detail=(
                    f"{errors} failed request(s), {rate:.2%} of {samples} "
                    "in window."
                ),
            )
        )
    return findings


def _detect_label_outliers(stats, start_ms, end_ms):
    findings = []
    if stats is None or stats.empty or "label" not in stats:
        return findings
    total = stats[stats["label"] == "TOTAL"]
    if total.empty:
        return findings
    try:
        total_p95 = float(total.iloc[0]["p95"])
    except (TypeError, ValueError):
        total_p95 = None
    for _, row in stats[stats["label"] != "TOTAL"].iterrows():
        try:
            samples = int(row["samples"])
            p95 = float(row["p95"])
            failures = int(row["failures"])
            error_pct = float(row["error_pct"])
        except (TypeError, ValueError):
            continue
        if samples < 30:
            continue
        if total_p95 and total_p95 > 0 and p95 / total_p95 >= 1.5:
            ratio = p95 / total_p95
            if ratio >= 2.0 and samples >= 100:
                severity = "High"
            elif ratio >= 2.0:
                severity = "Medium"
            else:
                severity = "Low"
            findings.append(
                Finding(
                    severity=severity,
                    chart="Response Time Percentiles",
                    metric="p95 vs TOTAL",
                    scope=str(row["label"]),
                    start_ms=start_ms,
                    end_ms=end_ms,
                    observed=p95,
                    baseline=total_p95,
                    change_pct=(ratio - 1.0) * 100.0,
                    samples=samples,
                    z=0.0,
                    direction="above",
                    detail=(
                        f"p95 is {ratio:.2f}x the TOTAL p95 "
                        f"({samples:,} samples)."
                    ),
                    unit=" ms",
                )
            )
        if failures >= 5 and error_pct >= 1.0:
            findings.append(
                Finding(
                    severity="High" if error_pct >= 5.0 else "Medium",
                    chart="Codes Per Second",
                    metric="Label error rate",
                    scope=str(row["label"]),
                    start_ms=start_ms,
                    end_ms=end_ms,
                    observed=error_pct,
                    baseline=0.0,
                    change_pct=None,
                    samples=samples,
                    z=0.0,
                    direction="errors",
                    detail=(
                        f"{failures} failure(s) in {samples:,} samples "
                        f"({error_pct:.2f}%)."
                    ),
                    unit="%",
                )
            )
    return findings


def _load_relation_rows(versus):
    """Low/high request-rate medians for the two versus-request charts."""
    if versus is None or versus.empty or len(versus) < 8:
        return []
    frame = versus[versus["requests"] > 0].dropna(subset=["requests"])
    if len(frame) < 8:
        return []
    low_cut = float(frame["requests"].quantile(0.25))
    high_cut = float(frame["requests"].quantile(0.75))
    low = frame[frame["requests"] <= low_cut]
    high = frame[frame["requests"] >= high_cut]
    if len(low) < 3 or len(high) < 3:
        return []
    rows = []
    for column, metric in (
        ("median_elapsed", "Median response time"),
        ("median_latency", "Median latency"),
    ):
        if column not in frame or frame[column].notna().sum() == 0:
            continue
        low_value = float(low[column].median())
        high_value = float(high[column].median())
        if low_value <= 0 or not np.isfinite(high_value):
            continue
        rows.append(
            {
                "metric": metric,
                "low": low_value,
                "high": high_value,
                "ratio": high_value / low_value,
                "low_cut": low_cut,
                "high_cut": high_cut,
                "samples": int(low["requests"].sum() + high["requests"].sum()),
                "start_ms": float(frame["second_ms"].min()),
                "end_ms": float(frame["second_ms"].max()),
            }
        )
    return rows


def _detect_load_relation(versus):
    findings = []
    for row in _load_relation_rows(versus):
        ratio = row["ratio"]
        if ratio < 1.5:
            continue
        chart = (
            "Latencies Vs Request"
            if "Latency" in row["metric"]
            else "Response Time Vs Request"
        )
        findings.append(
            Finding(
                severity=(
                    "High" if ratio >= 2.5 else "Medium" if ratio >= 1.75 else "Low"
                ),
                chart=chart,
                metric=row["metric"] + " vs request rate",
                scope="All requests",
                start_ms=row["start_ms"],
                end_ms=row["end_ms"],
                observed=row["high"],
                baseline=row["low"],
                change_pct=(ratio - 1.0) * 100.0,
                samples=row["samples"],
                z=0.0,
                direction="increase",
                detail=(
                    f"Median at high request rate is {ratio:.2f}x the "
                    f"low-rate median (high-rate cutoff {row['high_cut']:.0f} req/s)."
                ),
                unit=" ms",
                x_cut=row["high_cut"],
            )
        )
    return findings


def _thread_relation(tv):
    if tv is None or tv.empty:
        return None
    frame = tv.dropna(subset=["all_threads", "avg_elapsed"]).copy()
    frame["all_threads"] = pd.to_numeric(frame["all_threads"], errors="coerce")
    frame = frame.dropna(subset=["all_threads"])
    if frame.empty:
        return None
    numerator = (
        frame["avg_elapsed"] * frame["n"]
    ).groupby(frame["all_threads"]).sum()
    denominator = frame.groupby("all_threads")["n"].sum()
    averages = (numerator / denominator).dropna()
    if len(averages) < 8:
        return None
    low_cut = float(averages.index.to_series().quantile(0.25))
    high_cut = float(averages.index.to_series().quantile(0.75))
    low = averages[averages.index <= low_cut]
    high = averages[averages.index >= high_cut]
    if low.empty or high.empty:
        return None
    low_value = float(low.median())
    high_value = float(high.median())
    if low_value <= 0:
        return None
    return {
        "low": low_value,
        "high": high_value,
        "ratio": high_value / low_value,
        "samples": int(denominator.sum()),
        "high_cut": high_cut,
    }


def _detect_thread_relation(tv, start_ms, end_ms):
    relation = _thread_relation(tv)
    if relation is None or relation["ratio"] < 1.5:
        return []
    ratio = relation["ratio"]
    return [
        Finding(
            severity="High" if ratio >= 2.5 else "Medium" if ratio >= 1.75 else "Low",
            chart="Time VS Threads",
            metric="Response time vs threads",
            scope="All transactions",
            start_ms=start_ms,
            end_ms=end_ms,
            observed=relation["high"],
            baseline=relation["low"],
            change_pct=(ratio - 1.0) * 100.0,
            samples=relation["samples"],
            z=0.0,
            direction="increase",
            detail=(
                f"Average response time at high thread counts is {ratio:.2f}x "
                "the low-thread average."
            ),
            unit=" ms",
            x_cut=relation["high_cut"],
        )
    ]


def _detect_distribution_shift(shift, start_ms, end_ms):
    if shift is None or len(shift) < 2:
        return []
    lookup = {str(row["half"]): row for _, row in shift.iterrows()}
    first = lookup.get("first half")
    second = lookup.get("second half")
    if first is None or second is None:
        return []
    n1, n2 = int(first["n"]), int(second["n"])
    if n1 < 30 or n2 < 30:
        return []
    share1 = float(first["slow"]) / n1
    share2 = float(second["slow"]) / n2
    median1 = float(first["median_ms"])
    median2 = float(second["median_ms"])
    ratio = median2 / median1 if median1 > 0 else None
    delta = (share2 - share1) * 100.0
    if not (delta >= 10.0 or (ratio is not None and ratio >= 1.5)):
        return []
    severity = (
        "High"
        if delta >= 25.0 or (ratio is not None and ratio >= 2.5)
        else "Medium"
    )
    return [
        Finding(
            severity=severity,
            chart="Response Time Distribution",
            metric="Slow-request share (>1500 ms)",
            scope="All requests",
            start_ms=start_ms,
            end_ms=end_ms,
            observed=share2 * 100.0,
            baseline=share1 * 100.0,
            change_pct=delta,
            samples=n1 + n2,
            z=0.0,
            direction="increase",
            detail=(
                f"Share above 1500 ms moved from {share1:.1%} to {share2:.1%}; "
                f"median moved from {median1:.0f} to {median2:.0f} ms."
            ),
            unit="%",
            x_cut=1500.0,
        )
    ]


def _detect_synthetic(distribution, start_ms, end_ms):
    if distribution is None or distribution.empty:
        return []
    total = int(distribution["n"].sum())
    if total <= 0:
        return []
    slow = int(distribution.loc[distribution["bin_ms"] >= 1500, "n"].sum())
    share = slow / total
    if share < 0.10:
        return []
    return [
        Finding(
            severity="Medium" if share >= 0.25 else "Low",
            chart="Synthetic Response Times Distribution",
            metric="Share > 1500 ms",
            scope="All requests",
            start_ms=start_ms,
            end_ms=end_ms,
            observed=share * 100.0,
            baseline=0.0,
            change_pct=None,
            samples=total,
            z=0.0,
            direction="high",
            detail=(
                f"{slow:,} of {total:,} analysed requests ({share:.1%}) "
                "exceeded 1500 ms."
            ),
            unit="%",
            x_cut=1500.0,
        )
    ]


def _detect_findings(data: ReportData):
    findings = []
    configs = [
        ("Response Time Over Time", "Response time (avg)", " ms", 100.0, True, True, "up"),
        ("Response Time Percentiles Over Time", "Response time (p95)", " ms", 100.0, True, True, "up"),
        ("Response Time Percentiles Over Time", "Response time (p99)", " ms", 100.0, True, True, "up"),
        ("Latencies", "Latency (avg)", " ms", 50.0, True, True, "up"),
        ("Connect Time", "Connect time (avg)", " ms", 20.0, True, True, "up"),
        ("Hits Per Second", "Hits/s", "", 1.0, True, True, "down"),
        ("Bytes Throughput", "Bytes received/s", " B/s", 1024.0, False, True, "down"),
        ("Bytes Throughput", "Bytes sent/s", " B/s", 256.0, False, True, "down"),
        ("Active Threads", "Active threads", "", 1.0, True, True, "down"),
        ("Transactions Per Second", "Transactions/s", "", 0.1, True, True, "down"),
        ("Total Transactions Per Second", "Total TPS", "", 0.1, True, True, "down"),
        ("Total Transactions Per Second", "Failures/s", "", 0.0, False, True, "up"),
        ("Codes Per Second", "Errors/s", "", 0.0, False, True, "up"),
    ]
    for chart, metric, unit, min_abs, spikes, dips, trend in configs:
        series = data.series.get(metric)
        if series is None:
            continue
        findings.extend(
            _detect_series(
                series, chart, metric, unit=unit, min_abs=min_abs,
                spikes=spikes, dips=dips,
            )
        )
        findings.extend(
            _detect_trends(series, chart, metric, unit=unit, trend=trend)
        )

    findings.extend(_detect_errors(data.request_buckets))
    findings.extend(
        _detect_label_outliers(
            data.stats, data.start_ms or 0, data.end_ms or 0
        )
    )
    findings.extend(_detect_load_relation(data.versus))
    findings.extend(
        _detect_thread_relation(
            data.time_vs_threads, data.start_ms or 0, data.end_ms or 0
        )
    )
    findings.extend(
        _detect_distribution_shift(
            data.shift, data.start_ms or 0, data.end_ms or 0
        )
    )
    findings.extend(
        _detect_synthetic(
            data.distribution, data.start_ms or 0, data.end_ms or 0
        )
    )
    return findings


def _finding_sort_key(finding: Finding):
    magnitude = (
        abs(finding.change_pct)
        if finding.change_pct is not None
        else abs(finding.observed)
    )
    return (SEVERITY_RANK.get(finding.severity, 9), -magnitude)


def build_highlights(findings, max_windows: int = HIGHLIGHT_MAX_WINDOWS):
    """Group findings by chart for rendering, deduplicated and severity-sorted."""
    grouped = {}
    seen = set()
    for finding in sorted(findings or [], key=_finding_sort_key):
        key = (
            finding.chart,
            finding.metric,
            finding.scope,
            finding.start_ms,
            finding.end_ms,
            finding.severity,
        )
        if key in seen:
            continue
        seen.add(key)
        grouped.setdefault(finding.chart, []).append(finding)
    for chart, items in grouped.items():
        grouped[chart] = items[:max_windows]
    return grouped


def _render_summary(data: ReportData, findings) -> str:
    counts = {"High": 0, "Medium": 0, "Low": 0}
    for finding in findings:
        counts[finding.severity] = counts.get(finding.severity, 0) + 1
    failure_pct = (data.failures / data.rows * 100.0) if data.rows else 0.0
    lines = [
        f"- **Samples:** {data.rows:,} total; {data.controllers:,} transaction, "
        f"{data.requests:,} request.",
        f"- **Failures:** {data.failures:,} ({failure_pct:.2f}% of rows).",
        f"- **Signals:** {counts['High']} high, {counts['Medium']} medium, "
        f"{counts['Low']} low.",
    ]
    if data.stats is not None and not data.stats.empty:
        labels = data.stats[data.stats["label"] != "TOTAL"]
        if not labels.empty:
            slowest = labels.loc[labels["p95"].astype(float).idxmax()]
            lines.append(
                f"- **Slowest label by p95:** `{slowest['label']}` at "
                f"{_num(slowest['p95'])} ms ({int(slowest['samples']):,} samples)."
            )
    top = sorted(findings, key=_finding_sort_key)[:5]
    if top:
        lines.append("\n**Top signals**\n")
        lines.append(
            _md_table(
                ["Severity", "Chart", "Metric", "Scope", "Window", "Change"],
                [
                    [
                        finding.severity,
                        finding.chart,
                        finding.metric,
                        finding.scope,
                        f"{_fmt_time(finding.start_ms)}-{_fmt_time(finding.end_ms)}",
                        (
                            _signed_pct(finding.change_pct)
                            if finding.change_pct is not None
                            else f"observed {_num(finding.observed)}{finding.unit}"
                        ),
                    ]
                    for finding in top
                ],
            )
        )
    else:
        lines.append(
            "\nNo material anomalies were detected in the available series."
        )
    return "\n".join(lines)


def _render_jmx_config(data: ReportData) -> str:
    jmx = data.jmx
    if jmx is None:
        return (
            "_No JMX was supplied or auto-discovered; thread, ramp, and "
            "load-shaping context is unavailable._"
        )
    if jmx.error:
        return f"_Could not parse JMX `{jmx.path}`: {jmx.error}_"

    parts = [f"**Test plan configuration (from `{jmx.path}`)**"]
    if jmx.test_plan:
        parts.append(f"_Test plan:_ {jmx.test_plan}")

    if jmx.thread_groups:
        rows = []
        for group in jmx.thread_groups:
            rows.append(
                [
                    group["name"],
                    group["type"],
                    _jmx_number(group["threads"])
                    if group["threads"] != ""
                    else "-",
                    _jmx_number(group["ramp_up"])
                    if group["ramp_up"] != ""
                    else "-",
                    _jmx_number(group["duration"])
                    if group["duration"] != ""
                    else "-",
                    _jmx_number(group["delay"])
                    if group["delay"] != ""
                    else "-",
                    group["loops"] or "-",
                    group["notes"] or "",
                ]
            )
        parts.append(
            _md_table(
                [
                    "Thread group", "Type", "Threads", "Ramp-up (s)",
                    "Duration (s)", "Delay (s)", "Loops", "Notes",
                ],
                rows,
            )
        )
        schedule_rows = []
        for group in jmx.thread_groups:
            for row in group.get("schedule", []):
                total = (
                    row["initial_delay"]
                    + row["startup"]
                    + row["hold"]
                    + row["shutdown"]
                )
                schedule_rows.append(
                    [
                        group["name"],
                        _jmx_number(row["start_threads"]),
                        _jmx_number(row["initial_delay"]),
                        _jmx_number(row["startup"]),
                        _jmx_number(row["hold"]),
                        _jmx_number(row["shutdown"]),
                        _jmx_number(total),
                    ]
                )
        if schedule_rows:
            parts.append(
                "**Ultimate Thread Group schedule**\n\n"
                + _md_table(
                    [
                        "Thread group", "Start threads", "Initial delay (s)",
                        "Startup (s)", "Hold (s)", "Shutdown (s)", "Total (s)",
                    ],
                    schedule_rows,
                )
            )
    else:
        parts.append("_No thread groups were found in the JMX._")

    if jmx.throughput_timers:
        rows = []
        for timer in jmx.throughput_timers:
            for index, step in enumerate(timer["steps"], 1):
                rows.append(
                    [
                        timer["name"],
                        str(index),
                        _jmx_number(step["start_rps"]),
                        _jmx_number(step["end_rps"]),
                        _jmx_number(step["duration"]),
                    ]
                )
        if rows:
            parts.append(
                "**Throughput Shaping Timer**\n\n"
                + _md_table(
                    [
                        "Timer", "Step", "Start RPS", "End RPS",
                        "Duration (s)",
                    ],
                    rows,
                )
            )
        summaries = [
            f"`{timer['name']}`: total {_jmx_number(timer['total_duration'])} s, "
            f"peak target {_jmx_number(timer['peak_rps'])} RPS"
            for timer in jmx.throughput_timers
        ]
        parts.append("_" + "; ".join(summaries) + "._")

    if jmx.constant_timers:
        parts.append(
            "**Constant Throughput Timer**\n\n"
            + _md_table(
                ["Timer", "Target throughput (samples/min)", "Mode"],
                [
                    [
                        timer["name"],
                        _jmx_number(timer["target"]),
                        timer["mode"] or "-",
                    ]
                    for timer in jmx.constant_timers
                ],
            )
        )

    if jmx.timers:
        parts.append(
            "**Timers and pauses**\n\n"
            + _md_table(
                ["Name", "Type", "Delay", "Range", "Count"],
                [
                    [
                        timer["name"],
                        timer["type"],
                        timer["delay"] or "-",
                        timer["range"] or "-",
                        str(timer["count"]),
                    ]
                    for timer in jmx.timers
                ],
            )
        )

    if jmx.targets:
        parts.append(
            "**Target hosts**\n\n"
            + _md_table(
                ["Protocol", "Host", "Port"],
                [
                    [target["protocol"], target["host"],
                     target["port"] or "default"]
                    for target in jmx.targets
                ],
            )
        )

    if jmx.transaction_controllers:
        names = ", ".join(f"`{name}`" for name in jmx.transaction_controllers)
        parts.append(
            f"**JMX transaction controllers "
            f"({len(jmx.transaction_controllers)}):** {names}"
        )

    parts.append(
        "_Values are authored in the JMX, not measured; the JTL is the "
        "measured source. Disabled elements are omitted. Use these schedules "
        "to interpret ramp-up/down and load-shape changes in the active-thread, "
        "hits/s, and TPS charts._"
    )
    return "\n\n".join(parts)


def _render_overview(data: ReportData) -> str:
    rows = [
        ["Rows", f"{data.rows:,}"],
        ["Transaction samples", f"{data.controllers:,}"],
        ["Request samples", f"{data.requests:,}"],
        ["Failures", f"{data.failures:,}"],
        ["Run duration", f"{data.duration_s:,.1f} s"],
        ["Buckets", f"{data.bucket_count:,}"],
        ["Analysis scope", data.scope_description],
        ["Labels in scope", f"{data.label_count:,}"],
        ["Bucket size", f"{data.granularity_ms / 1000.0:g} s"],
        [
            "Downsampling",
            (
                f"reservoir({data.sample_rows:,} rows), seed {REPORT_SEED}"
                if data.sample_rows
                else "disabled"
            ),
        ],
        ["Timestamp scaling", data.timestamp_scaling],
    ]
    return _md_table(["Metric", "Value"], rows)


def _render_stats(data: ReportData) -> str:
    if data.stats is None or data.stats.empty:
        return "_No completed samples._"
    frame = data.stats.copy()
    total = frame[frame["label"] == "TOTAL"]
    labels = frame[frame["label"] != "TOTAL"].sort_values(
        "samples", ascending=False
    )
    shown = pd.concat([labels, total]) if not total.empty else labels
    rows = []
    for _, row in shown.iterrows():
        rows.append(
            [
                row["label"],
                f"{int(row['samples']):,}",
                f"{int(row['failures']):,}",
                f"{float(row['error_pct']):.2f}",
                _num(row["average"]),
                _num(row["median"]),
                _num(row["p90"]),
                _num(row["p95"]),
                _num(row["p99"]),
                _num(row["throughput"]),
            ]
        )
    text = _md_table(
        [
            "Label", "Samples", "Failures", "Error %", "Average",
            "Median", "P90", "P95", "P99", "Throughput/s",
        ],
        rows,
    )
    text += (
        "\n\n_All labels in the analysis scope are listed, so each chart "
        "series can be matched by name. By default this is every transaction "
        "controller; `--include-sub-samples` also includes child samples._"
    )
    return text


def _render_anomalies(findings, top_n: int) -> str:
    by_chart = {chart: [] for chart in CHART_ORDER}
    for finding in findings:
        by_chart.setdefault(finding.chart, []).append(finding)

    coverage = []
    details = []
    for chart in CHART_ORDER:
        items = sorted(by_chart.get(chart, []), key=_finding_sort_key)
        if items:
            coverage.append([chart, len(items), items[0].severity])
            shown = items[:top_n]
            details.append(
                f"### {chart}\n\n"
                + _md_table(
                    [
                        "Severity", "Metric", "Scope", "Window", "Observed",
                        "Baseline", "Change", "Samples", "Evidence",
                    ],
                    [
                        [
                            finding.severity,
                            finding.metric,
                            finding.scope,
                            f"{_fmt_time(finding.start_ms)}-"
                            f"{_fmt_time(finding.end_ms)}",
                            _num(finding.observed) + finding.unit,
                            _num(finding.baseline) + finding.unit,
                            _signed_pct(finding.change_pct),
                            f"{finding.samples:,}",
                            finding.detail,
                        ]
                        for finding in shown
                    ],
                )
                + (
                    f"\n\n_{len(items) - len(shown)} additional window(s) omitted._"
                    if len(items) > len(shown)
                    else ""
                )
            )
        else:
            coverage.append([chart, 0, "No signal"])

    text = "**Chart coverage**\n\n" + _md_table(
        ["Chart", "Findings", "Highest severity"], coverage
    )
    if details:
        text += "\n\n**Detailed windows**\n\n" + "\n\n".join(details)
    else:
        text += "\n\n_No material anomalies were flagged in any chart._"
    return text


def _render_distribution(data: ReportData) -> str:
    parts = []

    load_rows = _load_relation_rows(data.versus)
    if load_rows:
        parts.append(
            "**Response and latency vs request rate**\n\n"
            + _md_table(
                ["Metric", "Low-rate median", "High-rate median", "Ratio"],
                [
                    [
                        row["metric"],
                        _num(row["low"]) + " ms",
                        _num(row["high"]) + " ms",
                        f"{row['ratio']:.2f}x",
                    ]
                    for row in load_rows
                ],
            )
        )

    thread = _thread_relation(data.time_vs_threads)
    if thread is not None:
        parts.append(
            "**Response time vs active threads**\n\n"
            + _md_table(
                ["Metric", "Low-thread average", "High-thread average", "Ratio"],
                [
                    [
                        "Average response time",
                        _num(thread["low"]) + " ms",
                        _num(thread["high"]) + " ms",
                        f"{thread['ratio']:.2f}x",
                    ]
                ],
            )
        )

    if data.shift is not None and len(data.shift) >= 2:
        lookup = {str(row["half"]): row for _, row in data.shift.iterrows()}
        first = lookup.get("first half")
        second = lookup.get("second half")
        if first is not None and second is not None:
            n1, n2 = int(first["n"]), int(second["n"])
            parts.append(
                "**First half vs second half**\n\n"
                + _md_table(
                    ["Half", "Samples", "Median", "Share > 1500 ms"],
                    [
                        [
                            "First half",
                            f"{n1:,}",
                            _num(first["median_ms"]) + " ms",
                            f"{float(first['slow']) / n1:.1%}" if n1 else "n/a",
                        ],
                        [
                            "Second half",
                            f"{n2:,}",
                            _num(second["median_ms"]) + " ms",
                            f"{float(second['slow']) / n2:.1%}" if n2 else "n/a",
                        ],
                    ],
                )
            )

    if data.distribution is not None and not data.distribution.empty:
        total = int(data.distribution["n"].sum())
        if total:
            fast = int(data.distribution.loc[data.distribution["bin_ms"] < 500, "n"].sum())
            middle = int(
                data.distribution.loc[
                    (data.distribution["bin_ms"] >= 500)
                    & (data.distribution["bin_ms"] < 1500),
                    "n",
                ].sum()
            )
            slow = int(data.distribution.loc[data.distribution["bin_ms"] >= 1500, "n"].sum())
            parts.append(
                "**Response-time ranges in the analysis set**\n\n"
                + _md_table(
                    ["Range", "Requests", "Share"],
                    [
                        ["< 500 ms", f"{fast:,}", f"{fast / total:.1%}"],
                        ["500-1500 ms", f"{middle:,}", f"{middle / total:.1%}"],
                        [">= 1500 ms", f"{slow:,}", f"{slow / total:.1%}"],
                    ],
                )
            )

    return "\n\n".join(parts) if parts else "_No distribution data._"


def _render_data_quality(data: ReportData) -> str:
    lines = []
    if data.optional_missing:
        lines.append(
            "- Columns absent or empty (related charts are limited): "
            + ", ".join(f"`{name}`" for name in data.optional_missing)
            + "."
        )
    else:
        lines.append("- All optional JTL columns were present.")
    if data.null_elapsed:
        lines.append(
            f"- {data.null_elapsed:,} row(s) had no elapsed time and are "
            "excluded from time-series metrics."
        )
    lines.append(f"- Timestamp handling: {data.timestamp_scaling}.")
    lines.append(
        "- Time buckets use sample start time; JMeter's over-time charts use "
        "completion time, so boundary samples can differ."
    )
    lines.append(
        "- Percentile-over-time series use successful requests by default "
        "(successful samples with `--include-sub-samples`), matching the "
        "dashboard's request scope."
    )
    lines.append(
        "- `Transactions/s` uses transaction controllers; `Total TPS` and "
        "`Failures/s` use every sample row, matching the dashboard's Total TPS."
    )
    zero_series = []
    for name, frame in data.series.items():
        if frame is None or frame.empty:
            continue
        values = pd.to_numeric(frame["value"], errors="coerce").dropna()
        if not values.empty and float(values.abs().max()) <= 1e-12:
            zero_series.append(name)
    if zero_series:
        lines.append(
            "- Zero in every bucket (no signal in this run): "
            + ", ".join(f"`{name}`" for name in zero_series)
            + "."
        )
    lines.append(
        "- Active Threads findings describe the load profile and are context, "
        "not a degradation verdict."
    )
    if data.sample_rows and data.rows and data.sample_rows >= data.rows:
        lines.append(
            f"- The downsampling request (`reservoir({data.sample_rows:,} ROWS)`, "
            f"seed {REPORT_SEED}) exceeded the table size ({data.rows:,} rows), "
            "so every row was used."
        )
    elif data.sample_rows:
        lines.append(
            f"- Distribution and first/second-half queries used a deterministic "
            f"`reservoir({data.sample_rows:,} ROWS)` sample (seed {REPORT_SEED}); "
            "their shares are estimates, while bucket aggregates used all rows."
        )
    else:
        lines.append("- Downsampling disabled; per-row queries used the full table.")
    if data.error_codes:
        lines.append(
            "\n**Top failure response codes**\n\n"
            + _md_table(
                ["Response code", "Count"],
                [[code, f"{count:,}"] for code, count in data.error_codes],
            )
        )
    lines.append(
        "- Section 3 `TOTAL` follows the analysis scope above; "
        "`--include-sub-samples` widens the statistics, charts, and this "
        "report to every label."
    )
    return "\n".join(lines)


def _render_report(data: ReportData, findings, top_n: int) -> str:
    values = {
        "GENERATED": data.generated.strftime("%Y-%m-%d %H:%M:%S %Z"),
        "SOURCE": data.source,
        "WINDOW": (
            f"{_fmt_time(data.start_ms, True)} to {_fmt_time(data.end_ms, True)}"
            if data.start_ms is not None
            else "n/a"
        ),
        "ROWS": f"{data.rows:,}",
        "CONTROLLERS": f"{data.controllers:,}",
        "REQUESTS": f"{data.requests:,}",
        "SCOPE": data.scope_description,
        "GRANULARITY": f"{data.granularity_ms / 1000.0:g} s",
        "SAMPLING": (
            f"deterministic `reservoir({data.sample_rows:,} ROWS)`, seed {REPORT_SEED}"
            if data.sample_rows
            else "disabled (full rows)"
        ),
        "SUMMARY": _render_summary(data, findings),
        "OVERVIEW": _render_overview(data),
        "JMX_CONFIG": _render_jmx_config(data),
        "STATS": _render_stats(data),
        "ANOMALIES": _render_anomalies(findings, top_n),
        "DISTRIBUTION": _render_distribution(data),
        "DATA_QUALITY": _render_data_quality(data),
    }
    text = REPORT_TEMPLATE
    for key, value in values.items():
        text = text.replace("{{" + key + "}}", value)
    return text


def generate_markdown(con, out_path, granularity: int = DEFAULT_GRANULARITY_MS,
                      include_sub_samples: bool = False,
                      sample_rows: int = DEFAULT_SAMPLE_ROWS,
                      top_n: int = DEFAULT_TOP_N,
                      generated: datetime | None = None,
                      data: ReportData | None = None,
                      findings=None,
                      jmx_path=None) -> Path:
    """Analyse DuckDB and write exactly one Markdown report."""
    if granularity <= 0:
        raise ValueError("granularity must be a positive number of milliseconds")
    if sample_rows < 0:
        raise ValueError("sample_rows must be >= 0")
    if top_n <= 0:
        raise ValueError("top_n must be positive")

    if data is None:
        with _timed("Data collection (DuckDB)"):
            data = _collect_report_data(
                con, granularity, include_sub_samples, sample_rows,
                jmx_path=jmx_path,
            )
    if generated is not None:
        data.generated = generated
    if findings is None:
        with _timed("Anomaly detection"):
            findings = _detect_findings(data)
    with _timed("Markdown: render"):
        text = _render_report(data, findings, top_n)

    out_path = Path(out_path)
    with _timed("Markdown: write"):
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(text, encoding="utf-8")
    print("\n===== MARKDOWN REPORT =====")
    print(f"  findings: {len(findings)}")
    print(f"  wrote {out_path}")
    return out_path


# ---------------------------------------------------------------------------
# Self-test runner (tests live in test_jmeter_report.py)
# ---------------------------------------------------------------------------


def run_selftests() -> int:
    """Run the unit tests from test_jmeter_report.py."""
    if __name__ == "__main__":
        # When executed as a script, __main__ is this module; make the test
        # module import it under its real name instead of loading a copy.
        sys.modules.setdefault("jmeter_report", sys.modules[__name__])
    try:
        from test_jmeter_report import run_selftests as _run_selftests
    except ImportError as exc:
        print(
            f"ERROR: cannot import test_jmeter_report: {exc}",
            file=sys.stderr,
        )
        return 1
    return _run_selftests()


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Convert JMeter JTL results to Parquet/DuckDB and render PNG charts."
    )
    parser.add_argument(
        "command",
        nargs="?",
        default="all",
        choices=["all", "ingest", "stats", "charts", "report", "selftest"],
        help="Action to perform (default: all).",
    )
    parser.add_argument("--jtl", default="orangehrm-test.jtl",
                        help="JTL file, or a directory containing .jtl files.")
    parser.add_argument(
        "--jmx",
        default=None,
        help=(
            "JMX test plan for thread/ramp/load-shaping context. "
            "Auto-detected next to the JTL when omitted."
        ),
    )
    parser.add_argument("--db", default="jmeter.duckdb", help="DuckDB database file.")
    parser.add_argument("--parquet", default="jmeter_samples.parquet",
                        help="Parquet output path.")
    parser.add_argument("--out-dir", default="charts", help="Chart output directory.")
    parser.add_argument("--table", default=DEFAULT_TABLE, help="DuckDB table name.")
    parser.add_argument(
        "--granularity",
        type=int,
        default=DEFAULT_GRANULARITY_MS,
        help="Chart bucket size in milliseconds (default: 60000).",
    )
    parser.add_argument(
        "--include-sub-samples",
        action="store_true",
        help="Plot every label instead of only transaction controllers.",
    )
    parser.add_argument(
        "--md",
        default="jmeter_report.md",
        help="Markdown report output path (default: jmeter_report.md).",
    )
    parser.add_argument(
        "--sample-rows",
        type=int,
        default=DEFAULT_SAMPLE_ROWS,
        help=(
            "Rows kept by DuckDB reservoir sampling for per-row report queries "
            f"(default: {DEFAULT_SAMPLE_ROWS}; 0 disables sampling). At ~3M "
            "rows full scans are faster; use 0 for maximum speed."
        ),
    )
    parser.add_argument(
        "--top-n",
        type=int,
        default=DEFAULT_TOP_N,
        help=f"Maximum anomaly windows shown per chart (default: {DEFAULT_TOP_N}).",
    )
    parser.add_argument(
        "--no-highlight-anomalies",
        dest="highlight_anomalies",
        action="store_false",
        help="Render charts without anomaly overlays or red dots.",
    )
    parser.add_argument(
        "--anomaly-only",
        action="store_true",
        help=(
            "Render only charts with findings, and only anomalous labels "
            "on per-label charts."
        ),
    )
    return parser


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)

    if args.command == "selftest":
        return run_selftests()
    if args.granularity <= 0:
        print("ERROR: --granularity must be a positive number of milliseconds.", file=sys.stderr)
        return 1
    if args.sample_rows < 0:
        print("ERROR: --sample-rows must be >= 0.", file=sys.stderr)
        return 1
    if args.top_n <= 0:
        print("ERROR: --top-n must be positive.", file=sys.stderr)
        return 1
    if args.anomaly_only and not args.highlight_anomalies:
        print(
            "ERROR: --anomaly-only cannot be combined with "
            "--no-highlight-anomalies.",
            file=sys.stderr,
        )
        return 1
    if args.command in ("stats", "charts", "report") and not Path(args.db).exists():
        print(
            f"ERROR: database not found: {args.db}. Run `ingest` first.",
            file=sys.stderr,
        )
        return 1

    TIMINGS.clear()
    CHART_TIMINGS.clear()
    DUCKDB_TIME["seconds"] = 0.0
    command_start = time.perf_counter()

    try:
        jmx_path = None
        if args.command in ("all", "report"):
            jmx_path = _resolve_jmx(args.jmx, args.jtl)

        if args.command in ("all", "ingest"):
            info = ingest(args.jtl, args.db, args.parquet, args.table)
            print(
                f"Ingested {info['rows']} rows "
                f"({info['controllers']} controllers, {info['requests']} requests) "
                f"from {info['source']}"
            )
            if info["scaled"]:
                print(f"  timestamp scaling: {info['scaled']}")
            print(f"  db: {args.db}\n  parquet: {info['parquet']}")

        if args.command in ("all", "stats", "charts", "report"):
            read_only = args.command in ("charts", "report")
            con = _TimedConnection(duckdb.connect(args.db, read_only=read_only))
            try:
                stats_df = None
                data = None
                findings = None

                if args.command in ("all", "stats"):
                    stats_df = build_statistics(
                        con, args.out_dir, args.include_sub_samples
                    )

                wants_highlights = (
                    args.command in ("all", "charts")
                    and (args.highlight_anomalies or args.anomaly_only)
                )
                needs_data = args.command in ("all", "report")
                if needs_data or wants_highlights:
                    with _timed("Data collection (DuckDB)"):
                        data = _collect_report_data(
                            con, args.granularity, args.include_sub_samples,
                            args.sample_rows, stats_df=stats_df,
                            jmx_path=jmx_path,
                        )
                    with _timed("Anomaly detection"):
                        findings = _detect_findings(data)

                if args.command in ("all", "charts"):
                    print("\n===== CHARTS =====")
                    highlights = (
                        build_highlights(findings)
                        if wants_highlights and findings
                        else None
                    )
                    if highlights:
                        total = sum(len(items) for items in highlights.values())
                        print(f"  highlighting {total} anomaly window(s)")
                    generate_charts(
                        con, args.out_dir, args.granularity,
                        args.include_sub_samples, highlights=highlights,
                        anomaly_only=args.anomaly_only,
                    )

                if args.command in ("all", "report"):
                    print("\n===== ANOMALY REPORT =====")
                    generate_markdown(
                        con, args.md, args.granularity,
                        args.include_sub_samples, args.sample_rows, args.top_n,
                        data=data, findings=findings,
                    )
            finally:
                con.close()
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    finally:
        _print_timings(time.perf_counter() - command_start)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
