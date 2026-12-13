# JMeter Report — User Guide

This guide explains how to run `jmeter_report.py`, how to read `jmeter_report.md`, and how to use the chart modes without drowning in labels.

Only `jmeter_report.md` is intended for M365 Copilot. The PNGs, database, and this guide are for you.

---

## 1. What you get

One command produces:

```
jmeter.duckdb              DuckDB database
jmeter_samples.parquet     Parquet copy
charts/                    PNG charts + statistics.csv + statistics.parquet
jmeter_report.md           one Markdown report for Copilot
```

The Markdown report contains **JTL-derived metrics only**. It does not include PNG references, server CPU, database logs, or a root-cause section.

---

## 2. Quick start

Run from the project root.

### Normal run

```bash
python jmeter_report.py all \
  --jtl orangehrm-test.jtl \
  --db jmeter.duckdb \
  --parquet jmeter_samples.parquet \
  --out-dir charts \
  --md jmeter_report.md
```

This produces all 16 charts, the statistics files, and the Markdown report.

### Run with many transaction controllers

If you have 50–100 controllers, use anomaly-only charts:

```bash
python jmeter_report.py all \
  --jtl results.jtl \
  --db jmeter.duckdb \
  --parquet jmeter_samples.parquet \
  --out-dir charts \
  --md jmeter_report.md \
  --anomaly-only
```

`--anomaly-only` does two things:

- Skips charts that have no findings.
- On per-label charts, keeps only labels that have findings for that chart.

Charts whose finding is aggregate (for example a thread relationship or a whole-run distribution shift) still show all labels, because there is no single anomalous label to filter to.

The Markdown report is unchanged: it lists every label in scope and the findings up to `--top-n` per chart.

### Regenerate the report only

```bash
python jmeter_report.py report \
  --db jmeter.duckdb \
  --md jmeter_report.md
```

### Regenerate charts only

```bash
python jmeter_report.py charts \
  --db jmeter.duckdb \
  --out-dir charts \
  --anomaly-only
```

---

## 3. Which command to use

| Situation | Command |
|---|---|
| First run from a JTL | `all` |
| JTL already ingested, only need charts | `charts` |
| JTL already ingested, only need the MD | `report` |
| 100 controllers / many anomalies | `charts --anomaly-only` or `all --anomaly-only` |
| Clean reference charts for comparison | `charts --no-highlight-anomalies` |
| Rebuild statistics only | `stats` |
| Run tests | `selftest` |

`--anomaly-only` and `--no-highlight-anomalies` cannot be combined.

---

## 4. JMX context

The report reads the JMX test plan to explain thread and load changes.

- Omit `--jmx` and the tool looks for a same-stem `.jmx` next to the JTL.
- Or pass it explicitly:

```bash
python jmeter_report.py report --db jmeter.duckdb --md jmeter_report.md --jmx orangehrm-test.jmx
```

The report includes:

- thread groups: threads, ramp-up, duration, delay, loops
- Ultimate / Concurrency / Stepping thread group schedules
- Throughput Shaping / Constant Throughput timers
- pauses and timers
- target hosts
- JMX transaction controller names

These are **authored values**, not measured values. The JTL remains the measured source. If no JMX is found, the report says the context is unavailable.

---

## 5. How to read `jmeter_report.md`

| Section | Contents |
|---|---|
| 1. Executive summary | severity counts, top signals, slowest label by p95 |
| 2. Run overview | rows, analysis scope, failures, duration, JMX configuration |
| 3. Per-transaction statistics | every label in scope, with `TOTAL` last |
| 4. Anomalies by dashboard chart | chart coverage table + detailed finding windows |
| 5. Distribution and load relationships | first/second half, request-rate and thread relationships |
| 6. Data quality and sampling | missing columns, sampling, scope notes |

Useful definitions:

- **Analysis scope** — by default transaction controllers; `--include-sub-samples` widens it.
- **Samples** — JTL rows in the window.
- **Baseline** — median of the middle 80% of buckets for that series.
- **Change** — `(observed - baseline) / baseline`.
- **`TOTAL`** — follows the analysis scope; it is not JMeter’s `statistics.json` `Total`.
- **Findings** — observations only. The report does not claim causes.

---

## 6. How to read the charts

The red dots come from the **same DuckDB findings** as the Markdown report.

- Time-series charts: shaded window + red dot at the finding peak.
- Percentile curve: red dot at the outlier label’s p95.
- Scatter / Time VS Threads: red dot at the worst high-load point.
- Synthetic distribution: red dot on the `> 1500 ms` bar.
- Distribution shift: tail wash and bar edges.
- Sustained trends: band and a “Sustained increase/decrease” badge.

Aggregate findings that do not map to one plotted series (Active Threads overall, Codes label error rate, Total TPS) use a band and callout instead of a dot.

`--anomaly-only` charts also add `(anomalies only)` to the title, so you can tell them apart from the full charts.

---

## 7. Timing output

Every command prints a `===== TIMING =====` block to the console. It is not written into `jmeter_report.md`.

Example layers:

```
Ingest: JTL read + normalise
Ingest: controller/timestamp fixes
Ingest: views
Ingest: Parquet write
Ingest: metadata
Statistics: query
Statistics: export
Data collection (DuckDB)
Anomaly detection
Charts: total
Markdown: render
Markdown: write
DuckDB execute time
TOTAL command
```

`DuckDB execute time` is the sum of `con.execute()` query/COPY calls. It overlaps the ingest, statistics, data-collection, and chart-query layers, so percentages do not add up to 100.

Per-chart times are printed after the summary. On small JTLs, chart rendering dominates; on 3M-row JTLs, charts still dominate over DuckDB.

---

## 8. Using the report with M365 Copilot

Upload **`jmeter_report.md` only**. Do not upload the PNGs, DuckDB file, or this guide.

Good prompts:

- “Summarize the top five findings by severity. For each, give the chart, scope, window, observed value, baseline, change, and sample count.”
- “Compare the first-half and second-half tables and list which changes are material.”
- “List the evidence windows I should investigate, ordered by severity.”
- “Which transaction controllers have the highest p95 and error rate? Cite the table.”

Avoid:

- “Why did this happen?” — the file has no server, database, network, or JMeter logs.
- Asking Copilot to treat `No signal` as proof of health. It means no threshold was crossed; check the data-quality notes for missing columns or zero-variance series.
- Treating a chart red dot as a root cause. It is a statistical finding.

A useful follow-up prompt:

> “Use only the observations in this report. Do not infer causes. Draft a one-page status note and list what data to collect next.”

---

## 9. Common tasks

### Compare against JMeter’s HTML dashboard

Use `--no-highlight-anomalies` to render plain charts:

```bash
python jmeter_report.py charts --db jmeter.duckdb --out-dir charts_plain --no-highlight-anomalies
```

### Include child samples

```bash
python jmeter_report.py report --db jmeter.duckdb --md jmeter_report.md --include-sub-samples
```

This widens statistics, charts, and the report. It can make per-label charts crowded; combine with `--anomaly-only` for charts.

### Change the analysis bucket

```bash
python jmeter_report.py report --db jmeter.duckdb --md jmeter_report.md --granularity 30000
```

Smaller buckets catch shorter spikes but produce more points/noise.

### Reduce report rows

`--top-n` controls the maximum finding windows shown per chart in the Markdown report:

```bash
python jmeter_report.py report --db jmeter.duckdb --md jmeter_report.md --top-n 10
```

### Skip downsampling

At around 3M rows, full scans are faster than reservoir sampling for the report:

```bash
python jmeter_report.py report --db jmeter.duckdb --md jmeter_report.md --sample-rows 0
```

---

## 10. Troubleshooting

| Problem | Fix |
|---|---|
| `database not found` | Run `ingest` or `all` first. |
| No JMX context | Put a same-stem `.jmx` next to the JTL, or pass `--jmx`. |
| Charts are crowded | Use `--anomaly-only`; for fully plain charts use `--no-highlight-anomalies`. |
| `--anomaly-only` rejected | It cannot be combined with `--no-highlight-anomalies`. |
| No charts produced with `--anomaly-only` | There were no findings; run without the flag or inspect the report. |
| Report has no anomalies | Check section 4’s coverage table and data-quality notes. |
| DuckDB lock error | Close other writers; `stats`/`all` need write access. |
| Report should not change | Timing and chart red dots are console/chart-only; `jmeter_report.md` content is independent. |

---

## 11. Files

```
jmeter_report.py          tool
test_jmeter_report.py     tests
README.md                 setup and portability
GUIDE.md                  this guide
jmeter_report.md          generated report for Copilot
charts/                   generated charts
jmeter.duckdb             generated database
jmeter_samples.parquet    generated Parquet copy
```
