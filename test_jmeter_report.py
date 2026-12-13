#!/usr/bin/env python3
"""Unit tests for jmeter_report.py.

Run directly:
    python -m unittest -v test_jmeter_report

Or through the tool's compatibility command:
    python jmeter_report.py selftest
"""

# ===========================================================================
# TABLE OF CONTENTS - test_jmeter_report.py
# ===========================================================================
# Helpers
#   setUp / tearDown ............ temp DuckDB and Parquet paths per test
#   _jtl ........................ write a CSV JTL fixture
#   _ingest ..................... run ingest() on a fixture
#   _markdown ................... run generate_markdown() and read the result
#
# Ingestion and normalisation (22)
#   test_resolve_columns_is_case_insensitive
#   test_minimal_columns_and_success_variants
#   test_reordered_columns_and_derived_success
#   test_iso_timestamp_is_converted
#   test_epoch_seconds_are_scaled
#   test_controller_detection_and_views
#   test_no_controllers_falls_back_to_all_samples
#   test_empty_jtl_does_not_crash
#   test_parquet_round_trip
#   test_statistics_values
#   test_bucket_boundaries_and_chart_output
#   test_controller_fallback_without_message_column
#   test_hierarchy_fallback_when_messages_are_not_transactions
#   test_hyphenated_labels_are_not_controllers
#   test_single_row_percentiles_use_r6
#   test_microsecond_timestamps_are_scaled
#   test_directory_input_unions_by_name
#   test_quoted_commas_are_preserved
#   test_versus_request_groups_by_end_time_count_and_median
#   test_xml_input_is_rejected
#   test_missing_required_column_is_rejected
#   test_missing_input_is_rejected
#
# Markdown report (8)
#   test_report_flags_response_time_spike
#   test_report_flags_error_burst
#   test_report_handles_empty_jtl
#   test_report_is_single_markdown_with_all_sections
#   test_report_lists_every_label_in_scope
#   test_report_ignores_ramp_edge_dips
#   test_report_sampling_is_deterministic
#   test_module_toc_lists_every_top_level_function
#
# Chart overlays and read-only statistics (7)
#   test_statistics_frame_is_read_only
#   test_charts_read_only_with_highlights
#   test_highlighted_chart_has_severity_pixels
#   test_chart_builder_titles_cover_all_charts
#   test_every_chart_builder_accepts_highlights
#   test_build_highlights_groups_dedupes_sorts_and_caps
#   test_generate_charts_routes_findings_by_chart_title
#
# JMX test plan context (3)
#   test_parse_jmx_load_shaping_config
#   test_report_includes_jmx_configuration
#   test_jmx_auto_detection_and_malformed
#
# DuckDB red dots (1)
#   test_duckdb_findings_draw_red_dots
#
# Anomaly-only charts (1)
#   test_anomaly_only_skips_charts_without_findings
#
# Total: 42 cases
# Runner
#   run_selftests ............... unittest runner (exit code)
# ===========================================================================

from __future__ import annotations

import csv
import inspect
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd

import jmeter_report as jr
from jmeter_report import (
    _qstr,
    _resolve_columns,
    _versus_request_df,
    build_statistics,
    generate_charts,
    generate_markdown,
    ingest,
)


class JmeterReportTests(unittest.TestCase):
    """Unit tests for ingestion normalisation and chart generation."""

    BASE = 1_700_000_000_000  # epoch ms

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self._tmp.name)
        self.db = self.dir / "test.duckdb"
        self.parquet = self.dir / "test.parquet"

    def tearDown(self):
        self._tmp.cleanup()

    def _jtl(self, columns, rows, name="test.jtl"):
        path = self.dir / name
        with open(path, "w", newline="", encoding="utf-8") as handle:
            writer = csv.writer(handle)
            writer.writerow(columns)
            writer.writerows(rows)
        return path

    def _ingest(self, columns, rows):
        return ingest(self._jtl(columns, rows), self.db, self.parquet)

    def test_resolve_columns_is_case_insensitive(self):
        mapping = _resolve_columns(["TimeStamp", "Elapsed", "Label"])
        self.assertEqual(mapping["timestamp"], "TimeStamp")
        self.assertEqual(mapping["elapsed"], "Elapsed")
        self.assertEqual(mapping["label"], "Label")

    def test_minimal_columns_and_success_variants(self):
        columns = ["timeStamp", "elapsed", "label", "responseCode", "success"]
        rows = [
            [self.BASE, 100, "A", "200", "true"],
            [self.BASE + 1000, 200, "A", "500", "false"],
            [self.BASE + 2000, 300, "B", "200", "1"],
            [self.BASE + 3000, 400, "B", "Non HTTP response code: x", "0"],
        ]
        info = self._ingest(columns, rows)
        self.assertEqual(info["rows"], 4)
        con = duckdb.connect(str(self.db), read_only=True)
        try:
            df = con.execute(
                "SELECT label, success, response_code, connect, latency "
                "FROM jmeter_samples ORDER BY timestamp"
            ).df()
        finally:
            con.close()
        self.assertEqual(df["success"].tolist(), [True, False, True, False])
        self.assertEqual(df["response_code"].iloc[3], "Non HTTP response code: x")
        self.assertTrue(df["connect"].isna().all())
        self.assertTrue(df["latency"].isna().all())

    def test_reordered_columns_and_derived_success(self):
        columns = ["label", "unused", "elapsed", "timeStamp", "responseCode"]
        rows = [
            ["A", "x", 10, self.BASE, "200"],
            ["A", "x", 20, self.BASE + 1, "500"],
        ]
        info = self._ingest(columns, rows)
        self.assertEqual(info["rows"], 2)
        con = duckdb.connect(str(self.db), read_only=True)
        try:
            df = con.execute(
                "SELECT success FROM jmeter_samples ORDER BY timestamp"
            ).df()
        finally:
            con.close()
        self.assertEqual(df["success"].tolist(), [True, False])

    def test_iso_timestamp_is_converted(self):
        columns = ["timeStamp", "elapsed", "label"]
        rows = [["2023-11-14 22:13:20", 100, "A"]]
        self._ingest(columns, rows)
        con = duckdb.connect(str(self.db), read_only=True)
        try:
            value = con.execute("SELECT timestamp FROM jmeter_samples").fetchone()[0]
        finally:
            con.close()
        expected = int(
            datetime(2023, 11, 14, 22, 13, 20, tzinfo=timezone.utc).timestamp()
            * 1000
        )
        self.assertEqual(value, expected)

    def test_epoch_seconds_are_scaled(self):
        columns = ["timeStamp", "elapsed", "label"]
        rows = [[self.BASE // 1000, 100, "A"]]
        info = self._ingest(columns, rows)
        self.assertEqual(info["scaled"], "seconds->milliseconds")
        con = duckdb.connect(str(self.db), read_only=True)
        try:
            value = con.execute("SELECT timestamp FROM jmeter_samples").fetchone()[0]
        finally:
            con.close()
        self.assertEqual(value, self.BASE)

    def test_controller_detection_and_views(self):
        columns = [
            "timeStamp", "elapsed", "label", "responseCode", "success",
            "responseMessage",
        ]
        rows = [
            [self.BASE, 100, "T", "200", "true",
             "Number of samples in transaction : 1, number of failing samples : 0"],
            [self.BASE, 100, "T-0", "200", "true", "OK"],
        ]
        info = self._ingest(columns, rows)
        self.assertEqual(info["controllers"], 1)
        self.assertEqual(info["requests"], 1)
        con = duckdb.connect(str(self.db), read_only=True)
        try:
            transactions = con.execute(
                "SELECT COUNT(*) FROM jmeter_transactions"
            ).fetchone()[0]
            requests = con.execute(
                "SELECT COUNT(*) FROM jmeter_requests"
            ).fetchone()[0]
        finally:
            con.close()
        self.assertEqual(transactions, 1)
        self.assertEqual(requests, 1)

    def test_no_controllers_falls_back_to_all_samples(self):
        columns = ["timeStamp", "elapsed", "label", "responseCode", "success"]
        rows = [
            [self.BASE, 100, "A", "200", "true"],
            [self.BASE, 200, "B", "200", "true"],
        ]
        info = self._ingest(columns, rows)
        self.assertEqual(info["controllers"], 0)
        con = duckdb.connect(str(self.db), read_only=True)
        try:
            transactions = con.execute(
                "SELECT COUNT(*) FROM jmeter_transactions"
            ).fetchone()[0]
            requests = con.execute(
                "SELECT COUNT(*) FROM jmeter_requests"
            ).fetchone()[0]
        finally:
            con.close()
        self.assertEqual(transactions, 2)
        self.assertEqual(requests, 2)

    def test_empty_jtl_does_not_crash(self):
        columns = ["timeStamp", "elapsed", "label", "responseCode", "success"]
        info = self._ingest(columns, [])
        self.assertEqual(info["rows"], 0)
        con = duckdb.connect(str(self.db), read_only=True)
        try:
            self.assertEqual(
                con.execute("SELECT COUNT(*) FROM jmeter_samples").fetchone()[0], 0
            )
            out = self.dir / "charts"
            produced = generate_charts(con, out, 60_000)
            self.assertEqual(produced, [])
        finally:
            con.close()

    def test_parquet_round_trip(self):
        columns = ["timeStamp", "elapsed", "label", "responseCode", "success"]
        rows = [
            [self.BASE, 100, "A", "200", "true"],
            [self.BASE + 1000, 200, "A", "200", "true"],
        ]
        info = self._ingest(columns, rows)
        con = duckdb.connect()
        try:
            count = con.execute(
                f"SELECT COUNT(*) FROM read_parquet({_qstr(self.parquet.as_posix())})"
            ).fetchone()[0]
        finally:
            con.close()
        self.assertEqual(count, info["rows"])

    def test_statistics_values(self):
        columns = ["timeStamp", "elapsed", "label", "responseCode", "success"]
        rows = [
            [self.BASE, 100, "A", "200", "true"],
            [self.BASE + 1000, 200, "A", "200", "true"],
            [self.BASE + 2000, 300, "A", "200", "true"],
            [self.BASE + 3000, 400, "A", "500", "false"],
        ]
        self._ingest(columns, rows)
        con = duckdb.connect(str(self.db))
        try:
            build_statistics(con, self.dir / "stats")
            row = con.execute(
                "SELECT * FROM jmeter_statistics WHERE label = 'A'"
            ).df().iloc[0]
        finally:
            con.close()
        self.assertEqual(int(row["samples"]), 4)
        self.assertEqual(int(row["failures"]), 1)
        self.assertAlmostEqual(float(row["average"]), 250.0)
        self.assertAlmostEqual(float(row["median"]), 250.0)

    def test_bucket_boundaries_and_chart_output(self):
        columns = ["timeStamp", "elapsed", "label", "responseCode", "success"]
        rows = [
            [self.BASE, 100, "A", "200", "true"],
            [self.BASE + 59_999, 200, "A", "200", "true"],
            [self.BASE + 60_000, 300, "A", "200", "true"],
        ]
        self._ingest(columns, rows)
        con = duckdb.connect(str(self.db), read_only=True)
        try:
            out = self.dir / "charts"
            produced = generate_charts(con, out, 60_000)
        finally:
            con.close()
        self.assertTrue(produced)
        self.assertTrue((out / "hits_per_second.png").exists())
        self.assertTrue((out / "response_time_over_time.png").exists())
        self.assertGreater((out / "hits_per_second.png").stat().st_size, 0)

    def test_controller_fallback_without_message_column(self):
        columns = ["timeStamp", "elapsed", "label", "responseCode", "success"]
        rows = [
            [self.BASE, 100, "T", "200", "true"],
            [self.BASE, 100, "T-0", "200", "true"],
            [self.BASE, 100, "T-0-0", "200", "true"],
            [self.BASE, 100, "T-0-1", "200", "true"],
        ]
        info = self._ingest(columns, rows)
        self.assertGreaterEqual(info["controllers"], 1)
        con = duckdb.connect(str(self.db), read_only=True)
        try:
            controllers = set(
                con.execute(
                    "SELECT DISTINCT label FROM jmeter_samples WHERE is_controller"
                ).df()["label"]
            )
            requests = set(
                con.execute(
                    "SELECT DISTINCT label FROM jmeter_samples WHERE NOT is_controller"
                ).df()["label"]
            )
        finally:
            con.close()
        self.assertIn("T", controllers)
        self.assertIn("T-0-0", requests)
        self.assertIn("T-0-1", requests)

    def test_hierarchy_fallback_when_messages_are_not_transactions(self):
        columns = [
            "timeStamp", "elapsed", "label", "responseCode", "success",
            "responseMessage",
        ]
        rows = [
            [self.BASE, 100, "Home", "200", "OK", "true"],
            [self.BASE, 100, "Home-0", "200", "OK", "true"],
            [self.BASE, 100, "Home-1", "200", "OK", "true"],
            [self.BASE, 100, "Search", "200", "OK", "true"],
        ]
        info = self._ingest(columns, rows)
        self.assertEqual(info["controllers"], 2)  # Home and Search
        self.assertEqual(info["requests"], 2)  # Home-0 and Home-1
        con = duckdb.connect(str(self.db), read_only=True)
        try:
            controllers = set(
                con.execute(
                    "SELECT DISTINCT label FROM jmeter_samples WHERE is_controller"
                ).df()["label"]
            )
        finally:
            con.close()
        self.assertEqual(controllers, {"Home", "Search"})

    def test_hyphenated_labels_are_not_controllers(self):
        columns = ["timeStamp", "elapsed", "label", "responseCode", "success"]
        rows = [
            [self.BASE, 100, "API-v1", "200", "true"],
            [self.BASE, 100, "API-v2", "200", "true"],
        ]
        info = self._ingest(columns, rows)
        self.assertEqual(info["controllers"], 0)

    def test_single_row_percentiles_use_r6(self):
        columns = ["timeStamp", "elapsed", "label", "responseCode", "success"]
        self._ingest(columns, [[self.BASE, 123, "A", "200", "true"]])
        con = duckdb.connect(str(self.db))
        try:
            build_statistics(con, self.dir / "stats")
            row = con.execute(
                "SELECT * FROM jmeter_statistics WHERE label = 'A'"
            ).df().iloc[0]
        finally:
            con.close()
        for column in ("median", "p90", "p95", "p99"):
            self.assertEqual(float(row[column]), 123.0)

    def test_microsecond_timestamps_are_scaled(self):
        columns = ["timeStamp", "elapsed", "label"]
        rows = [[self.BASE * 1000, 100, "A"]]
        info = self._ingest(columns, rows)
        self.assertEqual(info["scaled"], "microseconds->milliseconds")
        con = duckdb.connect(str(self.db), read_only=True)
        try:
            value = con.execute("SELECT timestamp FROM jmeter_samples").fetchone()[0]
        finally:
            con.close()
        self.assertEqual(value, self.BASE)

    def test_directory_input_unions_by_name(self):
        batch = self.dir / "batch"
        batch.mkdir()
        file_a = batch / "a.jtl"
        file_b = batch / "b.jtl"
        with open(file_a, "w", newline="", encoding="utf-8") as handle:
            writer = csv.writer(handle)
            writer.writerow(["timeStamp", "elapsed", "label", "responseCode", "success"])
            writer.writerow([self.BASE, 100, "A", "200", "true"])
        with open(file_b, "w", newline="", encoding="utf-8") as handle:
            writer = csv.writer(handle)
            writer.writerow(
                ["timeStamp", "elapsed", "label", "responseCode", "success", "connect"]
            )
            writer.writerow([self.BASE, 100, "B", "200", "true", 42])
        info = ingest(batch, self.db, self.parquet)
        self.assertEqual(info["rows"], 2)
        con = duckdb.connect(str(self.db), read_only=True)
        try:
            values = con.execute(
                "SELECT label, connect FROM jmeter_samples ORDER BY label"
            ).df()
        finally:
            con.close()
        self.assertEqual(values["label"].tolist(), ["A", "B"])
        self.assertTrue(pd.isna(values["connect"].iloc[0]))
        self.assertEqual(int(values["connect"].iloc[1]), 42)

    def test_quoted_commas_are_preserved(self):
        columns = [
            "timeStamp", "elapsed", "label", "responseCode", "success",
            "responseMessage",
        ]
        self._ingest(columns, [[self.BASE, 100, "A", "200", "true", "hello, world"]])
        con = duckdb.connect(str(self.db), read_only=True)
        try:
            message = con.execute(
                "SELECT response_message FROM jmeter_samples"
            ).fetchone()[0]
        finally:
            con.close()
        self.assertEqual(message, "hello, world")

    def test_versus_request_groups_by_end_time_count_and_median(self):
        columns = [
            "timeStamp", "elapsed", "latency", "label", "responseCode", "success",
        ]
        rows = [
            [self.BASE, 100, 90, "A", "200", "true"],
            [self.BASE + 200, 300, 250, "B", "200", "true"],
            [self.BASE + 1000, 500, 400, "C", "200", "true"],
        ]
        self._ingest(columns, rows)
        con = duckdb.connect(str(self.db), read_only=True)
        try:
            df = _versus_request_df(con, "elapsed", "median_response_time_ms")
        finally:
            con.close()
        values = dict(
            zip(df["requests_per_second"], df["median_response_time_ms"])
        )
        self.assertEqual(values[1], 500.0)  # one request in the interval
        self.assertEqual(values[2], 200.0)  # two requests -> median of 100/300

    def _markdown(self, sample_rows=0, generated=None, jmx_path=None):
        con = duckdb.connect(str(self.db))
        try:
            path = self.dir / "report.md"
            generate_markdown(
                con,
                path,
                sample_rows=sample_rows,
                generated=generated
                or datetime(2024, 1, 1, tzinfo=timezone.utc),
                jmx_path=jmx_path,
            )
        finally:
            con.close()
        return path.read_text(encoding="utf-8")

    def test_report_flags_response_time_spike(self):
        columns = ["timeStamp", "elapsed", "label", "responseCode", "success"]
        rows = []
        for bucket in range(20):
            elapsed = 3000 if bucket == 10 else 100
            for _ in range(2):
                rows.append([self.BASE + bucket * 60_000, elapsed, "T", "200", "true"])
        self._ingest(columns, rows)
        text = self._markdown()
        self.assertIn("# JMeter Performance Report", text)
        self.assertIn("Response Time Over Time", text)
        self.assertIn("Spike", text)
        self.assertIn("High", text)
        self.assertIn("3,000.00 ms", text)
        for phrase in ("because", "due to", "caused by", "root cause"):
            self.assertNotIn(phrase, text.lower())

    def test_report_flags_error_burst(self):
        columns = ["timeStamp", "elapsed", "label", "responseCode", "success"]
        rows = []
        for bucket in range(6):
            for index in range(10):
                failed = bucket == 3
                rows.append(
                    [
                        self.BASE + bucket * 60_000 + index,
                        100,
                        "R",
                        "500" if failed else "200",
                        "false" if failed else "true",
                    ]
                )
        self._ingest(columns, rows)
        text = self._markdown()
        self.assertIn("Failed requests", text)
        self.assertIn("100.00%", text)

    def test_report_handles_empty_jtl(self):
        columns = ["timeStamp", "elapsed", "label", "responseCode", "success"]
        self._ingest(columns, [])
        text = self._markdown()
        self.assertIn("# JMeter Performance Report", text)
        self.assertIn("No material anomalies", text)
        self.assertNotIn("{{", text)

    def test_report_is_single_markdown_with_all_sections(self):
        columns = ["timeStamp", "elapsed", "label", "responseCode", "success"]
        rows = [
            [self.BASE, 100, "A", "200", "true"],
            [self.BASE + 60_000, 120, "A", "200", "true"],
        ]
        self._ingest(columns, rows)
        text = self._markdown()
        self.assertEqual(list(self.dir.glob("*.md")), [self.dir / "report.md"])
        for heading in (
            "## 1. Executive summary",
            "## 2. Run overview",
            "## 3. Per-transaction statistics (all labels in scope)",
            "## 4. Anomalies by dashboard chart",
            "## 5. Distribution and load relationships",
            "## 6. Data quality and sampling",
        ):
            self.assertIn(heading, text)
        self.assertNotIn("## 7.", text)
        self.assertNotIn("Suggested evidence", text)
        self.assertNotIn("server CPU", text)
        self.assertNotIn("PNG", text)
        self.assertNotIn("{{", text)

    def test_report_lists_every_label_in_scope(self):
        columns = ["timeStamp", "elapsed", "label", "responseCode", "success"]
        labels = [f"L{index:02d}" for index in range(25)]
        rows = [
            [self.BASE + index * 60_000, 100, label, "200", "true"]
            for index, label in enumerate(labels)
        ]
        self._ingest(columns, rows)
        text = self._markdown()
        for label in labels:
            self.assertIn(f"| {label} |", text)
        self.assertIn("All labels in the analysis scope are listed", text)

    def test_report_ignores_ramp_edge_dips(self):
        columns = ["timeStamp", "elapsed", "label", "responseCode", "success"]
        rows = []
        for bucket in range(20):
            elapsed = 200 if bucket in (0, 19) else 1000
            rows.append([self.BASE + bucket * 60_000, elapsed, "T", "200", "true"])
        self._ingest(columns, rows)
        text = self._markdown()
        self.assertNotIn("Dip", text)

    def test_report_sampling_is_deterministic(self):
        columns = ["timeStamp", "elapsed", "label", "responseCode", "success"]
        rows = [
            [self.BASE + index * 1000, 100 + index, "A", "200", "true"]
            for index in range(100)
        ]
        self._ingest(columns, rows)
        first = self._markdown(sample_rows=50)
        second = self._markdown(sample_rows=50)
        self.assertEqual(first, second)

    def _spike_dataset(self):
        columns = ["timeStamp", "elapsed", "label", "responseCode", "success"]
        rows = []
        for bucket in range(20):
            elapsed = 3000 if bucket == 10 else 100
            for _ in range(2):
                rows.append(
                    [self.BASE + bucket * 60_000, elapsed, "T", "200", "true"]
                )
        self._ingest(columns, rows)

    def _jmx_fixture(self):
        path = self.dir / "plan.jmx"
        path.write_text(
            """<?xml version="1.0" encoding="UTF-8"?>
<jmeterTestPlan version="1.2" properties="5.0" jmeter="5.6.3">
  <hashTree>
    <TestPlan guiclass="TestPlanGui" testclass="TestPlan" testname="Synthetic Plan" enabled="true">
      <elementProp name="TestPlan.user_defined_variables" elementType="Arguments">
        <collectionProp name="Arguments.arguments"/>
      </elementProp>
    </TestPlan>
    <hashTree>
      <ThreadGroup guiclass="ThreadGroupGui" testclass="ThreadGroup" testname="Users" enabled="true">
        <elementProp name="ThreadGroup.main_controller" elementType="LoopController">
          <intProp name="LoopController.loops">1</intProp>
          <boolProp name="LoopController.continue_forever">false</boolProp>
        </elementProp>
        <stringProp name="ThreadGroup.num_threads">10</stringProp>
        <stringProp name="ThreadGroup.ramp_time">30</stringProp>
        <boolProp name="ThreadGroup.scheduler">true</boolProp>
        <stringProp name="ThreadGroup.duration">300</stringProp>
        <stringProp name="ThreadGroup.delay">5</stringProp>
      </ThreadGroup>
      <ThreadGroup guiclass="ThreadGroupGui" testclass="ThreadGroup" testname="Disabled" enabled="false">
        <stringProp name="ThreadGroup.num_threads">99</stringProp>
      </ThreadGroup>
      <kg.apc.jmeter.threads.UltimateThreadGroup testclass="kg.apc.jmeter.threads.UltimateThreadGroup" testname="Ultimate" enabled="true">
        <collectionProp name="ultimatethreadgroupdata">
          <collectionProp name="row0">
            <stringProp name="c0">5</stringProp>
            <stringProp name="c1">0</stringProp>
            <stringProp name="c2">10</stringProp>
            <stringProp name="c3">60</stringProp>
            <stringProp name="c4">10</stringProp>
          </collectionProp>
          <collectionProp name="row1">
            <stringProp name="c0">10</stringProp>
            <stringProp name="c1">30</stringProp>
            <stringProp name="c2">10</stringProp>
            <stringProp name="c3">60</stringProp>
            <stringProp name="c4">10</stringProp>
          </collectionProp>
        </collectionProp>
      </kg.apc.jmeter.threads.UltimateThreadGroup>
      <kg.apc.jmeter.timers.ThroughputShapingTimer testclass="kg.apc.jmeter.timers.ThroughputShapingTimer" testname="RPS" enabled="true">
        <collectionProp name="rps">
          <collectionProp name="step0">
            <stringProp name="c0">1</stringProp>
            <stringProp name="c1">1</stringProp>
            <stringProp name="c2">60</stringProp>
          </collectionProp>
          <collectionProp name="step1">
            <stringProp name="c0">1</stringProp>
            <stringProp name="c1">5</stringProp>
            <stringProp name="c2">60</stringProp>
          </collectionProp>
        </collectionProp>
      </kg.apc.jmeter.timers.ThroughputShapingTimer>
      <ConstantThroughputTimer testclass="ConstantThroughputTimer" testname="CT" enabled="true">
        <doubleProp name="throughput">120.0</doubleProp>
        <stringProp name="calcMode">All active threads</stringProp>
      </ConstantThroughputTimer>
      <UniformRandomTimer testclass="UniformRandomTimer" testname="Pause" enabled="true">
        <stringProp name="ConstantTimer.delay">1000</stringProp>
        <stringProp name="RandomTimer.range">100</stringProp>
      </UniformRandomTimer>
      <TestAction testclass="TestAction" testname="Think Time" enabled="true">
        <intProp name="ActionProcessor.action">1</intProp>
        <stringProp name="ActionProcessor.duration">5000</stringProp>
      </TestAction>
      <HTTPSamplerProxy testclass="HTTPSamplerProxy" testname="Home" enabled="true">
        <stringProp name="HTTPSampler.domain">example.com</stringProp>
        <stringProp name="HTTPSampler.protocol">https</stringProp>
      </HTTPSamplerProxy>
      <TransactionController testclass="TransactionController" testname="Checkout" enabled="true"/>
    </hashTree>
  </hashTree>
</jmeterTestPlan>
""",
            encoding="utf-8",
        )
        return path

    def test_parse_jmx_load_shaping_config(self):
        config = jr.parse_jmx(self._jmx_fixture())
        self.assertIsNone(config.error)
        self.assertEqual(config.test_plan, "Synthetic Plan")
        groups = {group["name"]: group for group in config.thread_groups}
        self.assertEqual(set(groups), {"Users", "Ultimate"})
        users = groups["Users"]
        self.assertEqual(users["threads"], "10")
        self.assertEqual(users["ramp_up"], "30")
        self.assertEqual(users["duration"], "300")
        self.assertEqual(users["delay"], "5")
        self.assertEqual(users["loops"], "1")
        ultimate = groups["Ultimate"]
        self.assertEqual(len(ultimate["schedule"]), 2)
        self.assertEqual(ultimate["threads"], 10.0)
        self.assertEqual(ultimate["duration"], 110.0)
        throughput = config.throughput_timers[0]
        self.assertEqual(len(throughput["steps"]), 2)
        self.assertEqual(throughput["steps"][1]["end_rps"], 5.0)
        self.assertEqual(throughput["total_duration"], 120.0)
        self.assertEqual(config.constant_timers[0]["target"], "120.0")
        timers = {(item["name"], item["type"]): item for item in config.timers}
        self.assertEqual(timers[("Pause", "Uniform Random Timer")]["delay"], "1,000 ms")
        self.assertEqual(timers[("Pause", "Uniform Random Timer")]["range"], "100 ms")
        self.assertEqual(
            timers[("Think Time", "Pause (TestAction)")]["delay"], "5,000 ms"
        )
        self.assertEqual(config.targets[0]["host"], "example.com")
        self.assertEqual(config.transaction_controllers, ["Checkout"])

    def test_report_includes_jmx_configuration(self):
        columns = ["timeStamp", "elapsed", "label", "responseCode", "success"]
        self._ingest(
            columns,
            [
                [self.BASE, 100, "A", "200", "true"],
                [self.BASE + 60_000, 120, "A", "200", "true"],
            ],
        )
        text = self._markdown(jmx_path=self._jmx_fixture())
        self.assertIn("Test plan configuration", text)
        self.assertIn("Synthetic Plan", text)
        self.assertIn("Throughput Shaping Timer", text)
        self.assertIn("Users", text)
        self.assertIn("Checkout", text)
        self.assertNotIn("No JMX was supplied", text)

    def test_jmx_auto_detection_and_malformed(self):
        jmx = self.dir / "run.jmx"
        jmx.write_text("<jmeterTestPlan/>", encoding="utf-8")
        jtl = self.dir / "run.jtl"
        jtl.write_text("timestamp,elapsed,label\n1,1,A\n", encoding="utf-8")
        self.assertEqual(jr._resolve_jmx(None, jtl), jmx)
        self.assertIsNone(jr._resolve_jmx(None, self.dir / "none.jtl"))
        bad = self.dir / "bad.jmx"
        bad.write_text("<not closed", encoding="utf-8")
        config = jr.parse_jmx(bad)
        self.assertIsNotNone(config.error)

    def test_duckdb_findings_draw_red_dots(self):
        try:
            from PIL import Image
        except ImportError:
            self.skipTest("Pillow is not installed")
        self._spike_dataset()
        con = duckdb.connect(str(self.db), read_only=True)
        marked_dir = self.dir / "marked"
        plain_dir = self.dir / "plain_marked"
        marked_dir.mkdir()
        plain_dir.mkdir()
        try:
            data = jr._collect_report_data(con, 60_000, False, 0)
            findings = jr._detect_findings(data)
            highlights = jr.build_highlights(findings).get(
                "Response Time Over Time", []
            )
            jr.chart_response_time_over_time(
                con, marked_dir, 60_000, "jmeter_transactions",
                highlights=highlights,
            )
            jr.chart_response_time_over_time(
                con, plain_dir, 60_000, "jmeter_transactions",
                highlights=None,
            )
        finally:
            con.close()

        target = np.array([255, 0, 0], dtype=np.int32)

        def count(path):
            pixels = np.asarray(
                Image.open(path).convert("RGB"), dtype=np.int32
            )
            delta = pixels - target
            return int(((delta * delta).sum(axis=2) <= 20 ** 2).sum())

        self.assertGreater(
            count(marked_dir / "response_time_over_time.png"), 50
        )
        self.assertLess(
            count(plain_dir / "response_time_over_time.png"), 10
        )

    def test_anomaly_only_skips_charts_without_findings(self):
        self._spike_dataset()
        con = duckdb.connect(str(self.db), read_only=True)
        out = self.dir / "anomaly_only"
        try:
            data = jr._collect_report_data(con, 60_000, False, 0)
            findings = jr._detect_findings(data)
            produced = jr.generate_charts(
                con, out, 60_000, False,
                highlights=jr.build_highlights(findings),
                anomaly_only=True,
            )
        finally:
            con.close()
        names = {Path(path).name for path in produced}
        self.assertTrue(names)
        self.assertIn("response_time_over_time.png", names)
        self.assertNotIn("hits_per_second.png", names)

    def test_statistics_frame_is_read_only(self):
        columns = ["timeStamp", "elapsed", "label", "responseCode", "success"]
        rows = [
            [self.BASE, 100, "A", "200", "true"],
            [self.BASE + 1000, 200, "A", "200", "true"],
            [self.BASE + 2000, 300, "A", "200", "true"],
            [self.BASE + 3000, 400, "A", "500", "false"],
        ]
        self._ingest(columns, rows)
        con = duckdb.connect(str(self.db), read_only=True)
        try:
            frame = jr._statistics_frame(con, False)
        finally:
            con.close()
        row = frame[frame["label"] == "A"].iloc[0]
        self.assertEqual(int(row["samples"]), 4)

    def test_charts_read_only_with_highlights(self):
        self._spike_dataset()
        con = duckdb.connect(str(self.db), read_only=True)
        try:
            data = jr._collect_report_data(con, 60_000, False, 0)
            findings = jr._detect_findings(data)
            highlights = jr.build_highlights(findings)
            out = self.dir / "charts_hl"
            produced = jr.generate_charts(
                con, out, 60_000, False, highlights=highlights
            )
        finally:
            con.close()
        self.assertTrue(
            any(finding.chart == "Response Time Over Time" for finding in findings)
        )
        self.assertIn(out / "response_time_over_time.png", produced)
        self.assertIn(out / "response_time_percentiles_over_time.png", produced)

    def test_highlighted_chart_has_severity_pixels(self):
        try:
            from PIL import Image
        except ImportError:
            self.skipTest("Pillow is not installed")
        import numpy as np

        self._spike_dataset()
        base = jr.Finding(
            "High", "Response Time Over Time", "Response time (avg)", "T",
            self.BASE + 10 * 60_000, self.BASE + 11 * 60_000,
            observed=3000.0, baseline=100.0, change_pct=2900.0,
            samples=2, z=8.0, direction="spike", detail="", unit=" ms",
        )
        con = duckdb.connect(str(self.db), read_only=True)
        plain = self.dir / "plain"
        plain.mkdir()
        try:
            jr.chart_response_time_over_time(
                con, plain, 60_000, "jmeter_transactions", highlights=None
            )
            rendered = {}
            for severity in ("High", "Medium", "Low"):
                out = self.dir / severity
                out.mkdir()
                finding = jr.Finding(**{**base.__dict__, "severity": severity})
                jr.chart_response_time_over_time(
                    con, out, 60_000, "jmeter_transactions",
                    highlights=[finding],
                )
                rendered[severity] = out / "response_time_over_time.png"
            unknown = self.dir / "unknown"
            unknown.mkdir()
            unknown_finding = jr.Finding(
                **{**base.__dict__, "scope": "NOT_A_LABEL"}
            )
            jr.chart_response_time_over_time(
                con, unknown, 60_000, "jmeter_transactions",
                highlights=[unknown_finding],
            )
            rendered["unknown"] = unknown / "response_time_over_time.png"
        finally:
            con.close()

        def rgb(hex_color):
            text = hex_color.lstrip("#")
            return tuple(int(text[i:i + 2], 16) for i in (0, 2, 4))

        def count(path, color, tolerance=20):
            pixels = np.asarray(
                Image.open(path).convert("RGB"), dtype=np.int32
            )
            delta = pixels - np.asarray(color, dtype=np.int32)
            return int(((delta * delta).sum(axis=2) <= tolerance ** 2).sum())

        plain_counts = {
            severity: count(
                plain / "response_time_over_time.png", rgb(color)
            )
            for severity, color in jr.SEVERITY_COLORS.items()
        }
        for severity, color in jr.SEVERITY_COLORS.items():
            self.assertLess(plain_counts[severity], 20)
            self.assertGreaterEqual(
                count(rendered[severity], rgb(color)) - plain_counts[severity],
                50,
            )
        self.assertGreaterEqual(
            count(rendered["unknown"], rgb(jr.SEVERITY_COLORS["High"]))
            - plain_counts["High"],
            50,
        )

    def test_every_chart_builder_accepts_highlights(self):
        import inspect

        for name, _, builder in jr.CHART_BUILDERS:
            self.assertIn(
                "highlights", inspect.signature(builder).parameters, name
            )

    def test_build_highlights_groups_dedupes_sorts_and_caps(self):
        items = [
            jr.Finding(
                "Low", "Latencies", "Latency (avg)", "T",
                self.BASE + index * 60_000,
                self.BASE + (index + 1) * 60_000,
                100.0, 100.0, 0.0, 1, 0.0, "spike", "",
            )
            for index in range(8)
        ]
        high = jr.Finding(
            "High", "Latencies", "Latency (avg)", "T",
            self.BASE + 20 * 60_000, self.BASE + 21 * 60_000,
            200.0, 100.0, 100.0, 1, 0.0, "spike", "",
        )
        items.extend([high, high])
        grouped = jr.build_highlights(items)
        self.assertEqual(set(grouped), {"Latencies"})
        self.assertEqual(len(grouped["Latencies"]), jr.HIGHLIGHT_MAX_WINDOWS)
        self.assertEqual(grouped["Latencies"][0].severity, "High")
        self.assertEqual(jr.build_highlights(None), {})
        self.assertEqual(jr.build_highlights([]), {})

    def test_generate_charts_routes_findings_by_chart_title(self):
        valid = jr.Finding(
            "High", "Response Time Over Time", "Response time (avg)", "T",
            self.BASE, self.BASE + 60_000,
            200.0, 100.0, 100.0, 1, 0.0, "spike", "",
        )
        bogus = jr.Finding(
            "Low", "No Such Chart", "x", "T",
            self.BASE, self.BASE + 60_000,
            1.0, 1.0, 0.0, 1, 0.0, "spike", "",
        )
        seen = {}
        saved = jr.CHART_BUILDERS

        def fake(name):
            def builder(con, out_dir, granularity, relation, highlights=None):
                seen[name] = highlights
                path = Path(out_dir) / f"{name}.png"
                path.write_bytes(b"png")
                return path
            return builder

        jr.CHART_BUILDERS = [
            (name, title, fake(name)) for name, title, _ in saved
        ]
        try:
            produced = jr.generate_charts(
                object(), self.dir, 60_000,
                highlights=jr.build_highlights([valid, bogus]),
            )
        finally:
            jr.CHART_BUILDERS = saved
        self.assertEqual(len(produced), 16)
        self.assertEqual(seen["response_time_over_time"], [valid])
        self.assertEqual(seen["hits_per_second"], [])

    def test_chart_builder_titles_cover_all_charts(self):
        titles = {title for _, title, _ in jr.CHART_BUILDERS}
        self.assertEqual(titles, set(jr.CHART_ORDER))
        self.assertEqual(len(jr.CHART_BUILDERS), 16)

    def test_module_toc_lists_every_top_level_function(self):
        source = Path(jr.__file__).read_text(encoding="utf-8")
        start = source.index("TABLE OF CONTENTS - debugging index")
        end = source.index("from __future__ import annotations", start)
        toc = source[start:end]
        missing = sorted(
            name
            for name, obj in vars(jr).items()
            if inspect.isfunction(obj)
            and obj.__module__ == jr.__name__
            and name not in toc
        )
        self.assertEqual(missing, [])

    def test_xml_input_is_rejected(self):
        path = self.dir / "results.xml.jtl"
        path.write_text(
            '<?xml version="1.0"?><testResults></testResults>', encoding="utf-8"
        )
        with self.assertRaises(ValueError):
            ingest(path, self.db, self.parquet)

    def test_missing_required_column_is_rejected(self):
        columns = ["timeStamp", "label"]
        with self.assertRaises(ValueError):
            self._ingest(columns, [[self.BASE, "A"]])

    def test_missing_input_is_rejected(self):
        with self.assertRaises(FileNotFoundError):
            ingest(self.dir / "nope.jtl", self.db, self.parquet)


def run_selftests() -> int:
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(JmeterReportTests)
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    raise SystemExit(run_selftests())
