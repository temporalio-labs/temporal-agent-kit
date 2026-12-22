// ABOUTME: Renders the metrics panes on a month of made-up deployment: the headline figures and the
// charts over time, each model's cost and tokens, each tool's outcomes and errors, and the sessions
// worth opening. Each pane says why there is nothing to draw when no worker has exported yet, the
// sink is in another schema version, cannot be read or has no metrics, no worker answers, or none is configured.

import assert from "node:assert/strict";
import { render } from "svelte/server";
import { beforeEach, describe, it } from "vitest";

import { metricsFixture } from "$lib/mock/metricsScenario.ts";
import { metrics } from "$lib/state/metrics.svelte.ts";
import ColumnChart from "./ColumnChart.svelte";
import MetricsActivity from "./MetricsActivity.svelte";
import MetricsSessions from "./MetricsSessions.svelte";
import MetricsTools from "./MetricsTools.svelte";
import StackBar from "./StackBar.svelte";

const NOW = Date.UTC(2026, 11, 21, 12) / 1000;
const html = (component, props = {}) => render(component, { props }).body;

describe("the metrics panes on a month of sessions", () => {
  beforeEach(() => {
    metrics.window = "30d";
    metrics.chartStyle = "lines";
    metrics.error = null;
    metrics.loading = false;
    metrics.hovered = null;
    metrics.report = metricsFixture("30d", NOW);
  });

  it("leads Activity with the window's figures, then its charts over its days, models' included", () => {
    const body = html(MetricsActivity);
    for (const label of ["Sessions", "Turns", "Model calls", "Tokens", "Cost", "Tool errors", "Turn time"]) {
      assert.match(body, new RegExp(`>${label}<`), `${label} is missing from the headline`);
    }
    assert.match(body, />172</, "172 sessions");
    const charts = ["Tokens", "Cost", "Turns", "Tool calls", "Turn time by agent type", "Tokens by model", "Cost by model"];
    for (const title of charts) assert.match(body, new RegExp(`class="title[^"]*">${title}<`));
    assert.equal(body.match(/<figure class="chart/g)?.length, charts.length);
    assert.equal(body.match(/class="column[ "]/g)?.length, charts.length * 31, "a column a day on each chart");
    assert.match(body, /data-tip="[^"]*tokens\n[^"]*cached/, "a column's tip reads its figures");
    assert.match(body, /<table class="visually-hidden">/);
  });

  it("orders the window picker and marks the window on screen", () => {
    const body = html(MetricsActivity);
    assert.match(body, /aria-label="Window"[\s\S]*?1h[\s\S]*?24h[\s\S]*?7 days[\s\S]*?aria-pressed="true"[^>]*>[\s\S]*?30 days/);
    assert.doesNotMatch(body, />\s*All\s*</, "30 days is the longest window");
  });

  it("draws lines until bars are picked, then stacked bars and each model's breakdown", () => {
    const lines = html(MetricsActivity);
    assert.match(lines, /aria-label="Chart style"[\s\S]*?aria-pressed="true"[^>]*>[\s\S]*?Lines[\s\S]*?aria-pressed="false"[^>]*>[\s\S]*?Bars/);
    assert.ok((lines.match(/<polyline/g)?.length ?? 0) >= 4 + 1 + 1 + 2 + 3 + 3, "a line a series on every chart");
    assert.doesNotMatch(lines, /class="stack/);
    assert.doesNotMatch(lines, /aria-label="Cost by model"/, "no breakdown while lines are on");
    metrics.chartStyle = "bars";
    const bars = html(MetricsActivity);
    assert.doesNotMatch(bars, /<polyline/);
    assert.match(bars, /class="stack/);
    assert.match(bars, /class="group/, "turn times stand side by side: medians don't add up");
    assert.doesNotMatch(bars, />Tokens by model</);
    assert.doesNotMatch(html(MetricsSessions, { onOpenSession() {} }), /Chart style/, "the histogram stays bars");
  });

  it("marks the hovered moment on every chart over time", () => {
    assert.doesNotMatch(html(MetricsActivity), /class="column[^"]*marked/);
    metrics.hovered = String(metrics.report.activity[3].start);
    const body = html(MetricsActivity);
    assert.equal(body.match(/class="column[^"]*marked/g)?.length, 7, "one column on each of the seven charts");
    assert.doesNotMatch(html(MetricsSessions), /class="column[^"]*marked/, "a histogram's bins are not moments");
  });

  it("says on each chart that a new report is being read, over the last one", () => {
    assert.doesNotMatch(html(MetricsActivity), /Reading…/);
    metrics.loading = true;
    const body = html(MetricsActivity);
    assert.equal(body.match(/class="reading/g)?.length, 7);
    assert.match(body, /class="scroll[^"]*stale/);
    assert.match(body, /<polyline/, "the last report stays on screen");
    assert.match(html(MetricsTools), /class="scroll[^"]*stale/);
  });

  it("times each agent type's turns from the message that opened them", () => {
    const body = html(MetricsActivity);
    for (const agent of ["SupportAgent", "ResearchAgent", "AnalystAgent", "CodeReviewer", "WebReader"]) {
      assert.match(body, new RegExp(`<li[^>]*><span class="swatch[^"]*"[^>]*></span>${agent}</li>`), `${agent} has a line`);
    }
    assert.match(body, /data-tip="[^"]*\nSupportAgent: median [\dms.]+, p95 [\dms. ]+ \(\d+ turns\)/);
  });

  it("counts the last hour by the minute", () => {
    metrics.window = "1h";
    metrics.report = metricsFixture("1h", NOW);
    const body = html(MetricsActivity);
    assert.equal(body.match(/class="column[ "]/g)?.length, 7 * 60);
    assert.match(body, /data-tip="Dec \d+, \d+:\d\d [AP]M – \d+:\d\d [AP]M/);
  });

  it("shows each model's cost share, tokens by kind and call time with bars", () => {
    metrics.chartStyle = "bars";
    const body = html(MetricsActivity);
    for (const name of ["anthropic/claude-sonnet-4-5", "google/gemini-2.5-pro", "openai/gpt-4o-mini"]) {
      assert.match(body, new RegExp(`class="name mono[^"]*"[^>]*>${name.replace(/[/.-]/g, "\\$&")}<`));
    }
    assert.match(body, /aria-label="Cost by model"/);
    assert.match(body, /var\(--series-1\)/);
    assert.match(body, /[\d.]+s · p95 [\d.]+s/);
    assert.match(body, /data-tip="[^"]*call time\nmedian [\d.]+s\np95/);
  });

  it("shows approvals, then each tool's outcomes and the error it raises most", () => {
    const body = html(MetricsTools);
    assert.match(body, />Approvals</);
    assert.match(body, /asked · \d+% denied/);
    assert.match(body, />fetch_url</);
    assert.match(body, /class="error mono[^"]*"[^>]*>HTTP 404</);
    assert.match(body, /didn't run \(denied or waiting\)/);
  });

  it("lists the sessions worth opening, each a button that opens it", () => {
    const body = html(MetricsSessions, { onOpenSession() {} });
    assert.match(body, />Turn time</);
    assert.match(body, />Agent types</);
    assert.match(body, />WebReader</);
    assert.match(body, /runs as a subagent/);
    assert.match(body, />Most tokens</);
    assert.match(body, />Slowest turns</);
    const opens = body.match(/<button type="button" class="row open[^"]*"/g) ?? [];
    assert.ok(opens.length >= 10, `only ${opens.length} sessions to open`);
    assert.doesNotMatch(body, /class="row open[^"]*"[^>]*disabled/);
    assert.doesNotMatch(body, /<button[^>]*class="row open[^"]*"[^>]*>(?:(?!<\/button>)[\s\S])*tabindex="0"/, "nothing focusable inside a row's button");
  });
});

describe("the metrics panes with nothing to draw", () => {
  beforeEach(() => {
    metrics.error = null;
    metrics.loading = false;
  });

  it("say no worker has exported yet, and how to fill the sink", () => {
    metrics.report = { status: "no_events", source: "/home/me/.temporal-agent-kit/events" };
    for (const pane of [MetricsActivity, MetricsTools, MetricsSessions]) {
      const body = html(pane);
      assert.match(body, /class="empty-state[ "]/);
      assert.match(body, /No events exported yet/);
      assert.match(body, /seed_metrics_lake/);
    }
  });

  it("say the sink is in another schema version rather than read it", () => {
    metrics.report = { status: "schema_mismatch", source: "lake", stored_version: "aaaaaaaaaaaaaaaa", worker_version: "bbbbbbbbbbbbbbbb" };
    const body = html(MetricsActivity);
    assert.match(body, /class="callout-warning"/);
    assert.match(body, /another sink schema version/);
    assert.doesNotMatch(body, /<figure/);
  });

  it("say why a sink could not be read", () => {
    metrics.report = { status: "unreadable", source: "ducklake:postgres:…", error: "connection refused" };
    assert.match(html(MetricsTools), /could not be read from[\s\S]*?<span class="mono">connection refused/);
  });

  it("say no queue is set, no worker answers on it, or its sink has no metrics to give", () => {
    metrics.report = { status: "not_configured" };
    assert.match(html(MetricsActivity), /No metrics task queue is set[\s\S]*\[metrics\]/);
    metrics.report = { status: "no_worker", task_queue: "metrics-queue" };
    assert.match(html(MetricsActivity), /No worker is reading metrics[\s\S]*metrics-queue/);
    metrics.report = { status: "unsupported", source: "WarehouseSink" };
    assert.match(html(MetricsActivity), /has no metrics[\s\S]*WarehouseSink/);
  });

  it("say they are reading before the first report arrives", () => {
    metrics.report = null;
    assert.match(html(MetricsSessions), /Reading the metrics…/);
    metrics.loading = true;
    const body = html(MetricsActivity);
    assert.equal(body.match(/<figure class="chart[^>]*aria-busy="true"/g)?.length, 5, "its charts, empty and loading");
    assert.equal(body.match(/class="reading/g)?.length, 5);
    assert.doesNotMatch(body, /class="scroll[^"]*stale/);
  });
});

describe("a chart", () => {
  const series = [
    { key: "a", label: "first", color: "red" },
    { key: "b", label: "second", color: "blue" }
  ];

  it("stacks its parts bottom up on an axis from zero to a round top, with a legend for two series", () => {
    const body = html(ColumnChart, {
      title: "Things",
      columns: [
        { key: "1", label: "Mon", tip: "Mon", parts: [3, 1] },
        { key: "2", label: "Tue", tip: "Tue", parts: [0, 0] }
      ],
      series,
      format: String
    });
    assert.match(body, /<span>5<\/span> <span>2.5<\/span> <span>0<\/span>/);
    assert.match(body, /class="stack[^"]*" style="height: 80%;"/);
    assert.match(body, /class="legend[ "]/);
    assert.equal(body.match(/class="part[ "]/g)?.length, 2, "an empty column draws no parts");
  });

  it("breaks a line where a series has no value, and dots a value alone between breaks", () => {
    const body = html(ColumnChart, {
      title: "Gaps",
      columns: [1, 2, null, 4, null].map((v, i) => ({ key: String(i), label: String(i), tip: "", parts: [v] })),
      series: series.slice(0, 1),
      format: String,
      style: "lines"
    });
    assert.equal(body.match(/<polyline/g)?.length, 1, "0 and 1 joined; 3 alone");
    assert.match(body, /points="0.5,80 1.5,60"/, "on an axis from 0 to 5");
    assert.equal(body.match(/class="dot/g)?.length, 1);
    assert.match(body, /<td>—<\/td>/, "the table says there is no value");
  });

  it("draws one series without a legend", () => {
    const body = html(ColumnChart, { title: "One", columns: [{ key: "1", label: "x", tip: "x", parts: [1] }], series: series.slice(0, 1), format: String });
    assert.doesNotMatch(body, /class="legend[ "]/);
  });

  it("draws a bar its share of the list's largest", () => {
    const body = html(StackBar, { label: "x", max: 200, format: String, parts: [{ key: "a", label: "a", value: 50, color: "red" }] });
    assert.match(body, /style="width: 25%;"/);
    assert.match(body, /role="img" tabindex="0"/);
    assert.doesNotMatch(html(StackBar, { label: "x", max: 1, still: true, format: String, parts: [] }), /tabindex/);
  });
});
