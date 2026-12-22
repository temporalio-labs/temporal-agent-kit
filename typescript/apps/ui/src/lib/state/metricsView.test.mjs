// ABOUTME: The metrics panes' arithmetic: axis tops, labels for buckets and histogram bins, a
// tool's calls by outcome, log positions, and model colours that follow the model, not its rank.

import assert from "node:assert/strict";
import { describe, it } from "vitest";

import {
  binLabel,
  bucketLabel,
  bucketSpan,
  cacheShare,
  compact,
  dollars,
  labelledColumns,
  logBounds,
  logPosition,
  logTicks,
  agentSeries,
  modelSeries,
  niceCeiling,
  OTHER,
  percent,
  seconds,
  toolOutcomes
} from "./metricsView.ts";

const tokens = (uncached, cached = 0, output = 0, reasoning = 0) => ({ uncached, cached, output, reasoning });
const model = (name, total, calls = 1) => ({ model: name, calls, unreported_calls: 0, tokens: tokens(total), latency: null, cost_usd: null, price_error: null });

describe("an axis", () => {
  it("tops out at the next 1, 2, 2.5 or 5 times a power of ten", () => {
    assert.deepEqual([0, 0.3, 1, 7, 11, 21, 240, 260, 4_100].map(niceCeiling), [1, 0.5, 1, 10, 20, 25, 250, 500, 5_000]);
  });

  it("names about six columns, the last always", () => {
    assert.deepEqual([...labelledColumns(31)].sort((a, b) => a - b), [0, 6, 12, 18, 24, 30]);
    assert.deepEqual([...labelledColumns(3)].sort(), [0, 1, 2]);
    assert.equal(labelledColumns(0).size, 0);
  });

  it("names a bucket by its hour, its weekday and hour, or its day", () => {
    const start = Date.UTC(2026, 11, 3, 14) / 1000;
    assert.equal(bucketLabel(start + 300, 60, "UTC"), "2:05 PM");
    assert.equal(bucketSpan(start + 300, 60, "UTC"), "Dec 3, 2:05 PM – 2:06 PM");
    assert.equal(bucketLabel(start, 3_600, "UTC"), "2 PM");
    assert.equal(bucketLabel(start, 6 * 3_600, "UTC"), "Thu, 2 PM");
    assert.equal(bucketLabel(start, 86_400, "UTC"), "Dec 3");
    assert.equal(bucketSpan(start, 3_600, "UTC"), "Dec 3, 2 PM – 3 PM");
    assert.equal(bucketSpan(start, 7 * 86_400, "UTC"), "Dec 3 – Dec 10");
  });
});

describe("a figure", () => {
  it("reads at a glance", () => {
    assert.equal(compact(950), "950");
    assert.equal(compact(12_345), "12.3K");
    assert.equal(dollars(null), "—");
    assert.equal(dollars(12.345), "$12.35");
    assert.equal(dollars(0.0421), "$0.042");
    assert.equal(dollars(0.00042), "$0.0004");
    assert.equal(percent(0.004), "<1%");
    assert.equal(percent(null), "—");
    assert.deepEqual([0.0123, 2.44, 18.4, 200, 3_900].map(seconds), ["12ms", "2.4s", "18s", "3m 20s", "1h 05m"]);
  });

  it("takes the cache's share of input only", () => {
    assert.equal(cacheShare(tokens(300, 100, 999)), 0.25);
    assert.equal(cacheShare(tokens(0, 0, 10)), null);
  });
});

describe("the turn time histogram", () => {
  const bins = [{ upper_seconds: 1, turns: 1 }, { upper_seconds: 2.5, turns: 2 }, { upper_seconds: null, turns: 3 }];

  it("names each bin by its range, the last open", () => {
    assert.deepEqual([0, 1, 2].map((i) => binLabel(bins, i)), ["≤ 1.0s", "1.0s – 2.5s", "> 2.5s"]);
  });
});

describe("a tool's calls", () => {
  it("count those that never ran apart from the ones that failed", () => {
    const tool = { tool_name: "refund", calls: 10, ok: 6, errors: 1, cancelled: 1, latency: null, top_error: null };
    assert.deepEqual(toolOutcomes(tool), { ok: 6, errors: 1, cancelled: 1, didNotRun: 2 });
  });
});

describe("a log axis", () => {
  it("spans whole powers of ten around every value", () => {
    assert.deepEqual(logBounds([0.2, 35]), { min: 0.1, max: 100 });
    assert.deepEqual(logBounds([]), { min: 0.1, max: 10 });
    assert.deepEqual(logTicks(0.1, 100), [0.1, 1, 10, 100]);
    assert.equal(logPosition(1, 0.1, 100), 1 / 3);
    assert.equal(logPosition(1_000, 0.1, 100), 1);
  });
});

describe("the models' colours", () => {
  it("go by name among the five most used, the rest folding into Other", () => {
    const models = ["f", "e", "d", "c", "b", "a"].map((name, i) => model(name, 100 - i));
    const { byModel, series } = modelSeries(models);
    assert.deepEqual(series.map((s) => s.key), ["b", "c", "d", "e", "f", "other"]);
    assert.equal(byModel.get("a"), OTHER);
    assert.equal(byModel.get("b").color, "var(--series-1)");
  });

  it("stay with a model when another overtakes it", () => {
    const before = modelSeries([model("x", 10), model("y", 5)]).byModel;
    const after = modelSeries([model("x", 5), model("y", 10)]).byModel;
    assert.equal(before.get("x").color, after.get("x").color);
  });
});

describe("the agent types' colours", () => {
  it("go to the five with the most turns, by name, the rest folding into one", () => {
    const agents = ["f", "e", "d", "c", "b", "a"].map((name, i) => ({ agent_type: name, turns: 100 - i }));
    const { byAgent, series } = agentSeries(agents);
    assert.deepEqual(series.map((s) => s.label), ["b", "c", "d", "e", "f", "Other agents"]);
    assert.equal(byAgent.get("a").key, "other");
  });
});
