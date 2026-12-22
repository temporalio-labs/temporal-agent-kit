// ABOUTME: The metrics panes' shared report: one load for the first pane, a window that every pane
// follows, and a slow load for an old window that never overwrites a newer one.

import assert from "node:assert/strict";
import { beforeEach, describe, it } from "vitest";

import { metrics } from "./metrics.svelte.ts";

const ready = (window) => ({ status: "ready", window });

function api(delays = {}) {
  const asked = [];
  return {
    asked,
    metrics(window) {
      asked.push(window);
      return new Promise((resolve) => setTimeout(() => resolve(ready(window)), delays[window] ?? 0));
    }
  };
}

describe("the metrics report", () => {
  beforeEach(() => {
    metrics.report = null;
    metrics.window = "7d";
    metrics.error = null;
    metrics.loading = false;
  });

  it("draws lines until bars are picked", () => {
    assert.equal(metrics.chartStyle, "lines");
  });

  it("loads once for the panes that open together", async () => {
    const server = api();
    metrics.ensure(server);
    metrics.ensure(server);
    await new Promise((resolve) => setTimeout(resolve, 5));
    assert.deepEqual(server.asked, ["7d"]);
    assert.equal(metrics.report.window, "7d");
  });

  it("keeps the window picked last when an earlier load answers after it", async () => {
    const server = api({ "24h": 30, "30d": 0 });
    metrics.setWindow(server, "24h");
    metrics.setWindow(server, "30d");
    await new Promise((resolve) => setTimeout(resolve, 50));
    assert.equal(metrics.window, "30d");
    assert.equal(metrics.report.window, "30d");
    assert.equal(metrics.loading, false);
  });

  it("keeps the last report when a reload fails, and says why", async () => {
    metrics.report = ready("7d");
    await metrics.load({ metrics: () => Promise.reject(new Error("server down")) });
    assert.equal(metrics.report.window, "7d");
    assert.equal(metrics.error, "server down");
  });
});
