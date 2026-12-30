// ABOUTME: Following the boards: the latest one opens when no link names one, a slow read never
// overwrites a newer pick, a failed read keeps what is on screen, and leaving stops the reads.
// The open board is read again only as often as chosen, since each read runs an Activity.

import assert from "node:assert/strict";
import { afterEach, beforeEach, describe, it, vi } from "vitest";

import { boards } from "./boards.svelte.ts";

const flush = () => vi.advanceTimersByTimeAsync(0);

/* A log of tasks created one after another: t1, t2… */
const entry = (seq, body = { type: "task_created", task_id: `t${seq}`, title: "", description: "", needs: [], labels: {} }) => ({ seq, ts: new Date(seq * 60_000).toISOString(), source: "code", identity: "code", agent: null, body });
const entries = (count) => Array.from({ length: count }, (_, i) => entry(i + 1));

function server({ log = entries(3), page = 100, delay = () => 0 } = {}) {
  const it = {
    log,
    created: "monday",
    asked: [],
    listed: 0,
    boards: async () => {
      it.listed += 1;
      return { status: "ready", more: false, boards: [{ board_id: "latest" }, { board_id: "older" }] };
    },
    boardEvents: async (id, after) => {
      it.asked.push(`${id} ${after}`);
      const wait = delay(id);
      if (wait) await new Promise((resolve) => setTimeout(resolve, wait));
      const rest = it.log.filter((event) => event.seq > after);
      return { status: "ready", board_id: id, created_at: it.created, as_of: new Date(86_400_000).toISOString(), events: rest.slice(0, page), more: rest.length > page };
    }
  };
  return it;
}

let stop = () => {};
beforeEach(() => {
  vi.useFakeTimers();
  boards.pause();
  Object.assign(boards, { list: null, log: null, unavailable: null, selected: null, task: null, label: null, listError: null, boardError: null, viewIndex: 0, following: true, playbackSpeed: 1, refreshEvery: 5 });
});
afterEach(() => {
  stop();
  vi.useRealTimers();
});

const watch = async (api, board = "a") => {
  boards.selected = board;
  stop = boards.watch(api);
  await flush();
  return api;
};

describe("the boards on screen", () => {
  it("opens the latest board, unless a link named one", async () => {
    stop = boards.watch(server());
    await flush();
    assert.equal(boards.selected, "latest");
    assert.equal(boards.log.board_id, "latest");
    stop();
    boards.open("older");
    stop = boards.watch(server());
    await flush();
    assert.equal(boards.log.board_id, "older");
  });

  it("reads a long log a page at a time, then only what is new in it", async () => {
    const api = await watch(server({ log: entries(5), page: 2 }));
    assert.deepEqual(api.asked, ["a 0", "a 2", "a 4"]);
    assert.equal(boards.board.tasks.length, 5);
    api.log = entries(6);
    await vi.advanceTimersByTimeAsync(5_000);
    assert.deepEqual(api.asked.slice(3), ["a 5"]);
    assert.equal(boards.board.tasks.length, 6);
  });

  it("reads the open board again as often as chosen, and nothing else, until left", async () => {
    boards.refreshEvery = 30;
    const api = await watch(server());
    await vi.advanceTimersByTimeAsync(90_000);
    assert.deepEqual([api.asked.length, api.listed], [4, 1]);
    boards.setRefreshEvery(300);
    await vi.advanceTimersByTimeAsync(299_000);
    assert.equal(api.asked.length, 4);
    await vi.advanceTimersByTimeAsync(1_000);
    assert.equal(api.asked.length, 5);
    stop();
    await vi.advanceTimersByTimeAsync(900_000);
    assert.equal(api.asked.length, 5);
  });

  it("reads only when asked, when set to manual", async () => {
    const api = await watch(server());
    boards.setRefreshEvery(0);
    api.log = entries(4);
    await vi.advanceTimersByTimeAsync(900_000);
    assert.deepEqual([api.asked.length, boards.total], [1, 3]);
    await boards.refresh();
    await vi.advanceTimersByTimeAsync(900_000);
    assert.deepEqual([api.asked.length, boards.total, boards.reading], [2, 4, false]);
  });

  it("waits a full interval after a read that was asked for", async () => {
    const api = await watch(server());
    await vi.advanceTimersByTimeAsync(4_000);
    await boards.refresh();
    await vi.advanceTimersByTimeAsync(4_000);
    assert.equal(api.asked.length, 2);
    await vi.advanceTimersByTimeAsync(1_000);
    assert.equal(api.asked.length, 3);
  });

  it("never reads a closed board on a timer", async () => {
    const api = await watch(server({ log: [entry(1), entry(2, { type: "board_closed", reason: null })] }));
    boards.goTo(1);
    await vi.advanceTimersByTimeAsync(60_000);
    assert.equal(api.asked.length, 1, "closed now, though not at the point on screen");
    await boards.refresh();
    assert.equal(api.asked.length, 2);
  });

  it("drops a slow read of what was open before", async () => {
    await watch(server({ delay: (id) => (id === "slow" ? 1_000 : 0) }), "slow");
    boards.open("quick");
    await vi.advanceTimersByTimeAsync(1_500);
    assert.equal(boards.log.board_id, "quick");
  });

  it("keeps the board it has when a read fails or its worker is away, and recovers", async () => {
    const flaky = await watch(server());
    const { boardEvents } = flaky;
    for (const [fails, says] of [
      [() => Promise.reject(new Error("server down")), "server down"],
      [async () => ({ status: "no_worker", task_queue: "agents" }), "no worker on agents answered"]
    ]) {
      flaky.boardEvents = fails;
      await vi.advanceTimersByTimeAsync(5_000);
      assert.deepEqual([boards.board.tasks.length, boards.boardError], [3, says]);
    }
    flaky.boardEvents = boardEvents;
    await vi.advanceTimersByTimeAsync(5_000);
    assert.equal(boards.boardError, null);
  });

  it("starts over when another board has taken the name", async () => {
    const api = await watch(server());
    boards.goTo(1);
    Object.assign(api, { created: "tuesday", log: entries(2) });
    await vi.advanceTimersByTimeAsync(5_000);
    assert.deepEqual([boards.total, boards.viewIndex, boards.following], [2, 2, true]);
  });

  it("forgets the task, label and place of the board it leaves", async () => {
    await watch(server());
    boards.openTask("t1");
    boards.label = "area=api";
    boards.goTo(1);
    boards.open("older");
    assert.deepEqual([boards.task, boards.label, boards.board, boards.following], [null, null, null, true]);
  });
});

describe("stepping through a board", () => {
  it("shows it as it stood, and stays there while it grows, until sent back to the end", async () => {
    const api = await watch(server());
    boards.goTo(2);
    assert.deepEqual([boards.board.tasks.length, boards.board.as_of], [2, entry(2).ts]);
    api.log = entries(5);
    await vi.advanceTimersByTimeAsync(5_000);
    assert.deepEqual([boards.total, boards.viewIndex, boards.board.tasks.length], [5, 2, 2]);
    boards.jumpToLive();
    api.log = entries(6);
    await vi.advanceTimersByTimeAsync(5_000);
    assert.equal(boards.board.tasks.length, 6);
    assert.equal(boards.board.as_of, new Date(86_400_000).toISOString(), "ages run on at the end");
  });

  it("plays from the start to the end, at the speed set, and follows from there", async () => {
    await watch(server({ log: entries(4) }));
    boards.play();
    assert.deepEqual([boards.viewIndex, boards.playing], [0, true]);
    await vi.advanceTimersByTimeAsync(1_400);
    assert.equal(boards.viewIndex, 2);
    boards.stepPlaybackSpeed(1);
    await vi.advanceTimersByTimeAsync(700);
    assert.deepEqual([boards.viewIndex, boards.playing, boards.following], [4, false, true]);
  });

  it("steps between events, a task's moves and a task's endings", async () => {
    const comment = { type: "comment_posted", task_id: "t1", comment_id: "c", text: "" };
    const done = { type: "task_finished", task_id: "t1", outcome: "done", summary: "" };
    await watch(server({ log: [entry(1), entry(2, comment), entry(3, done), entry(4, comment)] }));
    const go = (step) => (boards[step](), boards.viewIndex);
    assert.deepEqual(["stepBack", "previousStep", "previousTurn", "nextStep", "nextTurn", "nextTurn"].map(go), [3, 1, 0, 1, 3, 4]);
  });
});
