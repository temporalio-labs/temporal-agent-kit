# Schedules view

Dec 30, 2026. A place in the Agent Kit console for seeing, creating and changing the schedules that start agents. It is its own feature and doesn't depend on boards.

**Mock: [Agent Kit schedules view](https://claude.ai/artifact/WeP5hMvPTipk6HfJP82tLC).** Jason approved the first three screens on Dec 30 after several rounds of comments, then asked for the end of a schedule's life to be added. He hasn't reviewed that part yet. The controls work, and the schedules, agents and handlers in it are made up. It has five screens:

1. **Schedules.** The list, with each schedule's past and upcoming runs drawn in its row, and a pane for the open schedule.
2. **A schedule that stopped starting runs.** An old run is still open, so every later one is skipped.
3. **New schedule.** The form, which is also used for editing. It includes when the schedule ends.
4. **A schedule that will run out.** The pane says when it ends.
5. **Deleting a schedule.** The confirmation, which offers pausing instead.

It uses the console's own styles, from `typescript/apps/ui` at `3ffb5c3`.

## Decided

- **Which schedules.** Only those that start a registered agent, not every schedule in the namespace.
- **Filtering.** List all schedules and filter them in the Agent Kit server. Jason expects no namespace to have more than 1,000, which is one page.
- **The form follows the agent's schema.** Picking an agent shows its init data fields. Picking a message handler shows that handler's input fields. Nothing is specific to boards.
- **Init data and first message are separate,** in the form and in the pane, because the agent gets them separately: init data goes to `@agent.init`, and the first message is `initial_message` in `AgentConfig`.
- **The pane shows** init data, the handler and its payload, agent, task queue, overlap setting, idle timeout, created, last changed, time zone and recent runs.
- **Closing a stuck run and setting an idle timeout are separate actions.** Someone may want to close a single run without changing the schedule.
- **No schedule history.** Temporal keeps only a schedule's current version, and Agent Kit won't work around that.
- **Schedules can end.** The form offers never, on a date, or after a number of runs. The pane shows when a schedule will run out.
- **Pausing can carry a note,** shown on the paused schedule. Deleting asks first.

## How a schedule ends

| State | In the list? | Runs already open | Can it come back? |
| --- | --- | --- | --- |
| Paused | Yes, for as long as it's paused | Carry on | Yes, by resuming. Missed runs aren't caught up |
| Ended: its end date passed or its runs are used up | For about a week, then Temporal removes it | Carry on | Yes, if edited or paused before it's removed |
| Deleted | No | Carry on | No, but the ID can be used again |

"Run now" still works on a paused or ended schedule. The week is the server's default of 7 days after the last activity. It can't be set per schedule, and Temporal doesn't guarantee the exact time.

## Where the data comes from

| What | Source |
| --- | --- |
| The list: workflow type, timing, end date, paused state, note, next runs | `client.list_schedules()`, up to 1,000 a call. Temporal can't filter it by the workflow type a schedule starts |
| First message, init data, task queue, overlap setting, idle timeout, runs left, created, last changed | One `describe()` when a schedule is opened. It doesn't count toward the visibility limit |
| Recent runs in the pane | One visibility query: `TemporalScheduledById = '<schedule ID>'`. Temporal sets this on every run a schedule starts, and it needs no registration |
| Past runs in the list | One shared query for all schedules, `TemporalScheduledById IS NOT NULL` with a time window. One call per 1,000 runs |
| Upcoming runs in the list, and the form's next runs | Worked out by the Agent Kit server from the schedule's timing |
| "Skipping" status | A run still open after the next one was due, on a schedule set to skip |
| Form fields | `GET /api/agents`, which already returns each agent's init data and handler schemas. New experiment's `SchemaForm` can draw them |

The queries were run on a local dev server (Temporal Server 1.32.2, Python SDK 1.35.0) and work as described. Running them also showed that:

- Temporal doesn't return a cron expression's text, only the calendar ranges it stands for. The server rebuilds an expression from those, so one that names a single time of day reads back as days and a time.
- A paused schedule still reports its next times, so the view hides them.
- A schedule reports no next times once it has ended, which is how the view knows.
- The list doesn't say how many runs are left, so a row can draw upcoming runs past the last one. The pane is exact.

## Things to know when building it

- **Task queue in the list.** The filter should match the agent's task queue as well as its type, so deployments sharing a namespace don't see each other's schedules. The list doesn't return the queue. Agent Kit saves it in the schedule's memo at creation, and uses `describe()` for schedules created elsewhere. The SDK can't change a memo on an edit, so the memo also names the workflow type: one saved for another agent is ignored.
- **Rate limit.** Temporal Cloud allows 30 visibility calls a second for each namespace, and listing schedules counts. Viewers should share one cached result.
- **Editing.** An edit updates the same schedule and only affects later runs. A run that is already open keeps its old settings. The schedule ID can't change.
- **Idle timeout.** If the schedule sets none, the agent's own default applies, and the console can't see what that is. The form and pane call this "Agent's default".
- **Last changed.** Temporal's newer scheduler also updates it when someone pauses, resumes or presses "Run now". The older one only does so for edits.
- **Agents registered without a schema.** There is nothing to build a form from. New experiment leaves them out, and this form should too.
- **Retention.** Closed runs disappear once the namespace's retention period passes.
- **The note.** Each schedule has one note field. Pausing and resuming both overwrite it, and so does Temporal when it pauses a schedule after a failure. If Agent Kit passes no note, the Python SDK writes "Paused via Python SDK", so Agent Kit should always send its own text. The view shows the note only while a schedule is paused.
- **Runs left.** Skipped runs and "Run now" don't count toward the limit.
- **Left out for now:** pausing automatically after a failure, and backfilling missed runs. Temporal supports both.

## Open

- Should all runs of one schedule share a board identity? Under the boards design each run is a new session, so a scheduled coordinator would become `coordinator-2`, `coordinator-3` and so on, and mentions of `coordinator` would go to the first run.
- Should scheduled sessions be marked in the main sessions list, with a filter to hide them? They already appear there, and a frequent schedule could crowd out sessions people started.