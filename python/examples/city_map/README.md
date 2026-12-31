# City map

A crew of agents draws one illustrated map of a city together, each a few tiles of it. You name the
city, real or made up. A planner looks it up, lays it out and starts the artists and a critic, who
share a [board](../../../docs/guides/boards.md). Roads, rivers and shores run across the tiles' edges,
so the artists have to agree on where they meet, and you can see it when they don't.

The planner says what is on each tile, and leaves how tiles meet to their artists. They look up who has
the tiles beside theirs and work it out in the tasks' comments, before the critic sees the map.

The planner uses `gemini-4-neon` and the others `gemini-helium`, all with Google Search.

## Run it

Put `GEMINI_API_KEY` in the repo's `.env.local`, then from the repo root:

```bash
just temporal        # in its own terminal
just dev city_map    # the console, the worker and the map's page
```

Open the console at <http://localhost:8000> and the map at <http://127.0.0.1:5175>, side by side. Start
a **City Map Planner** session and say, for example:

> Draw San Francisco at golden hour.

In the console's **boards** place, open the board named after that session. Set its Refresh to 5 seconds
to follow it closely.

- **Draw a larger map**, up to 12 by 12 tiles: "Draw Tokyo at night, 6 by 8." Each tile takes an artist
  several model calls, so a 12 by 12 map is 36 times the work of a 2 by 2 one.
- **Ask for a change** in the planner's session: "Add a sea monster in the bay, half on each tile."
- **Stop the worker** with Ctrl-C while the artists draw, and start it again: they go on from where they
  were.
- **Replay it:** the map's page and the console's board each have a bar to step back through what
  happened.

## How it works

- [`workflow.py`](workflow.py): the planner, and the one agent class behind the artists and the critic.
  `Mind` is the model loop they share.
- [`prompts.py`](prompts.py): what each of them is told, including how to draw.
- [`tools.py`](tools.py): `plan_city`, `start_crew`, `draw_tile` and `look_at_map`. The last two show the
  model a picture of the map as it is now.
- [`art.py`](art.py): what makes tiles by different artists look like one map. A color that isn't in the
  map's palette becomes the nearest one that is, and a drawing shares a set of stamps (trees, houses, boats), and declares what crosses its edges.
  `draw_tile` compares both sides of each edge, and tells the artist what doesn't join.
- [`gallery.py`](gallery.py): every drawing is kept as a file, in `~/.temporal-agent-kit/city-map` or
  `CITY_MAP_DIR`. The page ([`page.py`](page.py)) reads them, so it has to run on the worker's machine.
