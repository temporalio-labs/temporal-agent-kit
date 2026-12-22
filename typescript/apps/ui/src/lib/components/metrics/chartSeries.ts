import { TOKEN_CATEGORY_STYLES } from "$lib/components/flow/usageChart";
import { OUTCOME_COLORS, type Series } from "$lib/state/metricsView";

/* The series the metrics charts share. */

/** The token categories in the usage chart's own colours, input at the bottom. */
export const TOKEN_SERIES: Series[] = [
  { key: "uncached", label: "input", color: TOKEN_CATEGORY_STYLES.uncached.color },
  { key: "cached", label: "cached input", color: TOKEN_CATEGORY_STYLES.cached.color },
  { key: "output", label: "output", color: TOKEN_CATEGORY_STYLES.output.color },
  { key: "reasoning", label: "reasoning", color: TOKEN_CATEGORY_STYLES.thought.color }
];

export const TOOL_SERIES: Series[] = [
  { key: "ok", label: "finished", color: OUTCOME_COLORS.ok },
  { key: "errors", label: "failed", color: OUTCOME_COLORS.error }
];
