<script lang="ts" module>
  export interface BarPart {
    key: string;
    label: string;
    value: number;
    color: string;
  }
</script>

<script lang="ts">
  /**
   * One row's horizontal bar on the scale its list shares: its parts side by side from the left,
   * a hairline of surface between them, its length `total / max` of the track. Focusable, and its
   * tip reads every part.
   */
  interface Props {
    parts: BarPart[];
    /** The list's largest total, which fills the track. */
    max: number;
    format: (value: number) => string;
    /** What the bar is of, leading its tip. */
    label: string;
    /** Drawn only, for a bar inside a control whose own text says its figures. */
    still?: boolean;
  }

  let { parts, max, format, label, still = false }: Props = $props();

  const total = $derived(parts.reduce((sum, part) => sum + part.value, 0));
  const tip = $derived(
    [label, ...parts.filter((part) => part.value > 0).map((part) => `${part.label}: ${format(part.value)}`)].join("\n")
  );
</script>

<!-- svelte-ignore a11y_no_noninteractive_tabindex -->
<span
  class="track"
  role={still ? undefined : "img"}
  tabindex={still ? undefined : 0}
  data-tip={still ? undefined : tip}
  data-tip-align={still ? undefined : "start"}
  aria-label={still ? undefined : tip}
  aria-hidden={still ? "true" : undefined}
>
  {#if total > 0 && max > 0}
    <span class="bar" style:width={`${Math.max(0.5, (total / max) * 100)}%`}>
      {#each parts as part (part.key)}
        {#if part.value > 0}<span class="part" style:flex-grow={part.value} style:background={part.color}></span>{/if}
      {/each}
    </span>
  {/if}
</span>

<style>
  .track {
    display: flex;
    align-items: center;
    min-width: 0;
    height: 14px;
    outline: none;
  }

  .bar {
    display: flex;
    gap: 1px;
    height: 10px;
    min-width: 2px;
  }

  .part {
    flex-basis: 0;
    min-width: 1px;
  }

  .track:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 1px;
  }

  @media (hover: hover) and (pointer: fine) {
    .track:hover .bar {
      filter: brightness(1.15);
    }
  }
</style>
