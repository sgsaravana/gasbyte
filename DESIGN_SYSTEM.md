---
name: "GasByte"
description: "A high-clarity, technical design system for a self-hosted open-source BI connector and data pipeline platform."
---

## Overview

GasByte is a self-hosted, open-source BI connector tool built for data engineers, platform teams, and analytics engineers who manage EL/ELT pipelines across Postgres, Snowflake, BigQuery, S3, and SaaS APIs. The interface prioritizes operational clarity over marketing gloss: engineers should be able to spot a failing sync, inspect schema drift, or trace a stack trace in seconds without visual fatigue.

The visual language blends **Modern Technical** precision with **Utilitarian Minimalism**—crisp 1px structural borders, tonal surface hierarchy, tabular monospace figures for throughput and timestamps, and restrained semantic color reserved strictly for pipeline state and primary actions. Light mode is the default workspace polarity for daytime clarity, paired with a deliberate, low-glare dark mode for extended log inspection and terminal-adjacent workflows.

## Colors

The palette is anchored in **Cobalt Blue** for primary actions and active navigation, paired with **Pipeline Teal** for data-flow accents and connector metadata. **Warm Amber** serves as the tertiary highlight for schema changes and non-blocking warnings, while **Cool Slate** neutrals keep dense tables and configuration forms legible.

- **Primary (Cobalt Blue):** Drives primary CTAs (`Test connection`, `Trigger sync`), active navigation indicators, and focus rings. Distinct from consumer-purple data tools, it signals infrastructure reliability.
- **Secondary (Pipeline Teal):** Highlights active data-stream edges, destination badges, and incremental sync indicators without competing with error or warning states.
- **Tertiary & Warning (Warm Amber):** Reserved for schema drift alerts, rate-limit notices, and partial-sync states.
- **Status Roles (Success & Error):** Strictly bound to sync health—healthy runs (`success`) and failed jobs or invalid credentials (`error`)—and always paired with an icon and text label.

```yaml
colors:
  light:
    primary: "#0037B0"
    on-primary: "#FFFFFF"
    primary-container: "#1D4ED8"
    on-primary-container: "#CAD3FF"
    secondary: "#006A63"
    on-secondary: "#FFFFFF"
    secondary-container: "#99EFE5"
    on-secondary-container: "#006F67"
    tertiary: "#733100"
    on-tertiary: "#FFFFFF"
    tertiary-container: "#984300"
    on-tertiary-container: "#FFCAAE"
    error: "#B91C1C"
    on-error: "#FFFFFF"
    error-container: "#FFDAD6"
    on-error-container: "#93000B"
    success: "#006D30"
    on-success: "#FFFFFF"
    success-container: "#95F8A7"
    on-success-container: "#00210A"
    warning: "#9B4500"
    on-warning: "#FFFFFF"
    warning-container: "#FFDBCA"
    on-warning-container: "#331200"
    background: "#F8F9FF"
    on-background: "#0D1C2E"
    surface: "#F8F9FF"
    surface-dim: "#CCDBF3"
    surface-bright: "#F8F9FF"
    surface-container-lowest: "#FFFFFF"
    surface-container-low: "#EFF4FF"
    surface-container: "#E6EEFF"
    surface-container-high: "#DCE9FF"
    surface-container-highest: "#D5E3FC"
    on-surface: "#0D1C2E"
    surface-variant: "#E0E1F4"
    on-surface-variant: "#434655"
    outline: "#747686"
    outline-variant: "#C4C5D7"
    inverse-surface: "#233144"
    inverse-on-surface: "#EAF1FF"
    inverse-primary: "#B7C4FF"
  dark:
    primary: "#B7C4FF"
    on-primary: "#002682"
    primary-container: "#1D4ED8"
    on-primary-container: "#CAD3FF"
    secondary: "#80D5CB"
    on-secondary: "#003733"
    secondary-container: "#007068"
    on-secondary-container: "#9AF0E5"
    tertiary: "#FFB68E"
    on-tertiary: "#532200"
    tertiary-container: "#984300"
    on-tertiary-container: "#FFCAAE"
    error: "#FFB4AB"
    on-error: "#690005"
    error-container: "#93000B"
    on-error-container: "#FFDAD6"
    success: "#79DB8D"
    on-success: "#003916"
    success-container: "#005323"
    on-success-container: "#95F8A7"
    warning: "#FFB68E"
    on-warning: "#532200"
    warning-container: "#763300"
    on-warning-container: "#FFDBCA"
    background: "#051425"
    on-background: "#D5E3FC"
    surface: "#051425"
    surface-dim: "#051425"
    surface-bright: "#2C3A4D"
    surface-container-lowest: "#010F20"
    surface-container-low: "#0D1C2E"
    surface-container: "#122032"
    surface-container-high: "#1D2B3D"
    surface-container-highest: "#283648"
    on-surface: "#D5E3FC"
    surface-variant: "#434655"
    on-surface-variant: "#C4C5D7"
    outline: "#8E90A0"
    outline-variant: "#434655"
    inverse-surface: "#D5E3FC"
    inverse-on-surface: "#233144"
    inverse-primary: "#2151DA"
```

## Typography

GasByte uses a three-family technical type system: **Wix Madefor Display** for page and section headings, **Instrument Sans** for dense UI controls, forms, and body copy, and **Red Hat Mono** for connection strings, cron expressions, JSON/YAML payloads, and sync logs.

All numeric metrics in tables (row counts, byte sizes, durations) use `tabular-nums` so columns align vertically during live sync updates. Body text remains legible at 200% zoom, with `12px` as the minimum label size.

```yaml
typography:
  display-lg:
    fontFamily: "Wix Madefor Display"
    fontSize: 36px
    fontWeight: 700
    lineHeight: 42px
    letterSpacing: -0.5px
  display-lg-mobile:
    fontFamily: "Wix Madefor Display"
    fontSize: 28px
    fontWeight: 700
    lineHeight: 34px
    letterSpacing: -0.25px
  headline-lg:
    fontFamily: "Wix Madefor Display"
    fontSize: 24px
    fontWeight: 600
    lineHeight: 30px
    letterSpacing: -0.25px
  headline-md:
    fontFamily: "Wix Madefor Display"
    fontSize: 20px
    fontWeight: 600
    lineHeight: 26px
    letterSpacing: -0.15px
  title-lg:
    fontFamily: "Instrument Sans"
    fontSize: 18px
    fontWeight: 600
    lineHeight: 24px
    letterSpacing: 0px
  title-md:
    fontFamily: "Instrument Sans"
    fontSize: 15px
    fontWeight: 600
    lineHeight: 20px
    letterSpacing: 0px
  body-lg:
    fontFamily: "Instrument Sans"
    fontSize: 16px
    fontWeight: 400
    lineHeight: 24px
    letterSpacing: 0px
  body-md:
    fontFamily: "Instrument Sans"
    fontSize: 14px
    fontWeight: 400
    lineHeight: 20px
    letterSpacing: 0px
  body-sm:
    fontFamily: "Instrument Sans"
    fontSize: 12px
    fontWeight: 400
    lineHeight: 18px
    letterSpacing: 0.1px
  label-md:
    fontFamily: "Instrument Sans"
    fontSize: 12px
    fontWeight: 600
    lineHeight: 16px
    letterSpacing: 0.25px
  code-md:
    fontFamily: "Red Hat Mono"
    fontSize: 13px
    fontWeight: 400
    lineHeight: 20px
    letterSpacing: 0px
  code-sm:
    fontFamily: "Red Hat Mono"
    fontSize: 12px
    fontWeight: 400
    lineHeight: 18px
    letterSpacing: 0px
```

## Layout & Spacing

The application shell uses a **Fixed Sidebar + Fluid Workspace** layout on desktop (`>= 1024px`) with a `240px` navigation rail and a fluid main canvas (`max-width: 1440px` for configuration forms, full-bleed for pipeline tables and log viewers). On tablet (`768px–1023px`) the sidebar collapses to a `64px` icon rail; on mobile (`< 768px`) navigation moves to a slide-over drawer with `16px` page margins.

Spacing follows a strict **4px base unit** (`4px`, `8px`, `12px`, `16px`, `24px`, `32px`, `48px`). Data-heavy views (Streams, Sync History, Job Logs) support two density modes: **Comfortable** (`44px` table row height, `12px` cell vertical padding) as the default, and **Compact** (`32px` row height, `6px` cell vertical padding) for inspecting large schemas with 50+ tables.

```yaml
spacing:
  unit-xs: 4px
  unit-sm: 8px
  unit-md: 12px
  unit-lg: 16px
  unit-xl: 24px
  unit-2xl: 32px
  section: 48px
  page-margin: 24px
  sidebar-width: 240px
```

## Elevation & Depth

GasByte avoids heavy drop shadows in favor of **tonal surface layering** and **1px low-contrast borders** (`outline-variant`). The page background (`surface`) sits behind crisp `surface-container-lowest` cards and tables, while nested panels (such as inline JSON schema previews or log drawers) step up to `surface-container-low` or `surface-container`.

Shadows are reserved exclusively for floating overlays—dropdown menus, tooltips, and confirmation modals—using a tight, cool-tinted ambient shadow (`0 8px 24px -4px rgba(13, 28, 46, 0.12)` in light mode, and a `1px` `outline` border in dark mode where shadows disappear).

## Shapes

Corner radii are restrained and architectural so cards, code blocks, and form inputs feel engineered rather than bubbly. Interactive controls and inputs share a `6px` default radius, cards and panels use `8px`, and status pills or connector icon badges use `full` or `6px` respectively.

```yaml
rounded:
  xs: 4px
  DEFAULT: 6px
  md: 8px
  lg: 12px
  full: 9999px
```

## Motion & Micro-interaction

Motion is crisp, deterministic, and strictly functional. Button presses, tab switches, and toggle states resolve within `100ms` so the interface feels immediate. Slide-over log drawers and modal dialogs enter smoothly with deceleration and exit faster so they never block an engineer moving between jobs.

All animations respect `prefers-reduced-motion` and animate only `transform` and `opacity`. Live sync indicators use a subtle opacity pulse only while a job is actively running; completed or idle states are completely still.

```yaml
motion:
  state-change:
    duration: 100ms
    delay: 0ms
    timingFunction: ease-out
  surface-enter:
    duration: 200ms
    delay: 0ms
    timingFunction: cubic-bezier(0.2, 0, 0, 1)
  surface-exit:
    duration: 140ms
    delay: 0ms
    timingFunction: cubic-bezier(0.3, 0, 1, 1)
  drawer-slide:
    duration: 240ms
    delay: 0ms
    timingFunction: cubic-bezier(0.16, 1, 0.3, 1)
```

## Voice & Content Strategy

- **Tone of voice:** Direct, technical, and calm. Write like an experienced infrastructure teammate—concise and specific without jargon-for-jargon's-sake or cheerful filler.
- **Capitalisation:** Sentence case everywhere—navigation items, page titles, table headers, button labels, and form labels (`Sync frequency`, `Test connection`, `Reset cursor`).
- **Terminology:** Pick one canonical term per concept and keep it consistent: **Source** (upstream database or API), **Destination** (warehouse or BI store), **Connection** (a configured source-to-destination link), **Stream** (a table or endpoint within a connection), and **Sync** (an execution run).
- **Button and action labels:** Use verb-noun phrases that name the outcome (`Save connection`, `Run sync now`, `Refresh schema`), never generic `OK` or `Submit`. Destructive actions name the target (`Delete connection`).
- **Empty, loading, and error states:** Empty states explain what belongs there and offer one primary action (`No connections yet — create your first source-to-destination pipeline`). Error messages state what failed, why (e.g., `Authentication failed: invalid role permissions on schema analytics`), and the next step (`Check credentials` or `View full logs`).
- **Numbers, dates, and units:** Use `tabular-nums` for all metrics, SI/binary units (`1.42 GB`, `48,210 rows`), relative time for recent events (`3m ago`) with exact ISO-8601 UTC timestamps (`2026-12-02T11:19:00Z`) on hover and in logs.
