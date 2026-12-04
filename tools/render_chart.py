#!/usr/bin/env python3
"""Render docs/strategy-comparison.html from the experiment's final metrics.

The experiment is deterministic (fixed seed, virtual clock), so the numbers
below are stable; regenerate the HTML after changing the workload with:

    python3 tools/render_chart.py

Data source: `python3 -m mqsim.experiment` (see REPORT.md for the full table).
"""

from __future__ import annotations

import html
import json
import os

# --- final metrics from the deterministic run (see REPORT.md) ---------------
METRICS = {
    "confirmed": {"reactive": 2140, "proactive": 2320},
    "expired": {"reactive": 513, "proactive": 333},
    "fault_window_confirmed": {"reactive": 254, "proactive": 418},
    "prefault_large_p50_ms": {"reactive": 50.00, "proactive": 8.38},
    "prefault_large_p95_ms": {"reactive": 149.40, "proactive": 105.01},
    "spilled_mib": {"reactive": 21413099 / 1048576, "proactive": 22342610 / 1048576},
    "disk_peak_mib": {"reactive": 9803138 / 1048576, "proactive": 11119755 / 1048576},
}

SERIES = [
    ("reactive", "入口限流 reactive", "s1"),
    ("proactive", "主动溢写 proactive", "s2"),
]

PANELS = [
    {
        "id": "counts",
        "title": "可确认数量(条)",
        "ymax": 2500,
        "ticks": [0, 1000, 2000],
        "fmt": lambda v: f"{v:,.0f}",
        "groups": [
            ("已确认", "confirmed"),
            ("过期未确认", "expired"),
            ("故障窗口内确认", "fault_window_confirmed"),
        ],
    },
    {
        "id": "latency",
        "title": "故障前大消息入队延迟(ms)",
        "ymax": 160,
        "ticks": [0, 50, 100, 150],
        "fmt": lambda v: f"{v:,.1f}",
        "groups": [
            ("p50", "prefault_large_p50_ms"),
            ("p95", "prefault_large_p95_ms"),
        ],
    },
    {
        "id": "reclaim",
        "title": "回收账(MiB)",
        "ymax": 24,
        "ticks": [0, 10, 20],
        "fmt": lambda v: f"{v:,.1f}",
        "groups": [
            ("溢写总量", "spilled_mib"),
            ("磁盘峰值", "disk_peak_mib"),
        ],
    },
]

# geometry
W, H = 660, 300
X0, Y0, PLOT_W, PLOT_H = 64, 40, 560, 200
BASE_Y = Y0 + PLOT_H
BAR_W, GAP = 20, 2  # <= 24px marks, 2px surface gap


def top_rounded(x: float, y: float, w: float, h: float, r: int = 4) -> str:
    """Column path: 4px rounded data-end (top), square at the baseline."""
    if h <= r:
        return f"M{x},{BASE_Y} L{x},{y} L{x + w},{y} L{x + w},{BASE_Y} Z"
    return (
        f"M{x},{BASE_Y} L{x},{y + r} Q{x},{y} {x + r},{y} "
        f"L{x + w - r},{y} Q{x + w},{y} {x + w},{y + r} L{x + w},{BASE_Y} Z"
    )


def esc(text: str) -> str:
    return html.escape(text, quote=True)


def render_panel(panel: dict) -> tuple[str, list[dict]]:
    """One chart panel as SVG; also returns the rows for the table view."""
    parts = [
        f'<svg viewBox="0 0 {W} {H}" role="img" '
        f'aria-label="{esc(panel["title"])}" class="panel">',
        f'<text x="{X0}" y="24" class="panel-title">{esc(panel["title"])}</text>',
    ]
    ymax = panel["ymax"]
    for tick in panel["ticks"]:
        y = BASE_Y - tick / ymax * PLOT_H
        parts.append(
            f'<line x1="{X0}" y1="{y:.1f}" x2="{X0 + PLOT_W}" y2="{y:.1f}" '
            f'class="gridline"/>'
        )
        parts.append(
            f'<text x="{X0 - 8}" y="{y + 4:.1f}" class="tick" '
            f'text-anchor="end">{tick:,}</text>'
        )
    parts.append(
        f'<line x1="{X0}" y1="{BASE_Y}" x2="{X0 + PLOT_W}" y2="{BASE_Y}" '
        f'class="baseline"/>'
    )

    rows = []
    n_groups = len(panel["groups"])
    slot = PLOT_W / n_groups
    for gi, (glabel, key) in enumerate(panel["groups"]):
        cx = X0 + slot * gi + slot / 2
        pair_w = 2 * BAR_W + GAP
        x = cx - pair_w / 2
        for si, (skey, sname, sclass) in enumerate(SERIES):
            value = METRICS[key][skey]
            h = value / ymax * PLOT_H
            y = BASE_Y - h
            label = panel["fmt"](value)
            aria = f"{glabel} {sname} {label}"
            parts.append(
                f'<path d="{top_rounded(x, y, BAR_W, h)}" '
                f'class="bar {sclass}" role="img" aria-label="{esc(aria)}"/>'
            )
            # cap label: value on the cap, primary ink, never series color
            parts.append(
                f'<text x="{x + BAR_W / 2:.1f}" y="{y - 6:.1f}" '
                f'class="cap" text-anchor="middle">{esc(label)}</text>'
            )
            # hit target: bigger than the mark (includes the surface gap)
            parts.append(
                f'<rect x="{x - 2:.1f}" y="{max(Y0, y - 18):.1f}" '
                f'width="{BAR_W + 4}" height="{h + 20:.1f}" class="hit" '
                f'tabindex="0" data-tip="{esc(aria)}" '
                f'data-tx="{x + BAR_W / 2:.1f}" data-ty="{y:.1f}"/>'
            )
            rows.append((panel["title"], glabel, sname, label))
            x += BAR_W + GAP
        parts.append(
            f'<text x="{cx:.1f}" y="{BASE_Y + 18}" class="xtick" '
            f'text-anchor="middle">{esc(glabel)}</text>'
        )
    parts.append("</svg>")
    return "".join(parts), rows


def geometry_check() -> None:
    """Fail the build if any mark or label escapes its panel."""
    for panel in PANELS:
        ymax = panel["ymax"]
        for _glabel, key in panel["groups"]:
            for skey, _sname, _sc in SERIES:
                value = METRICS[key][skey]
                assert 0 <= value <= ymax, (panel["id"], key, skey, value)
                h = value / ymax * PLOT_H
                assert h <= PLOT_H
                # cap label sits above the bar; must stay inside the panel
                assert BASE_Y - h - 6 > 8, (panel["id"], key, skey)


def render_html() -> str:
    geometry_check()
    panels_svg, all_rows = [], []
    for panel in PANELS:
        svg, rows = render_panel(panel)
        panels_svg.append(svg)
        all_rows.extend(rows)

    table_rows = "\n".join(
        f"<tr><td>{esc(t)}</td><td>{esc(g)}</td><td>{esc(s)}</td>"
        f'<td class="num">{esc(v)}</td></tr>'
        for t, g, s, v in all_rows
    )
    legend = "".join(
        f'<span class="legend-item"><span class="swatch {sc}"></span>'
        f"{esc(name)}</span>"
        for _k, name, sc in SERIES
    )
    data_json = json.dumps(
        {"generated_by": "tools/render_chart.py", "metrics": METRICS},
        ensure_ascii=False,
    )
    return TEMPLATE.format(
        legend=legend,
        panels="\n".join(panels_svg),
        table_rows=table_rows,
        data_json=esc(data_json),
    )


TEMPLATE = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>入口限流 vs 主动溢写 — 策略对比</title>
<style>
.viz-root {{
  color-scheme: light;
  --surface-1: #fcfcfb;
  --page: #f9f9f7;
  --text-primary: #0b0b0b;
  --text-secondary: #52514e;
  --text-muted: #898781;
  --gridline: #e1e0d9;
  --baseline: #c3c2b7;
  --series-1: #2a78d6;
  --series-2: #eb6834;
  --border: rgba(11,11,11,0.10);
}}
@media (prefers-color-scheme: dark) {{
  :root:where(:not([data-theme="light"])) .viz-root {{
    color-scheme: dark;
    --surface-1: #1a1a19;
    --page: #0d0d0d;
    --text-primary: #f0efec;
    --text-secondary: #c3c2b7;
    --text-muted: #898781;
    --gridline: #2c2c2a;
    --baseline: #383835;
    --series-1: #3987e5;
    --series-2: #d95926;
    --border: rgba(255,255,255,0.10);
  }}
}}
:root[data-theme="dark"] .viz-root {{
  color-scheme: dark;
  --surface-1: #1a1a19;
  --page: #0d0d0d;
  --text-primary: #f0efec;
  --text-secondary: #c3c2b7;
  --text-muted: #898781;
  --gridline: #2c2c2a;
  --baseline: #383835;
  --series-1: #3987e5;
  --series-2: #d95926;
  --border: rgba(255,255,255,0.10);
}}
body {{ margin: 0; background: var(--page); }}
.viz-root {{
  font-family: system-ui, -apple-system, "Segoe UI", sans-serif;
  max-width: 720px; margin: 0 auto; padding: 24px 16px 40px;
  color: var(--text-primary);
}}
h1 {{ font-size: 18px; margin: 0 0 4px; }}
.subtitle {{ color: var(--text-secondary); font-size: 13px; margin: 0 0 16px; }}
.toolbar {{ display: flex; justify-content: space-between; align-items: center;
  margin-bottom: 8px; }}
.legend {{ display: flex; gap: 16px; font-size: 13px;
  color: var(--text-secondary); }}
.legend-item {{ display: inline-flex; align-items: center; gap: 6px; }}
.swatch {{ width: 12px; height: 12px; border-radius: 3px; display: inline-block; }}
.swatch.s1 {{ background: var(--series-1); }}
.swatch.s2 {{ background: var(--series-2); }}
button {{
  font: inherit; font-size: 12px; color: var(--text-secondary);
  background: var(--surface-1); border: 1px solid var(--border);
  border-radius: 6px; padding: 4px 10px; cursor: pointer;
}}
.panel-card {{ background: var(--surface-1); border: 1px solid var(--border);
  border-radius: 8px; padding: 8px; margin-bottom: 16px; }}
.panel {{ width: 100%; height: auto; display: block; }}
.panel-title {{ font-size: 14px; font-weight: 600; fill: var(--text-primary); }}
.gridline {{ stroke: var(--gridline); stroke-width: 1; }}
.baseline {{ stroke: var(--baseline); stroke-width: 1; }}
.tick {{ font-size: 11px; fill: var(--text-muted);
  font-variant-numeric: tabular-nums; }}
.xtick {{ font-size: 12px; fill: var(--text-secondary); }}
.cap {{ font-size: 11px; fill: var(--text-primary);
  font-variant-numeric: tabular-nums; }}
.bar.s1 {{ fill: var(--series-1); }}
.bar.s2 {{ fill: var(--series-2); }}
.viz-root[data-texture="on"] .bar.s1 {{ fill: url(#tex-s1); }}
.viz-root[data-texture="on"] .bar.s2 {{ fill: url(#tex-s2); }}
.hit {{ fill: transparent; outline: none; }}
.hit:focus {{ stroke: var(--text-muted); stroke-width: 1; }}
#tooltip {{
  position: absolute; pointer-events: none; display: none;
  background: var(--surface-1); color: var(--text-primary);
  border: 1px solid var(--border); border-radius: 6px;
  padding: 6px 10px; font-size: 12px; box-shadow: 0 2px 8px rgba(0,0,0,0.12);
  max-width: 260px;
}}
#tooltip .val {{ font-weight: 600; }}
details {{ background: var(--surface-1); border: 1px solid var(--border);
  border-radius: 8px; padding: 8px 12px; }}
summary {{ cursor: pointer; font-size: 13px; color: var(--text-secondary); }}
table {{ border-collapse: collapse; width: 100%; margin-top: 8px;
  font-size: 12px; }}
th, td {{ text-align: left; padding: 4px 8px;
  border-bottom: 1px solid var(--gridline); }}
td.num {{ font-variant-numeric: tabular-nums; text-align: right; }}
th {{ color: var(--text-secondary); font-weight: 600; }}
</style>
</head>
<body>
<div class="viz-root" id="viz">
  <h1>入口限流 vs 主动溢写</h1>
  <p class="subtitle">固定负载 · 磁盘写满+消费者断开同时注入 · 崩溃恢复后按原序交付 —
    数据见 REPORT.md</p>
  <div class="toolbar">
    <div class="legend">{legend}</div>
    <button id="texture-toggle" type="button"
      aria-pressed="false">纹理(色觉辅助)</button>
  </div>
  <div class="panel-card">{panels}</div>
  <details>
    <summary>表格视图(全部数值)</summary>
    <table>
      <thead><tr><th>图</th><th>组</th><th>策略</th><th>值</th></tr></thead>
      <tbody>
{table_rows}
      </tbody>
    </table>
  </details>
  <p class="subtitle" style="margin-top:12px">
    <code>{data_json}</code></p>
</div>
<svg width="0" height="0" style="position:absolute" aria-hidden="true">
  <defs>
    <pattern id="tex-s1" width="6" height="6" patternUnits="userSpaceOnUse"
             patternTransform="rotate(45)">
      <rect width="6" height="6" fill="var(--series-1)"/>
      <line x1="0" y1="0" x2="0" y2="6" stroke="#184f95" stroke-width="1.5"/>
    </pattern>
    <pattern id="tex-s2" width="6" height="6" patternUnits="userSpaceOnUse"
             patternTransform="rotate(135)">
      <rect width="6" height="6" fill="var(--series-2)"/>
      <line x1="0" y1="0" x2="0" y2="6" stroke="#a03f16" stroke-width="1.5"/>
    </pattern>
  </defs>
</svg>
<div id="tooltip" role="status"></div>
<script>
(function () {{
  var viz = document.getElementById('viz');
  var tip = document.getElementById('tooltip');
  function show(el) {{
    tip.textContent = el.getAttribute('data-tip');
    tip.style.display = 'block';
    var host = viz.getBoundingClientRect();
    var x = parseFloat(el.getAttribute('data-tx'));
    var y = parseFloat(el.getAttribute('data-ty'));
    var card = el.closest('svg').getBoundingClientRect();
    var panel = el.closest('svg');
    var scale = card.width / panel.viewBox.baseVal.width;
    tip.style.left = (card.left - host.left + x * scale - 40 + window.scrollX) + 'px';
    tip.style.top = (card.top - host.top + y * scale - 48 + window.scrollY) + 'px';
  }}
  function hide() {{ tip.style.display = 'none'; }}
  Array.prototype.forEach.call(document.querySelectorAll('.hit'), function (el) {{
    el.addEventListener('pointerenter', function () {{ show(el); }});
    el.addEventListener('pointerleave', hide);
    el.addEventListener('focus', function () {{ show(el); }});
    el.addEventListener('blur', hide);
  }});
  var toggle = document.getElementById('texture-toggle');
  toggle.addEventListener('click', function () {{
    var on = viz.getAttribute('data-texture') === 'on';
    viz.setAttribute('data-texture', on ? 'off' : 'on');
    toggle.setAttribute('aria-pressed', String(!on));
  }});
}})();
</script>
</body>
</html>
"""


def main() -> None:
    out = os.path.join(os.path.dirname(__file__), "..", "docs",
                       "strategy-comparison.html")
    out = os.path.abspath(out)
    os.makedirs(os.path.dirname(out), exist_ok=True)
    with open(out, "w", encoding="utf-8") as fh:
        fh.write(render_html())
    print(f"wrote {out}")


if __name__ == "__main__":
    main()
