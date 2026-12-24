use std::{fmt::Write as _, path::Path};

use anyhow::{Context, Result};

use crate::core::stats::{BenchmarkSummary, PairwiseStats, SourceStats, data_quality_notes};

/// Escape HTML special characters so untrusted on-chain token metadata and labels
/// can never inject markup or script elements.
pub fn escape_html(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#x27;"),
            _ => out.push(ch),
        }
    }
    out
}

/// Render a self-contained static HTML5 benchmark report.
///
/// Guarantees:
/// - Zero external assets (no remote CSS, JS, fonts, or images).
/// - Zero `<script>` elements and zero inline `on*=` event handlers (CSP-safe).
/// - Inline CSS + inline SVG horizontal bar charts + pairwise P25/P50/P75/P90/win-rate tables
///   + per-source status/RTT/event-count table + per-token arrival timeline matrix.
/// - Proxy metadata (when present) is already masked to `/24` without credentials/ports.
pub fn render_html_report(summary: &BenchmarkSummary) -> String {
    let mut html = String::with_capacity(16 * 1024);

    let top_coverage = summary
        .sources
        .iter()
        .max_by_key(|s| s.total_seen)
        .map(|s| format!("{} ({:.1}%)", s.source, s.coverage_pct))
        .unwrap_or_else(|| "—".to_owned());

    let route_meta = summary
        .proxy_display
        .as_deref()
        .unwrap_or("Direct (no proxy)");

    let _ = writeln!(
        html,
        r#"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Speedtrench Latency Report</title>
<style>
:root {{
  --bg: #0b1120;
  --surface: #111827;
  --surface-alt: #172033;
  --border: #263248;
  --text: #e5edf7;
  --muted: #93a4bc;
  --accent: #38bdf8;
  --good: #22c55e;
  --good-soft: rgba(34, 197, 94, 0.14);
  --warn: #f97316;
  --warn-soft: rgba(249, 115, 22, 0.14);
  --bad: #ef4444;
  --bad-soft: rgba(239, 68, 68, 0.15);
  --mono: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", monospace;
  --sans: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
}}
* {{ box-sizing: border-box; }}
body {{
  margin: 0;
  padding: 28px 20px 56px;
  background: var(--bg);
  color: var(--text);
  font-family: var(--sans);
  line-height: 1.5;
}}
.container {{
  max-width: 1320px;
  margin: 0 auto;
}}
header {{
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  align-items: baseline;
  gap: 12px;
  margin-bottom: 24px;
  padding-bottom: 16px;
  border-bottom: 1px solid var(--border);
}}
h1 {{
  margin: 0;
  font-size: 1.6rem;
  letter-spacing: -0.02em;
}}
.subtitle {{
  color: var(--muted);
  font-size: 0.88rem;
  font-family: var(--mono);
  margin-top: 4px;
}}
.kpis {{
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(210px, 1fr));
  gap: 14px;
  margin-bottom: 24px;
}}
.kpi {{
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 10px;
  padding: 14px 16px;
}}
.kpi-label {{
  font-size: 0.76rem;
  text-transform: uppercase;
  letter-spacing: 0.06em;
  color: var(--muted);
}}
.kpi-value {{
  margin-top: 6px;
  font-size: 1.28rem;
  font-weight: 700;
  font-family: var(--mono);
  font-variant-numeric: tabular-nums;
}}
.card {{
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 12px;
  padding: 18px 20px;
  margin-bottom: 22px;
}}
.card h2 {{
  margin: 0 0 6px;
  font-size: 1.1rem;
}}
.card p.note {{
  margin: 0 0 14px;
  font-size: 0.85rem;
  color: var(--muted);
}}
.chart-wrap {{
  overflow-x: auto;
  padding: 6px 0 12px;
}}
.table-wrap {{
  overflow-x: auto;
}}
table {{
  width: 100%;
  border-collapse: collapse;
  font-size: 0.85rem;
  font-variant-numeric: tabular-nums;
}}
th, td {{
  padding: 9px 10px;
  border-bottom: 1px solid var(--border);
  text-align: left;
  white-space: nowrap;
}}
th {{
  background: var(--surface-alt);
  color: var(--muted);
  font-weight: 600;
  font-size: 0.76rem;
  text-transform: uppercase;
  letter-spacing: 0.04em;
}}
td.num, th.num {{
  text-align: right;
  font-family: var(--mono);
}}
tbody tr:hover {{
  background: rgba(56, 189, 248, 0.05);
}}
.mono {{
  font-family: var(--mono);
}}
.badge {{
  display: inline-block;
  padding: 2px 7px;
  border-radius: 999px;
  font-size: 0.76rem;
  font-family: var(--mono);
  font-weight: 600;
}}
.badge-fast {{
  background: var(--good-soft);
  color: var(--good);
}}
.badge-slow {{
  background: var(--warn-soft);
  color: var(--warn);
}}
.badge-err {{
  background: var(--bad-soft);
  color: var(--bad);
}}
.badge-muted {{
  color: var(--muted);
}}
.mint-cell {{
  font-family: var(--mono);
  font-size: 0.8rem;
  color: var(--accent);
}}
.meta-sub {{
  color: var(--muted);
  font-size: 0.78rem;
  margin-left: 6px;
}}
.empty {{
  color: var(--muted);
  font-style: italic;
  padding: 8px 0;
}}
footer {{
  margin-top: 28px;
  color: var(--muted);
  font-size: 0.8rem;
  text-align: center;
}}
</style>
</head>
<body>
<div class="container">
  <header>
    <div>
      <h1>Speedtrench Latency Benchmark Report</h1>
      <div class="subtitle">Generated at {generated_at} &middot; Clock: std::time::Instant &middot; Route: {route_meta}</div>
    </div>
  </header>

  <section class="kpis">
    <div class="kpi">
      <div class="kpi-label">Elapsed Window</div>
      <div class="kpi-value">{elapsed:.1} s</div>
    </div>
    <div class="kpi">
      <div class="kpi-label">Unique Mints Observed</div>
      <div class="kpi-value">{unique_mints}</div>
    </div>
    <div class="kpi">
      <div class="kpi-label">Active Sources</div>
      <div class="kpi-value">{source_count}</div>
    </div>
    <div class="kpi">
      <div class="kpi-label">Top Coverage</div>
      <div class="kpi-value">{top_coverage}</div>
    </div>
  </section>
"#,
        generated_at = escape_html(&summary.generated_at),
        route_meta = escape_html(route_meta),
        elapsed = summary.elapsed_secs,
        unique_mints = summary.total_unique_mints,
        source_count = summary.sources.len(),
        top_coverage = escape_html(&top_coverage),
    );

    // Pairwise horizontal bar SVG chart + table
    let _ = writeln!(
        html,
        r#"  <section class="card">
    <h2>Pairwise Arrival Latency Matrix (Monotonic Clock)</h2>
    <p class="note">Signed delta <code>B - A</code> in milliseconds. Positive values (green) indicate source <strong>A</strong> arrived before source <strong>B</strong>; negative values (orange) indicate source <strong>B</strong> arrived earlier. Bars show nearest-rank P50; whiskers span P25 to P90.</p>"#
    );
    if summary.pairwise.is_empty() {
        let _ = writeln!(
            html,
            r#"    <div class="empty">No overlapping mints observed across multiple sources.</div>"#
        );
    } else {
        let _ = writeln!(
            html,
            r#"    <div class="chart-wrap">{}</div>"#,
            render_pairwise_svg(&summary.pairwise)
        );
        render_pairwise_table(&mut html, &summary.pairwise);
    }
    let _ = writeln!(html, "  </section>");

    // Optional OKX sendTimestamp vs Observation section
    if !summary.okx_send_timestamp_vs_observation.is_empty() {
        let _ = writeln!(
            html,
            r#"  <section class="card">
    <h2>OKX sendTimestamp vs Observation (Wall-Clock UTC)</h2>
    <p class="note">Wall-clock difference <code>OKX sendTimestamp - source UTC arrival</code> and <code>OKX UTC arrival - OKX sendTimestamp</code> in milliseconds (subject to clock offset between host UTC and OKX server timestamp).</p>"#
        );
        let _ = writeln!(
            html,
            r#"    <div class="chart-wrap">{}</div>"#,
            render_pairwise_svg(&summary.okx_send_timestamp_vs_observation)
        );
        render_pairwise_table(&mut html, &summary.okx_send_timestamp_vs_observation);
        let _ = writeln!(html, "  </section>");
    }

    // Per-source status, transport, RTT, event count, and coverage
    let _ = writeln!(
        html,
        r#"  <section class="card">
    <h2>Per-Source Status, RTT &amp; Coverage</h2>
    <p class="note">Connection transport, health status, ping/connect RTT, total raw events received, unique mint coverage, and missed counts. &ldquo;Other Launchpads&rdquo; are tokens from launchpads a source does not cover; they do not lower its coverage.</p>"#
    );
    for note in data_quality_notes(summary) {
        let _ = writeln!(html, r#"    <p class="note">{}</p>"#, escape_html(&note));
    }
    if !summary.sources.is_empty() {
        let _ = writeln!(
            html,
            r#"    <div class="chart-wrap">{}</div>"#,
            render_coverage_svg(&summary.sources)
        );
    }
    let _ = writeln!(
        html,
        r#"    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Source</th>
            <th>Transport</th>
            <th>Status</th>
            <th class="num">Raw Events</th>
            <th class="num">Seen Mints</th>
            <th class="num">Unique Only</th>
            <th class="num">Missed</th>
            <th class="num">Other Launchpads</th>
            <th class="num">Coverage</th>
            <th class="num">RTT P50 (ms)</th>
            <th class="num">RTT Avg (ms)</th>
          </tr>
        </thead>
        <tbody>"#
    );
    for s in &summary.sources {
        let status_class = match s.status.as_str() {
            "connected" => "badge badge-fast",
            "auth-error" | "error" => "badge badge-err",
            "reconnecting" | "connecting" | "listening" => "badge badge-slow",
            _ => "badge badge-muted",
        };
        let rtt_p50_text = s
            .rtt_p50_ms
            .map(|v| format!("{v:.1} (n={})", s.rtt_samples))
            .unwrap_or_else(|| "—".to_owned());
        let rtt_avg_text = s
            .rtt_avg_ms
            .map(|v| format!("{v:.1}"))
            .unwrap_or_else(|| "—".to_owned());

        let _ = writeln!(
            html,
            r#"          <tr>
            <td class="mono">{source}</td>
            <td class="mono">{transport}</td>
            <td><span class="{status_class}">{status}</span></td>
            <td class="num">{raw_events}</td>
            <td class="num">{seen}</td>
            <td class="num">{unique}</td>
            <td class="num">{missed}</td>
            <td class="num">{other}</td>
            <td class="num">{cov:.1}%</td>
            <td class="num">{rtt_p50}</td>
            <td class="num">{rtt_avg}</td>
          </tr>"#,
            source = escape_html(&s.source),
            transport = escape_html(&s.transport),
            status_class = status_class,
            status = escape_html(&s.status),
            raw_events = s.raw_events,
            seen = s.total_seen,
            unique = s.unique_only,
            missed = s.missed,
            other = s.other_launchpads,
            cov = s.coverage_pct,
            rtt_p50 = escape_html(&rtt_p50_text),
            rtt_avg = escape_html(&rtt_avg_text),
        );
    }
    let _ = writeln!(
        html,
        r#"        </tbody>
      </table>
    </div>
  </section>"#
    );

    // Per-token arrival timeline matrix table
    let _ = writeln!(
        html,
        r#"  <section class="card">
    <h2>Per-Token Arrival Timeline ({count} tokens)</h2>
    <p class="note">Each cell shows monotonic arrival delay relative to the fastest source for that token (<code>+0.0 ms &#9733;</code> = winner, <code>&mdash;</code> = missed).</p>"#,
        count = summary.tokens.len()
    );
    if summary.tokens.is_empty() {
        let _ = writeln!(
            html,
            r#"    <div class="empty">No Pump.fun new-token events recorded during this run.</div>"#
        );
    } else {
        let _ = writeln!(
            html,
            r#"    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th class="num">#</th>
            <th>First Seen (UTC)</th>
            <th>Mint</th>
            <th>Token</th>
            <th class="num">Slot</th>
            <th>Ix</th>"#
        );
        for src in &summary.sources {
            let _ = writeln!(
                html,
                r#"            <th class="num">{}</th>"#,
                escape_html(&src.source)
            );
        }
        let _ = writeln!(
            html,
            r#"          </tr>
        </thead>
        <tbody>"#
        );

        for (idx, row) in summary.tokens.iter().enumerate() {
            let symbol = row.symbol.as_deref().unwrap_or("—");
            let name = row.name.as_deref().unwrap_or("");
            let slot_text = row
                .slot
                .map(|s| s.to_string())
                .unwrap_or_else(|| "—".to_owned());
            let ix_text = row.instruction.as_deref().unwrap_or("—");
            let unconfirmed_badge = if row.unconfirmed_only {
                r#" <span class="badge badge-slow">unconfirmed</span>"#
            } else {
                ""
            };

            let _ = writeln!(
                html,
                r#"          <tr>
            <td class="num">{idx}</td>
            <td class="mono">{first_seen}</td>
            <td class="mint-cell">{mint}</td>
            <td><strong>{symbol}</strong>{name_span}</td>
            <td class="num">{slot}</td>
            <td class="mono">{ix}{unconfirmed_badge}</td>"#,
                idx = idx + 1,
                first_seen = escape_html(&row.first_seen_at),
                mint = escape_html(&row.mint),
                symbol = escape_html(symbol),
                name_span = if name.is_empty() {
                    String::new()
                } else {
                    format!(r#"<span class="meta-sub">{}</span>"#, escape_html(name))
                },
                slot = escape_html(&slot_text),
                ix = escape_html(ix_text),
                unconfirmed_badge = unconfirmed_badge,
            );

            for src in &summary.sources {
                if let Some(arr) = row.arrivals.iter().find(|a| a.source == src.source) {
                    if arr.is_fastest {
                        let _ = writeln!(
                            html,
                            r#"            <td class="num"><span class="badge badge-fast">+0.0 ms &#9733;</span></td>"#
                        );
                    } else {
                        let _ = writeln!(
                            html,
                            r#"            <td class="num"><span class="badge badge-slow">+{:.1} ms</span></td>"#,
                            arr.delta_from_first_ms
                        );
                    }
                } else {
                    let _ = writeln!(
                        html,
                        r#"            <td class="num"><span class="badge-muted">&mdash;</span></td>"#
                    );
                }
            }

            let _ = writeln!(html, "          </tr>");
        }

        let _ = writeln!(
            html,
            r#"        </tbody>
      </table>
    </div>"#
        );
    }
    let _ = writeln!(html, "  </section>");

    let _ = writeln!(
        html,
        r#"  <footer>Generated by speedtrench &middot; Self-contained CSP-safe static HTML (zero external assets, zero scripts)</footer>
</div>
</body>
</html>"#
    );

    html
}

fn render_pairwise_table(html: &mut String, rows: &[PairwiseStats]) {
    let _ = writeln!(
        html,
        r#"    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Comparison (B - A)</th>
            <th class="num">N</th>
            <th class="num">A Faster</th>
            <th class="num">B Faster</th>
            <th class="num">Ties</th>
            <th class="num">Min (ms)</th>
            <th class="num">P25 (ms)</th>
            <th class="num">P50 (ms)</th>
            <th class="num">P75 (ms)</th>
            <th class="num">P90 (ms)</th>
            <th class="num">Max (ms)</th>
            <th class="num">Avg (ms)</th>
          </tr>
        </thead>
        <tbody>"#
    );

    for p in rows {
        let p50_class = if p.p50_ms >= 0.0 {
            "badge badge-fast"
        } else {
            "badge badge-slow"
        };
        let _ = writeln!(
            html,
            r#"          <tr>
            <td class="mono">{label}</td>
            <td class="num">{n}</td>
            <td class="num">{a_first} ({a_pct:.1}%)</td>
            <td class="num">{b_first} ({b_pct:.1}%)</td>
            <td class="num">{ties}</td>
            <td class="num">{min:+.1}</td>
            <td class="num">{p25:+.1}</td>
            <td class="num"><span class="{p50_class}">{p50:+.1}</span></td>
            <td class="num">{p75:+.1}</td>
            <td class="num">{p90:+.1}</td>
            <td class="num">{max:+.1}</td>
            <td class="num">{avg:+.1}</td>
          </tr>"#,
            label = escape_html(&p.label),
            n = p.n,
            a_first = p.a_first,
            a_pct = p.a_win_rate_pct,
            b_first = p.b_first,
            b_pct = p.b_win_rate_pct,
            ties = p.ties,
            min = p.min_ms,
            p25 = p.p25_ms,
            p50_class = p50_class,
            p50 = p.p50_ms,
            p75 = p.p75_ms,
            p90 = p.p90_ms,
            max = p.max_ms,
            avg = p.avg_ms,
        );
    }

    let _ = writeln!(
        html,
        r#"        </tbody>
      </table>
    </div>"#
    );
}

fn render_pairwise_svg(rows: &[PairwiseStats]) -> String {
    let width = 960.0f64;
    let label_col = 280.0f64;
    let value_col = 180.0f64;
    let plot_left = label_col;
    let plot_width = width - label_col - value_col;
    let row_h = 36.0f64;
    let top_pad = 26.0f64;
    let bottom_pad = 24.0f64;
    let height = top_pad + (rows.len() as f64) * row_h + bottom_pad;

    let mut min_val = 0.0f64;
    let mut max_val = 0.0f64;
    for r in rows {
        min_val = min_val.min(r.p25_ms).min(r.p50_ms).min(r.p90_ms);
        max_val = max_val.max(r.p25_ms).max(r.p50_ms).max(r.p90_ms);
    }
    let span = (max_val - min_val).max(1.0);
    let pad = span * 0.1;
    let dom_min = if min_val < 0.0 { min_val - pad } else { 0.0 };
    let dom_max = if max_val > 0.0 { max_val + pad } else { 1.0 };
    let dom_span = (dom_max - dom_min).max(1.0);

    let x_of = |v: f64| plot_left + ((v - dom_min) / dom_span) * plot_width;
    let zero_x = x_of(0.0);

    let mut svg = String::new();
    let _ = writeln!(
        svg,
        r#"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w:.0} {h:.0}" width="{w:.0}" height="{h:.0}" role="img" aria-label="Pairwise P50 latency delta horizontal bar chart">"#,
        w = width,
        h = height
    );
    let _ = writeln!(
        svg,
        r##"  <rect x="0" y="0" width="{w:.0}" height="{h:.0}" rx="8" fill="#0f172a" stroke="#1e293b"/>"##,
        w = width,
        h = height
    );

    let _ = writeln!(
        svg,
        r##"  <line x1="{zx:.1}" y1="{y1:.1}" x2="{zx:.1}" y2="{y2:.1}" stroke="#64748b" stroke-dasharray="4 3" stroke-width="1"/>"##,
        zx = zero_x,
        y1 = top_pad - 6.0,
        y2 = height - bottom_pad + 4.0
    );
    let _ = writeln!(
        svg,
        r##"  <text x="{zx:.1}" y="{y:.1}" fill="#94a3b8" font-size="11" font-family="monospace" text-anchor="middle">0 ms</text>"##,
        zx = zero_x,
        y = top_pad - 10.0
    );

    for (idx, r) in rows.iter().enumerate() {
        let cy = top_pad + (idx as f64) * row_h + row_h / 2.0;
        let p50_x = x_of(r.p50_ms);
        let p25_x = x_of(r.p25_ms);
        let p90_x = x_of(r.p90_ms);

        let bar_x = zero_x.min(p50_x);
        let bar_w = (p50_x - zero_x).abs().max(2.0);
        let bar_color = if r.p50_ms >= 0.0 {
            "#22c55e"
        } else {
            "#f97316"
        };

        let _ = writeln!(
            svg,
            r##"  <text x="{lx:.1}" y="{ty:.1}" fill="#e2e8f0" font-size="12" font-family="monospace" text-anchor="end">{label}</text>"##,
            lx = plot_left - 12.0,
            ty = cy + 4.0,
            label = escape_html(&truncate_label(&r.label, 34)),
        );
        let _ = writeln!(
            svg,
            r##"  <line x1="{x1:.1}" y1="{cy:.1}" x2="{x2:.1}" y2="{cy:.1}" stroke="#94a3b8" stroke-width="2" opacity="0.65"/>"##,
            x1 = p25_x.min(p90_x),
            x2 = p25_x.max(p90_x),
            cy = cy
        );
        let _ = writeln!(
            svg,
            r##"  <rect x="{bx:.1}" y="{by:.1}" width="{bw:.1}" height="14" rx="3" fill="{color}" opacity="0.88"/>"##,
            bx = bar_x,
            by = cy - 7.0,
            bw = bar_w,
            color = bar_color
        );
        let _ = writeln!(
            svg,
            r##"  <text x="{vx:.1}" y="{ty:.1}" fill="#cbd5e1" font-size="11.5" font-family="monospace">P50 {p50:+.1} ms (n={n})</text>"##,
            vx = plot_left + plot_width + 12.0,
            ty = cy + 4.0,
            p50 = r.p50_ms,
            n = r.n
        );
    }

    let _ = writeln!(svg, "</svg>");
    svg
}

fn render_coverage_svg(sources: &[SourceStats]) -> String {
    let width = 960.0f64;
    let label_col = 240.0f64;
    let value_col = 180.0f64;
    let plot_left = label_col;
    let plot_width = width - label_col - value_col;
    let row_h = 32.0f64;
    let pad_y = 14.0f64;
    let height = pad_y * 2.0 + (sources.len() as f64) * row_h;

    let mut svg = String::new();
    let _ = writeln!(
        svg,
        r#"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w:.0} {h:.0}" width="{w:.0}" height="{h:.0}" role="img" aria-label="Per-source mint coverage horizontal bar chart">"#,
        w = width,
        h = height
    );
    let _ = writeln!(
        svg,
        r##"  <rect x="0" y="0" width="{w:.0}" height="{h:.0}" rx="8" fill="#0f172a" stroke="#1e293b"/>"##,
        w = width,
        h = height
    );

    for (idx, s) in sources.iter().enumerate() {
        let cy = pad_y + (idx as f64) * row_h + row_h / 2.0;
        let fill_w = (s.coverage_pct.clamp(0.0, 100.0) / 100.0) * plot_width;

        let _ = writeln!(
            svg,
            r##"  <text x="{lx:.1}" y="{ty:.1}" fill="#e2e8f0" font-size="12" font-family="monospace" text-anchor="end">{label}</text>"##,
            lx = plot_left - 12.0,
            ty = cy + 4.0,
            label = escape_html(&truncate_label(&s.source, 28)),
        );
        let _ = writeln!(
            svg,
            r##"  <rect x="{px:.1}" y="{by:.1}" width="{pw:.1}" height="14" rx="3" fill="#1e293b"/>"##,
            px = plot_left,
            by = cy - 7.0,
            pw = plot_width
        );
        let _ = writeln!(
            svg,
            r##"  <rect x="{px:.1}" y="{by:.1}" width="{fw:.1}" height="14" rx="3" fill="#38bdf8"/>"##,
            px = plot_left,
            by = cy - 7.0,
            fw = fill_w
        );
        let _ = writeln!(
            svg,
            r##"  <text x="{vx:.1}" y="{ty:.1}" fill="#cbd5e1" font-size="11.5" font-family="monospace">{seen} seen ({cov:.1}%)</text>"##,
            vx = plot_left + plot_width + 12.0,
            ty = cy + 4.0,
            seen = s.total_seen,
            cov = s.coverage_pct
        );
    }

    let _ = writeln!(svg, "</svg>");
    svg
}

fn truncate_label(s: &str, max_chars: usize) -> String {
    let mut chars = s.chars();
    let taken: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{taken}…")
    } else {
        taken
    }
}

pub fn write_html_report(summary: &BenchmarkSummary, path: &Path) -> Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("failed to create directory {}", parent.display()))?;
    }
    let html = render_html_report(summary);
    std::fs::write(path, html)
        .with_context(|| format!("failed to write HTML report to {}", path.display()))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::{
        proxy::mask_proxy_for_display,
        stats::{LatencyTracker, ObservationMeta, SourceTelemetryEvent},
    };
    use std::time::{Duration, Instant};

    #[test]
    fn render_html_report_is_csp_safe_escapes_xss_masks_proxy_and_renders_all_sections() {
        let evil_source = r#"geyser:node<"1">&'x'"#;
        let mut tracker = LatencyTracker::new(vec![
            evil_source.to_owned(),
            "okx:ipublic".to_owned(),
        ]);
        tracker.set_proxy_display(Some(mask_proxy_for_display(
            "http://secret_user:secret_pass@203.0.113.77:18888",
        )));
        tracker.apply_telemetry(SourceTelemetryEvent::Status {
            source: evil_source.to_owned(),
            transport: "solana-rpc-ws".to_owned(),
            status: "connected".to_owned(),
        });
        tracker.apply_telemetry(SourceTelemetryEvent::RttMs {
            source: evil_source.to_owned(),
            rtt_ms: 38.4,
        });
        tracker.apply_telemetry(SourceTelemetryEvent::RawEvent {
            source: evil_source.to_owned(),
        });

        let t0 = Instant::now();
        let wall0 = 1_734_157_950_000i64;

        let _ = tracker.record(
            evil_source,
            "MintEvil111",
            t0,
            wall0,
            "2026-12-14T06:32:30.000Z".to_owned(),
            ObservationMeta {
                slot: Some(401_000_001),
                instruction: Some("create_v2".to_owned()),
                symbol: Some("A&B<C>".to_owned()),
                name: Some(r#"<script>alert("xss")</script>"#.to_owned()),
                ..Default::default()
            },
            true,
        );
        let _ = tracker.record(
            "okx:ipublic",
            "MintEvil111",
            t0 + Duration::from_millis(245),
            wall0 + 245,
            "2026-12-14T06:32:30.245Z".to_owned(),
            ObservationMeta {
                okx_send_timestamp_ms: Some(wall0 + 180),
                ..Default::default()
            },
            true,
        );

        let summary = tracker.summarize();
        let html = render_html_report(&summary);
        let lower = html.to_ascii_lowercase();

        // Strict CSP safety: zero <script and zero inline on*= event handlers
        assert!(!lower.contains("<script"));
        assert!(!lower.contains("onclick="));
        assert!(!lower.contains("onload="));
        assert!(!lower.contains("onerror="));
        assert!(!lower.contains("onmouseover="));

        // Zero external asset / CDN links
        assert!(!lower.contains("<link"));
        assert!(!lower.contains("@import"));
        assert!(!lower.contains("src=\"http"));
        assert!(!lower.contains("href=\"http"));

        // Proxy IP masked to /24 with zero credentials and zero port leakage
        assert!(html.contains("HTTP CONNECT (203.0.113.0/24)"));
        assert!(!html.contains("secret_user"));
        assert!(!html.contains("secret_pass"));
        assert!(!html.contains("203.0.113.77"));
        assert!(!html.contains("18888"));

        // Escaped XSS payload and source name appear safely
        assert!(html.contains("&lt;script&gt;alert(&quot;xss&quot;)&lt;/script&gt;"));
        assert!(html.contains("A&amp;B&lt;C&gt;"));
        assert!(html.contains("geyser:node&lt;&quot;1&quot;&gt;&amp;&#x27;x&#x27;"));

        // Contains inline CSS, inline SVG horizontal bar chart, RTT/status, pairwise stats, and token row
        assert!(html.contains("<style>"));
        assert!(html.contains("<svg "));
        assert!(html.contains("solana-rpc-ws"));
        assert!(html.contains("38.4 (n=1)"));
        assert!(html.contains("+245.0"));
        assert!(html.contains("100.0%"));
        assert!(html.contains("MintEvil111"));
        assert!(html.contains("401000001"));
        assert!(html.contains("create_v2"));
        assert!(html.contains("OKX sendTimestamp vs Observation"));

        // Verify unconfirmed pre-exec shred-only mint renders an unconfirmed badge
        let mut pre_tracker = LatencyTracker::new(vec!["shred:local".to_owned()]);
        pre_tracker.apply_telemetry(SourceTelemetryEvent::Status {
            source: "shred:local".to_owned(),
            transport: "shred-udp".to_owned(),
            status: "listening".to_owned(),
        });
        let _ = pre_tracker.record(
            "shred:local",
            "MintPreExecOnly",
            t0,
            wall0,
            "2026-12-16T06:00:00.000Z".to_owned(),
            ObservationMeta {
                slot: Some(500),
                instruction: Some("create_v2".to_owned()),
                symbol: Some("PRE".to_owned()),
                pre_exec: true,
                ..Default::default()
            },
            true,
        );
        let pre_html = render_html_report(&pre_tracker.summarize());
        assert!(pre_html.contains("shred-udp"));
        assert!(pre_html.contains("listening"));
        assert!(pre_html.contains("unconfirmed"));
    }
}
