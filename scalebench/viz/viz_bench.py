"""Visualization performance: how do the libraries cope as the number of points grows?

    python -m scalebench.viz.viz_bench [--no-browser]

The same scatter plot (review length vs helpful votes, log-log) is produced with N points by

    plotly_svg      Plotly, SVG marks            (one DOM node per point)
    plotly_webgl    Plotly, WebGL marks          (points drawn on the GPU)
    bokeh_canvas    Bokeh, HTML canvas
    bokeh_webgl     Bokeh, WebGL
    hv_datashader   HoloViews + Datashader       (points rasterised server-side to an image)

and three things are measured per (backend, N):
    build_s      Python time to build the figure and serialise it to a self-contained HTML page
    html_mb      size of that page (what has to be stored / sent to the browser)
    render_ms    time from navigation start until the chart is drawn in headless Chrome,
                 median of 3 page loads (skipped with --no-browser or without Playwright)

A backend that takes longer than RENDER_TIMEOUT_S to draw is recorded as "timeout" and not
tried with more points. Output: results/viz.jsonl

Caveat for the report: headless Chrome usually falls back to software WebGL; the `webgl`
field in the output records which renderer was actually used.
"""
from __future__ import annotations

import argparse
import io
import json
import shutil
import statistics
import time

import numpy as np

from .. import config
from . import common as C

SIZES = [1_000, 10_000, 100_000, 300_000, 1_000_000]
RENDER_TIMEOUT_S = 60
RENDER_REPEATS = 3
RAF = "requestAnimationFrame(function(){requestAnimationFrame(function(){window.__rendered = performance.now();});});"
BOKEH_HOOK = f"""<script>
(function () {{
  var timer = setInterval(function () {{
    if (window.Bokeh && Bokeh.documents && Bokeh.documents.length > 0 && Bokeh.documents[0].is_idle) {{
      clearInterval(timer);
      {RAF}
    }}
  }}, 5);
}})();
</script>"""


def _plotly(pts, webgl):
    import plotly.graph_objects as go
    import plotly.io as pio

    trace = (go.Scattergl if webgl else go.Scatter)(
        x=pts["text_len"], y=pts["votes1"], mode="markers", marker=dict(size=4, color=C.ACCENT, opacity=0.35))
    fig = go.Figure(trace)
    fig.update_layout(width=800, height=500, template="plotly_white",
                      xaxis=dict(type="log", title="characters"), yaxis=dict(type="log", title="helpful votes + 1"))
    return pio.to_html(fig, include_plotlyjs=True, full_html=True, post_script=RAF)


def _bokeh(pts, webgl):
    from bokeh.embed import file_html
    from bokeh.models import ColumnDataSource
    from bokeh.plotting import figure
    from bokeh.resources import INLINE

    fig = figure(width=800, height=500, x_axis_type="log", y_axis_type="log",
                 output_backend="webgl" if webgl else "canvas", tools="pan,wheel_zoom,box_zoom,reset")
    fig.scatter("text_len", "votes1", source=ColumnDataSource(pts), size=4, color=C.ACCENT, alpha=0.35, line_color=None)
    fig.xaxis.axis_label, fig.yaxis.axis_label = "characters", "helpful votes + 1"
    return file_html(fig, INLINE, "scatter").replace("</body>", BOKEH_HOOK + "</body>")


def _datashader(pts):
    import holoviews as hv
    from bokeh.resources import INLINE
    from holoviews.operation.datashader import rasterize

    hv.extension("bokeh")
    data = {"log10 characters": np.log10(pts["text_len"]), "log10 (helpful votes + 1)": np.log10(pts["votes1"])}
    img = rasterize(hv.Points(data, list(data)), dynamic=False, width=720, height=440).opts(
        width=800, height=500, cmap=C.SEQUENTIAL[1:], cnorm="log", colorbar=True)
    buf = io.BytesIO()
    hv.save(img, buf, fmt="html", resources=INLINE)
    return buf.getvalue().decode("utf-8").replace("</body>", BOKEH_HOOK + "</body>")


BACKENDS = {
    "plotly_svg": lambda p: _plotly(p, False),
    "plotly_webgl": lambda p: _plotly(p, True),
    "bokeh_canvas": lambda p: _bokeh(p, False),
    "bokeh_webgl": lambda p: _bokeh(p, True),
    "hv_datashader": _datashader,
}


def launch_browser(playwright):
    """Bundled Chromium if installed, else a system Chrome / Chromium."""
    args = ["--no-sandbox", "--ignore-gpu-blocklist", "--enable-unsafe-swiftshader"]
    attempts = [dict(), dict(channel="chrome")]
    for name in ("google-chrome", "chromium", "chromium-browser"):
        if path := shutil.which(name):
            attempts.append(dict(executable_path=path))
    for kwargs in attempts:
        try:
            return playwright.chromium.launch(headless=True, args=args, **kwargs)
        except Exception:
            continue
    return None


def webgl_renderer(browser) -> str:
    page = browser.new_page()
    try:
        return page.evaluate("""() => {
            const gl = document.createElement('canvas').getContext('webgl');
            if (!gl) return 'unavailable';
            const ext = gl.getExtension('WEBGL_debug_renderer_info');
            return ext ? gl.getParameter(ext.UNMASKED_RENDERER_WEBGL) : 'unknown';
        }""")
    finally:
        page.close()


def render_ms(browser, path) -> tuple[str, float | None]:
    times = []
    for _ in range(RENDER_REPEATS):
        page = browser.new_page(viewport={"width": 1000, "height": 700})
        try:
            page.goto(path.as_uri(), wait_until="commit", timeout=RENDER_TIMEOUT_S * 1000)
            page.wait_for_function("window.__rendered !== undefined", timeout=RENDER_TIMEOUT_S * 1000)
            times.append(page.evaluate("window.__rendered"))
        except Exception as err:
            return ("timeout" if "Timeout" in type(err).__name__ or "Timeout" in str(err) else "error"), None
        finally:
            page.close()
    return "ok", statistics.median(times)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--no-browser", action="store_true", help="measure build time and page size only")
    ap.add_argument("--backends", nargs="*", default=list(BACKENDS), choices=list(BACKENDS))
    args = ap.parse_args()

    cfg = config.load()
    all_pts = C.points(max(SIZES), cfg)
    all_pts = all_pts.assign(text_len=all_pts["text_len"].clip(lower=1), votes1=all_pts["helpful_vote"] + 1)
    sizes = [n for n in SIZES if n <= len(all_pts)]
    tmp = cfg.data_root / "tmp" / "viz"
    tmp.mkdir(parents=True, exist_ok=True)

    playwright = browser = None
    renderer = "not measured"
    if not args.no_browser:
        try:
            from playwright.sync_api import sync_playwright
            playwright = sync_playwright().start()
            browser = launch_browser(playwright)
        except ImportError:
            pass
        if browser is None:
            print("no headless browser available - recording build time and page size only")
        else:
            renderer = webgl_renderer(browser)
            print(f"WebGL renderer: {renderer}")

    for name in args.backends:  # first call pays one-off import / extension costs: keep it out of build_s
        BACKENDS[name](all_pts.iloc[:10][["text_len", "votes1"]])

    records, gave_up = [], set()
    for n in sizes:
        pts = all_pts.iloc[:n][["text_len", "votes1"]]
        for name in args.backends:
            t0 = time.perf_counter()
            html = BACKENDS[name](pts)
            build_s = time.perf_counter() - t0
            path = tmp / f"{name}_{n}.html"
            path.write_text(html, encoding="utf-8")
            rec = {"backend": name, "points": n, "build_s": round(build_s, 4),
                   "html_mb": round(len(html.encode("utf-8")) / 1e6, 3), "webgl": renderer}
            if browser is not None:
                if name in gave_up:
                    rec["render_status"], rec["render_ms"] = "skipped_timeout", None
                else:
                    rec["render_status"], ms = render_ms(browser, path)
                    rec["render_ms"] = round(ms, 1) if ms is not None else None
                    if rec["render_status"] != "ok":
                        gave_up.add(name)
            path.unlink()
            records.append(rec)
            shown = f"{rec['render_ms']:9.0f} ms" if rec.get("render_ms") is not None else rec.get("render_status", "-")
            print(f"{name:<14} {n:>9,} pts  build {build_s:6.2f}s  page {rec['html_mb']:7.2f} MB  render {shown}", flush=True)

    if browser is not None:
        browser.close()
        playwright.stop()
    cfg.results_dir.mkdir(exist_ok=True)
    with open(cfg.results_dir / "viz.jsonl", "w") as fh:
        for rec in records:
            fh.write(json.dumps(rec) + "\n")


if __name__ == "__main__":
    main()
