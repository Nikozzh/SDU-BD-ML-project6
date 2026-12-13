"""The same interactive dashboard, built three times: Plotly, Bokeh, HoloViews.

    python -m scalebench.viz.dashboards

Four linked views of the review data, all served from the pre-aggregated cube:
    A  reviews per month, one line per star rating      (zoom / pan, hover, hide series)
    B  mean rating per month                            (x-axis linked to A)
    C  rating mix per year (heat map)
    D  review length vs helpful votes (point sample)
plus one control that switches A and B between all reviews and verified purchases.

Writes self-contained HTML files to figures/dashboards/. Building the same thing in each
library is the basis for the qualitative comparison in the report (lines of code, how
linking and widgets are expressed, what works without a server); scalebench.viz.viz_bench
supplies the quantitative one.

PyDeck is not used: it is a map library and this dataset has no geographic fields.
"""
from __future__ import annotations

import numpy as np

from .. import config
from . import common as C

SCATTER_POINTS = 20_000


def _title() -> str:
    """Name the categories actually loaded, so a dashboard never mislabels its data."""
    import json
    stats = config.load().clean_dir / "ingest_stats.json"
    cats = ", ".join(json.loads(stats.read_text())["categories"]).replace("_", " ") if stats.exists() else "?"
    return f"Amazon Reviews 2023 ({cats}) - review activity"


TITLE = _title()


# --------------------------------------------------------------------------- Plotly
def build_plotly() -> str:
    import plotly.graph_objects as go
    import plotly.io as pio
    from plotly.subplots import make_subplots

    fig = make_subplots(rows=2, cols=2, column_widths=[0.58, 0.42], vertical_spacing=0.16, horizontal_spacing=0.09,
                        subplot_titles=("Reviews per month by star rating", "Rating mix per year",
                                        "Mean rating per month", "Review length vs helpful votes (sample)"))
    groups = []  # which subset each switchable trace belongs to
    for i, subset in enumerate(C.SUBSETS):
        m, mm = C.monthly(subset), C.monthly_mean(subset)
        for rating in range(1, 6):
            d = m[m["rating"] == rating]
            fig.add_trace(go.Scatter(x=d["month"], y=d["n"], name=f"{rating} star", mode="lines",
                                     line=dict(color=C.RATING_COLORS[rating], width=2), visible=i == 0,
                                     hovertemplate="%{x|%b %Y}<br>%{y:,} reviews<extra>" + f"{rating} star</extra>"),
                          row=1, col=1)
            groups.append(subset)
        fig.add_trace(go.Scatter(x=mm["month"], y=mm["mean_rating"], name="mean rating", mode="lines",
                                 line=dict(color=C.ACCENT, width=2), showlegend=False, visible=i == 0,
                                 hovertemplate="%{x|%b %Y}<br>mean %{y:.2f}<extra></extra>"), row=2, col=1)
        groups.append(subset)

    share = C.year_rating_share()
    fig.add_trace(go.Heatmap(x=share["year"], y=share["rating"], z=share["share"], colorscale=[
        [i / (len(C.SEQUENTIAL) - 1), c] for i, c in enumerate(C.SEQUENTIAL)], xgap=2, ygap=2,
        colorbar=dict(title="share", tickformat=".0%", len=0.42, y=0.8, thickness=12),
        hovertemplate="%{x}: %{z:.1%} gave %{y} star<extra></extra>"), row=1, col=2)
    pts = C.points(SCATTER_POINTS)
    fig.add_trace(go.Scattergl(x=pts["text_len"].clip(lower=1), y=pts["helpful_vote"] + 1, mode="markers",
                               marker=dict(size=4, color=C.ACCENT, opacity=0.35), showlegend=False,
                               hovertemplate="%{x:,} characters<br>%{y:,} (votes + 1)<extra></extra>"), row=2, col=2)

    n_fixed = 2
    buttons = [dict(label=subset, method="update",
                    args=[{"visible": [g == subset for g in groups] + [True] * n_fixed}]) for subset in C.SUBSETS]
    fig.update_layout(
        title=dict(text=TITLE, x=0.01), height=760, template="plotly_white",
        paper_bgcolor=C.SURFACE, plot_bgcolor=C.SURFACE, font=dict(color=C.INK, size=13), hovermode="closest",
        legend=dict(orientation="h", x=0, y=1.09, traceorder="normal"),
        updatemenus=[dict(type="dropdown", buttons=buttons, x=0.58, xanchor="right", y=1.13, yanchor="top")])
    fig.update_xaxes(matches="x", row=2, col=1)                       # link A and B
    fig.update_xaxes(rangeslider=dict(visible=True, thickness=0.05), row=2, col=1)
    fig.update_yaxes(title_text="reviews", row=1, col=1)
    fig.update_yaxes(title_text="mean rating", range=[1, 5], row=2, col=1)
    fig.update_yaxes(title_text="star rating", dtick=1, row=1, col=2)
    fig.update_xaxes(title_text="characters", type="log", row=2, col=2)
    fig.update_yaxes(title_text="helpful votes + 1", type="log", row=2, col=2)
    fig.update_xaxes(gridcolor=C.GRID)
    fig.update_yaxes(gridcolor=C.GRID)
    return pio.to_html(fig, include_plotlyjs=True, full_html=True)


# ---------------------------------------------------------------------------- Bokeh
def build_bokeh() -> str:
    from bokeh.embed import file_html
    from bokeh.layouts import column, gridplot
    from bokeh.models import ColorBar, ColumnDataSource, CustomJS, HoverTool, NumeralTickFormatter, Select
    from bokeh.plotting import figure
    from bokeh.resources import INLINE
    from bokeh.transform import linear_cmap

    tools = "pan,wheel_zoom,box_zoom,reset"
    a = figure(title="Reviews per month by star rating", x_axis_type="datetime", height=330, width=640, tools=tools)
    b = figure(title="Mean rating per month", x_axis_type="datetime", height=280, width=640, tools=tools,
               x_range=a.x_range, y_range=(1, 5))                      # shared range links A and B
    switchable = {subset: [] for subset in C.SUBSETS}
    for i, subset in enumerate(C.SUBSETS):
        m, mm = C.monthly(subset), C.monthly_mean(subset)
        for rating in range(1, 6):
            src = ColumnDataSource(m[m["rating"] == rating])
            line = a.line("month", "n", source=src, color=C.RATING_COLORS[rating], line_width=2, visible=i == 0,
                          **({"legend_label": f"{rating} star"} if i == 0 else {}))
            a.add_tools(HoverTool(renderers=[line], tooltips=[("month", "@month{%b %Y}"), (f"{rating} star", "@n{0,0}")],
                                  formatters={"@month": "datetime"}))
            switchable[subset].append(line)
        line = b.line("month", "mean_rating", source=ColumnDataSource(mm), color=C.ACCENT, line_width=2, visible=i == 0)
        b.add_tools(HoverTool(renderers=[line], tooltips=[("month", "@month{%b %Y}"), ("mean", "@mean_rating{0.00}")],
                              formatters={"@month": "datetime"}))
        switchable[subset].append(line)
    a.legend.location, a.legend.orientation, a.legend.click_policy = "top_left", "horizontal", "hide"
    a.yaxis.formatter = NumeralTickFormatter(format="0a")
    a.yaxis.axis_label, b.yaxis.axis_label = "reviews", "mean rating"

    share = C.year_rating_share()
    cmap = linear_cmap("share", C.SEQUENTIAL, 0, float(share["share"].max()))
    c = figure(title="Rating mix per year", height=330, width=460, tools="hover,reset",
               tooltips=[("year", "@year"), ("rating", "@rating star"), ("share", "@share{0.0%}")])
    cells = c.rect("year", "rating", 0.92, 0.92, source=ColumnDataSource(share), fill_color=cmap, line_color=None)
    c.add_layout(ColorBar(color_mapper=cells.glyph.fill_color.transform, width=10,
                          formatter=NumeralTickFormatter(format="0%")), "right")
    c.yaxis.axis_label, c.xgrid.visible, c.ygrid.visible = "star rating", False, False

    pts = C.points(SCATTER_POINTS)
    pts = pts.assign(text_len=pts["text_len"].clip(lower=1), votes1=pts["helpful_vote"] + 1)
    d = figure(title="Review length vs helpful votes (sample)", height=280, width=460, tools=tools + ",hover",
               x_axis_type="log", y_axis_type="log", output_backend="webgl",
               tooltips=[("characters", "@text_len{0,0}"), ("votes + 1", "@votes1{0,0}")])
    d.scatter("text_len", "votes1", source=ColumnDataSource(pts), size=4, color=C.ACCENT, alpha=0.35, line_color=None)
    d.xaxis.axis_label, d.yaxis.axis_label = "characters", "helpful votes + 1"

    for fig in (a, b, c, d):
        fig.background_fill_color = fig.border_fill_color = C.SURFACE
        fig.outline_line_color = None
        fig.grid.grid_line_color = C.GRID
        fig.toolbar.logo = None
    select = Select(title="Reviews included", value=next(iter(C.SUBSETS)), options=list(C.SUBSETS), width=220)
    select.js_on_change("value", CustomJS(args=dict(groups=switchable), code="""
        for (const [name, renderers] of Object.entries(groups))
            for (const r of renderers) r.visible = (name === cb_obj.value);
    """))
    layout = column(select, gridplot([[a, c], [b, d]], toolbar_location="right"))
    return file_html(layout, INLINE, TITLE)


# ------------------------------------------------------------------------ HoloViews
def build_holoviews() -> str:
    import io

    import holoviews as hv
    from bokeh.resources import INLINE
    from holoviews.operation.datashader import rasterize

    hv.extension("bokeh")
    common = dict(tools=["hover"], bgcolor=C.SURFACE, gridstyle={"grid_line_color": C.GRID}, show_grid=True)

    def lines(subset):
        m = C.monthly(subset)
        return hv.NdOverlay({f"{r} star": hv.Curve(m[m["rating"] == r], "month", ("n", "reviews"))
                             .opts(color=C.RATING_COLORS[r], line_width=2) for r in range(1, 6)}, kdims="Rating")

    # A HoloMap over the subset gives the "all / verified" widget without writing any callback.
    a = hv.HoloMap({s: lines(s) for s in C.SUBSETS}, kdims="Reviews included").opts(
        hv.opts.Curve(**common), hv.opts.NdOverlay(title="Reviews per month by star rating", width=640, height=330,
                                                  legend_position="top_left", legend_cols=5))
    b = hv.HoloMap({s: hv.Curve(C.monthly_mean(s), "month", ("mean_rating", "mean rating")) for s in C.SUBSETS},
                   kdims="Reviews included").opts(hv.opts.Curve(
                       title="Mean rating per month", width=640, height=280, color=C.ACCENT, line_width=2,
                       ylim=(1, 5), **common))
    c = hv.HeatMap(C.year_rating_share(), ["year", ("rating", "star rating")], "share").opts(
        title="Rating mix per year", width=460, height=330, cmap=C.SEQUENTIAL, colorbar=True, tools=["hover"],
        bgcolor=C.SURFACE, line_color=C.SURFACE, line_width=2)
    # Datashader draws ALL sampled points into a fixed-size image, so the browser receives
    # pixels instead of points. In a static file the image is not re-rendered on zoom.
    pts = C.points(1_000_000)
    log = {"log10 characters": np.log10(pts["text_len"].clip(lower=1)),
           "log10 (helpful votes + 1)": np.log10(pts["helpful_vote"] + 1)}
    d = rasterize(hv.Points(log, ["log10 characters", "log10 (helpful votes + 1)"]), dynamic=False,
                  width=420, height=240).opts(
        title=f"Length vs helpful votes ({len(pts) / 1e6:g}M points, rasterised)", width=460, height=280,
        cmap=C.SEQUENTIAL[1:], cnorm="log", colorbar=True, tools=["hover"], bgcolor=C.SURFACE)

    layout = (a + c + b + d).cols(2).opts(title=TITLE, shared_axes=False)
    buf = io.BytesIO()
    hv.save(layout, buf, fmt="html", resources=INLINE, title=TITLE)
    return buf.getvalue().decode("utf-8")


BUILDERS = {"plotly": build_plotly, "bokeh": build_bokeh, "holoviews": build_holoviews}


def main() -> None:
    cfg = config.load()
    out_dir = cfg.figures_dir / "dashboards"
    out_dir.mkdir(parents=True, exist_ok=True)
    for name, build in BUILDERS.items():
        html = build()
        (out_dir / f"{name}.html").write_text(html, encoding="utf-8")
        print(f"{name:<10} {len(html) / 1e6:5.1f} MB  -> figures/dashboards/{name}.html")


if __name__ == "__main__":
    main()
