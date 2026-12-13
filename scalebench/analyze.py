"""Turn the raw measurements into the report's figures and tables.

    python -m scalebench.analyze

Reads  results/runs.jsonl, results/latency.json, results/viz.jsonl, data/subsets/manifest.json
Writes figures/*.pdf (vector, for LaTeX) and *.png (preview), results/tables/*.csv,
       results/summary.md

Every time or memory value is the median over the repeats of a configuration. Figures are
sized for the IEEE two-column format (3.5 in column, 7.16 in full width, 8 pt type).
"""
from __future__ import annotations

import json

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
from matplotlib.lines import Line2D
from matplotlib.ticker import FixedLocator, FuncFormatter, LogLocator, NullFormatter

from . import config
from . import queries as Q

# One fixed colour + marker per entity, in every figure. Marker shape repeats the identity so
# the figures still read in greyscale print and for colour-blind readers.
ENGINES = {"pandas": ("#2a78d6", "o", "Pandas"), "polars": ("#eb6834", "s", "Polars"),
           "duckdb": ("#1baf7a", "^", "DuckDB"), "dask": ("#eda100", "D", "Dask"),
           "spark": ("#e87ba4", "v", "PySpark")}
FORMATS = {"csv": ("#2a78d6", "o", "CSV"), "parquet": ("#eb6834", "s", "Parquet (zstd)"),
           "parquet_snappy": ("#1baf7a", "^", "Parquet (snappy)"),
           "parquet_part": ("#eda100", "D", "Parquet, partitioned by year")}
SOURCES = {"csv": ("#2a78d6", "o", "raw CSV"), "parquet": ("#eb6834", "s", "raw Parquet"),
           "parquet_part": ("#1baf7a", "^", "partitioned Parquet"),
           "cube_file": ("#eda100", "D", "cube (file)"), "cube_memory": ("#e87ba4", "v", "cube (in memory)")}
BACKENDS = {"plotly_svg": ("#2a78d6", "o", "Plotly SVG"), "plotly_webgl": ("#eb6834", "s", "Plotly WebGL"),
            "bokeh_canvas": ("#1baf7a", "^", "Bokeh canvas"), "bokeh_webgl": ("#eda100", "D", "Bokeh WebGL"),
            "hv_datashader": ("#e87ba4", "v", "HoloViews + Datashader")}
TRAINERS = {"sklearn": ("#2a78d6", "o", "scikit-learn (in memory)"), "sgd_stream": ("#eb6834", "s", "scikit-learn SGD (streamed)"),
            "spark": ("#1baf7a", "^", "Spark ML"), "spark_grid_nocache": ("#eda100", "D", "Spark, 4-model sweep, no cache"),
            "spark_grid_cache": ("#e87ba4", "v", "Spark, 4-model sweep, cached")}
ACCENT, INK, MUTED, GRID = "#2a78d6", "#0b0b0b", "#52514e", "#e6e5e0"
FULL, COL = 7.16, 3.5

plt.rcParams.update({
    "font.size": 8, "axes.titlesize": 8, "axes.labelsize": 8, "xtick.labelsize": 7, "ytick.labelsize": 7,
    "legend.fontsize": 7.5, "axes.edgecolor": MUTED, "axes.labelcolor": INK, "text.color": INK,
    "xtick.color": MUTED, "ytick.color": MUTED, "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6, "axes.axisbelow": True,
    "lines.linewidth": 1.6, "lines.markersize": 4.5, "legend.frameon": False, "figure.dpi": 150,
    "savefig.bbox": "tight", "savefig.pad_inches": 0.03, "pdf.fonttype": 42, "axes.linewidth": 0.6,
})


def rows_fmt(v, _=None):
    if v >= 1e6:
        return f"{v / 1e6:.3g}M"
    if v >= 1e3:
        return f"{v / 1e3:.3g}k"
    return f"{v:g}"


def secs_fmt(v, _=None):
    return f"{v * 1000:g} ms" if v < 1 else f"{v:g} s"


def legend_handles(mapping, keys):
    return [Line2D([], [], color=mapping[k][0], marker=mapping[k][1], label=mapping[k][2]) for k in keys]


def save(fig, cfg, name):
    for ax in fig.axes:  # log axes: label the decades only
        for axis in (ax.xaxis, ax.yaxis):
            if axis.get_scale() == "log" and not isinstance(axis.get_major_locator(), FixedLocator):
                lo, hi = axis.get_view_interval()
                short = hi / lo < 100  # under two decades: also label 2x and 5x
                if short:
                    axis.set_minor_locator(LogLocator(base=10, subs=(2, 5)))
                axis.set_minor_formatter(axis.get_major_formatter() if short else NullFormatter())
    for ext in ("pdf", "png"):
        fig.savefig(cfg.figures_dir / f"{name}.{ext}", dpi=300 if ext == "png" else None)
    plt.close(fig)


def load_runs(cfg) -> pd.DataFrame:
    path = cfg.results_dir / "runs.jsonl"
    return pd.DataFrame([json.loads(line) for line in path.read_text().splitlines()])


def medians(runs: pd.DataFrame) -> pd.DataFrame:
    keys = ["engine", "variant", "fmt", "query", "threads", "scale", "rows"]
    ok = runs[runs["status"] == "ok"]
    med = ok.groupby(keys).agg(time_s=("elapsed_s", "median"), mem_mb=("peak_rss_mb", "median"),
                               startup_s=("startup_s", "median"), n=("elapsed_s", "size")).reset_index()
    bad = (runs[runs["status"].isin(["oom", "timeout", "error"])]
           .groupby(keys)["status"].first().reset_index().rename(columns={"status": "failure"}))
    return med.merge(bad, on=keys, how="outer")


# ------------------------------------------------------------------ engines vs scale
def fig_engines(cfg, med, metric, ylabel, name, yfmt=None):
    base = med[(med["variant"] == "default") & (med["fmt"] == "parquet") & (med["threads"] == 0)]
    engines = [e for e in ENGINES if e in set(base["engine"])]
    fig, axes = plt.subplots(2, 3, figsize=(FULL, 4.0), sharex=True, sharey=True)
    for ax, query in zip(axes.flat, Q.QUERIES):
        for engine in engines:
            d = base[(base["query"] == query) & (base["engine"] == engine)].sort_values("rows")
            good = d.dropna(subset=[metric])
            color, marker, _ = ENGINES[engine]
            ax.plot(good["rows"], good[metric], color=color, marker=marker)
            failed = d[d["failure"].notna() & d[metric].isna()]
            if len(failed) and len(good):  # mark where the engine gave up
                x = failed["rows"].iloc[0]
                ax.plot([good["rows"].iloc[-1], x], [good[metric].iloc[-1]] * 2, color=color, linestyle=":", linewidth=1)
                ax.annotate(failed["failure"].iloc[0], (x, good[metric].iloc[-1]), color=INK, fontsize=6,
                            xytext=(2, 2), textcoords="offset points")
                ax.plot([x], [good[metric].iloc[-1]], color=color, marker="x", markersize=6)
        ax.set_title(f"{query.upper()}  {Q.SPEC[query]['title']}", loc="left")
        ax.set_xscale("log")
        ax.set_yscale("log")
        ax.xaxis.set_major_formatter(FuncFormatter(rows_fmt))
        if yfmt:
            ax.yaxis.set_major_formatter(FuncFormatter(yfmt))
    for ax in axes[-1]:
        ax.set_xlabel("rows")
    for ax in axes[:, 0]:
        ax.set_ylabel(ylabel)
    fig.legend(handles=legend_handles(ENGINES, engines), loc="upper center", ncol=len(engines),
               bbox_to_anchor=(0.5, 1.03))
    fig.tight_layout(rect=(0, 0, 1, 0.97))
    save(fig, cfg, name)


# ------------------------------------------------------------------------- storage
def fig_storage_time(cfg, med, scale):
    base = med[(med["variant"] == "default") & (med["threads"] == 0) & (med["scale"] == scale)
               & med["query"].isin(["q1", "q2"])]
    engines = [e for e in ENGINES if e in set(base["engine"])]
    formats = [f for f in FORMATS if f in set(base["fmt"])]
    fig, axes = plt.subplots(2, 1, figsize=(COL, 3.9), sharey=True, sharex=True)  # single column, stacked
    for ax, query in zip(axes, ["q1", "q2"]):
        for i, engine in enumerate(engines):
            d = base[(base["query"] == query) & (base["engine"] == engine)].dropna(subset=["time_s"])
            if len(d):
                ax.plot([d["time_s"].min(), d["time_s"].max()], [i, i], color=GRID, linewidth=2, zorder=1)
            for fmt in formats:
                v = d[d["fmt"] == fmt]["time_s"]
                if len(v):
                    ax.plot(v.iloc[0], i, color=FORMATS[fmt][0], marker=FORMATS[fmt][1], markersize=6,
                            linestyle="none", markeredgecolor="white", markeredgewidth=0.6, zorder=2)
        ax.set_yticks(range(len(engines)), [ENGINES[e][2] for e in engines])
        ax.set_xscale("log")
        ax.xaxis.set_major_formatter(FuncFormatter(secs_fmt))
        ax.set_title(f"{query.upper()}  {Q.SPEC[query]['title']}", loc="left")
        ax.grid(axis="y", visible=False)
    axes[-1].set_xlabel("time to answer")
    axes[0].invert_yaxis()  # shared axis: first engine on top
    handles = [Line2D([], [], color=FORMATS[f][0], marker=FORMATS[f][1], linestyle="none", markersize=6,
                      label=FORMATS[f][2]) for f in formats]
    fig.legend(handles=handles, loc="upper center", ncol=2, bbox_to_anchor=(0.5, 1.09))
    fig.tight_layout()
    save(fig, cfg, "storage_time")


def fig_storage_size(cfg, manifest):
    entry = manifest["scales"][-1]
    names = [f for f in FORMATS if f in entry["layouts"]]
    sizes = [entry["layouts"][f]["bytes"] / 1e9 for f in names]
    fig, ax = plt.subplots(figsize=(COL, 1.5))
    bars = ax.barh([FORMATS[f][2] for f in names], sizes, color=ACCENT, height=0.55)
    ax.bar_label(bars, labels=[f"{s:.2f} GB" for s in sizes], padding=3, fontsize=7, color=INK)
    ax.set_xlim(0, max(sizes) * 1.25)
    ax.set_xlabel(f"size on disk, {rows_fmt(entry['rows'])} rows (GB)")
    ax.grid(axis="y", visible=False)
    ax.invert_yaxis()
    save(fig, cfg, "storage_size")


# -------------------------------------------------------------------- optimisation
def speedups(med, latency, scale, ml=None) -> pd.DataFrame:
    at = (med[(med["scale"] == scale) & (med["threads"] == 0)].set_index(["engine", "variant", "fmt", "query"])["time_s"]
          if med is not None else pd.Series(dtype=float))
    out = []

    def add(group, label, slow, fast):
        if slow in at.index and fast in at.index and pd.notna(at[slow]) and pd.notna(at[fast]):
            out.append({"strategy": group, "case": label, "baseline_s": at[slow], "optimised_s": at[fast],
                        "speedup": at[slow] / at[fast]})

    for q in ("q1", "q2", "q3"):
        add("Lazy scan instead of eager read (Polars)", q.upper(), ("polars", "eager", "parquet", q), ("polars", "default", "parquet", q))
    for q in ("q1", "q2", "q3"):
        add("Column projection (Pandas)", q.upper(), ("pandas", "noproj", "parquet", q), ("pandas", "default", "parquet", q))
    for engine in ENGINES:
        add("Parquet instead of CSV (Q2)", ENGINES[engine][2], (engine, "default", "csv", "q2"), (engine, "default", "parquet", "q2"))
    for engine in ENGINES:
        add("Partition pruning (Q1)", ENGINES[engine][2], (engine, "default", "parquet", "q1"), (engine, "default", "parquet_part", "q1"))
    if ml is not None:
        both = ml[ml["trainer"].isin(["spark_grid_nocache", "spark_grid_cache"])].pivot_table(
            index="rows", columns="trainer", values="train_s").dropna()
        if len(both):
            row = both.iloc[-1]
            out.append({"strategy": "Caching featurised data (Spark, 4-model sweep)", "case": f"{rows_fmt(both.index[-1])} rows",
                        "baseline_s": row["spark_grid_nocache"], "optimised_s": row["spark_grid_cache"],
                        "speedup": row["spark_grid_nocache"] / row["spark_grid_cache"]})
    if latency is not None:
        lat = latency[latency["scale"] == scale].set_index("source")["median_s"]
        if {"parquet", "cube_memory"} <= set(lat.index):
            out.append({"strategy": "Pre-aggregated cube (dashboard query)", "case": "DuckDB",
                        "baseline_s": lat["parquet"], "optimised_s": lat["cube_memory"],
                        "speedup": lat["parquet"] / lat["cube_memory"]})
    return pd.DataFrame(out)


def fig_optim(cfg, sp):
    if sp.empty:
        return
    groups = list(dict.fromkeys(sp["strategy"]))
    heights = [max(1, (sp["strategy"] == g).sum()) for g in groups]
    fig, axes = plt.subplots(len(groups), 1, figsize=(COL, max(1.5, 0.55 * len(groups) + 0.21 * sum(heights))), sharex=True,
                             gridspec_kw={"height_ratios": heights})
    axes = [axes] if len(groups) == 1 else list(axes)
    lo, hi = min(sp["speedup"].min(), 1) / 3.5, max(sp["speedup"].max(), 1) * 3.2  # room for labels left of slow-downs
    for ax, group in zip(axes, groups):
        d = sp[sp["strategy"] == group].reset_index(drop=True)
        ax.hlines(d.index, 1, d["speedup"], color=ACCENT, linewidth=2)
        ax.plot(d["speedup"], d.index, "o", color=ACCENT, markersize=5)
        for i, v in enumerate(d["speedup"]):
            ax.annotate(f"{v:.1f}×" if v < 100 else f"{v:,.0f}×", (v, i), xytext=(5 if v >= 1 else -5, 0),
                        textcoords="offset points", va="center", ha="left" if v >= 1 else "right", fontsize=7, color=INK)
        ax.axvline(1, color=MUTED, linewidth=0.8)
        ax.set_yticks(d.index, d["case"])
        ax.set_ylim(len(d) - 0.5, -0.5)
        ax.set_xscale("log")
        ax.set_xlim(lo, hi)
        ax.set_title(group, loc="left")
        ax.grid(axis="y", visible=False)
        ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}×"))
    axes[-1].set_xlabel("speed-up over the unoptimised run (1× = no change)")
    fig.tight_layout(h_pad=0.6)
    save(fig, cfg, "optim_speedup")


def fig_threads(cfg, med, scale):
    base = med[(med["threads"] > 0) & (med["scale"] == scale) & (med["variant"] == "default")].dropna(subset=["time_s"])
    if base.empty or base["threads"].nunique() < 2:
        return
    queries = sorted(base["query"].unique())
    engines = [e for e in ENGINES if e in set(base["engine"])]
    fig, axes = plt.subplots(len(queries), 1, figsize=(COL, 1.7 * len(queries) + 0.4), sharex=True, squeeze=False)
    for ax, query in zip(axes[:, 0], queries):
        for engine in engines:
            d = base[(base["query"] == query) & (base["engine"] == engine)].sort_values("threads")
            ax.plot(d["threads"], d["time_s"], color=ENGINES[engine][0], marker=ENGINES[engine][1])
        ax.set_xscale("log", base=2)
        ax.set_yscale("log")
        ax.set_xticks(sorted(base["threads"].unique()))
        ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}"))
        ax.yaxis.set_major_formatter(FuncFormatter(secs_fmt))
        ax.set_title(f"{query.upper()}  {Q.SPEC[query]['title']}", loc="left")
        ax.set_ylabel("time to answer")
    axes[-1][0].set_xlabel("threads")
    fig.legend(handles=legend_handles(ENGINES, engines), loc="upper center", ncol=len(engines), bbox_to_anchor=(0.5, 1.06),
               columnspacing=0.8, handlelength=1.5)
    fig.tight_layout()
    save(fig, cfg, "threads")


# ------------------------------------------------------------ latency + visualisation
def fig_latency(cfg, latency):
    d = latency[latency["source"].isin(SOURCES)]
    fig, ax = plt.subplots(figsize=(COL, 2.4))
    for source in [s for s in SOURCES if s in set(d["source"])]:
        s = d[d["source"] == source].sort_values("rows")
        ax.plot(s["rows"], s["median_s"], color=SOURCES[source][0], marker=SOURCES[source][1], label=SOURCES[source][2])
    ax.axhline(0.1, color=MUTED, linewidth=0.8, linestyle="--")
    ax.annotate("100 ms: feels instant", (d["rows"].max(), 0.1), xytext=(0, -8), textcoords="offset points",
                ha="right", fontsize=6.5, color=MUTED)
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.xaxis.set_major_formatter(FuncFormatter(rows_fmt))
    ax.yaxis.set_major_formatter(FuncFormatter(secs_fmt))
    ax.set_xlabel("rows in the underlying data")
    ax.set_ylabel("latency of one dashboard query")
    ax.legend(loc="upper center", bbox_to_anchor=(0.45, 1.32), ncol=2)
    save(fig, cfg, "dashboard_latency")


def fig_viz(cfg, viz):
    has_render = "render_ms" in viz.columns and viz["render_ms"].notna().any()
    panels = ([("render_ms", "time until the chart is drawn", lambda v, _: secs_fmt(v / 1000))] if has_render else []) + [
        ("html_mb", "page size (MB)", lambda v, _: f"{v:g}"),
        ("build_s", "Python build time", secs_fmt)]
    fig, axes = plt.subplots(1, len(panels), figsize=(FULL, 2.3), sharex=True, squeeze=False)
    backends = [b for b in BACKENDS if b in set(viz["backend"])]
    for ax, (col, label, fmt) in zip(axes[0], panels):
        for backend in backends:
            d = viz[viz["backend"] == backend].dropna(subset=[col]).sort_values("points")
            ax.plot(d["points"], d[col], color=BACKENDS[backend][0], marker=BACKENDS[backend][1])
            if col == "render_ms":
                failed = viz[(viz["backend"] == backend) & (viz["render_status"] == "timeout")]
                if len(failed) and len(d):
                    ax.annotate("timeout", (failed["points"].min(), d[col].iloc[-1]), fontsize=6, color=INK,
                                xytext=(-4, 4), textcoords="offset points", ha="right")
                    ax.plot([d["points"].iloc[-1], failed["points"].min()], [d[col].iloc[-1]] * 2,
                            color=BACKENDS[backend][0], linestyle=":", linewidth=1)
                    ax.plot(failed["points"].min(), d[col].iloc[-1], color=BACKENDS[backend][0], marker="x", markersize=6)
        ax.set_xscale("log")
        ax.set_yscale("log")
        ax.xaxis.set_major_formatter(FuncFormatter(rows_fmt))
        ax.yaxis.set_major_formatter(FuncFormatter(fmt))
        ax.set_xlabel("points in the scatter plot")
        ax.set_title(label, loc="left")
    fig.legend(handles=legend_handles(BACKENDS, backends), loc="upper center", ncol=len(backends), bbox_to_anchor=(0.5, 1.09))
    fig.tight_layout()
    save(fig, cfg, "viz_scaling")


# ------------------------------------------------------------------------------ ML
def load_ml(cfg):
    path = cfg.results_dir / "ml.jsonl"
    if not path.exists():
        return None, None
    runs = pd.DataFrame([json.loads(line) for line in path.read_text().splitlines()])
    ok = runs[runs["status"] == "ok"]
    med = ok.groupby(["trainer", "scale", "rows"]).agg(
        train_s=("train_s", "median"), train_s_min=("train_s", "min"), train_s_max=("train_s", "max"),
        mem_mb=("peak_rss_mb", "median"), auc=("auc", "median"), auc_min=("auc", "min"), auc_max=("auc", "max"),
        accuracy=("accuracy", "median"), balanced_accuracy=("balanced_accuracy", "median"),
        f1_negative=("f1_negative", "median"), n=("train_s", "size")).reset_index()
    bad = (runs[runs["status"].isin(["oom", "timeout", "error"])].groupby(["trainer", "scale", "rows"])["status"]
           .first().reset_index().rename(columns={"status": "failure"}))
    return med.merge(bad, on=["trainer", "scale", "rows"], how="outer"), runs


def fig_ml(cfg, ml):
    trainers = [t for t in TRAINERS if t in set(ml["trainer"]) and not t.startswith("spark_grid")]
    panels = [("train_s", "training time (read + featurise + fit)", secs_fmt, "log"),
              ("mem_gb", "peak memory (GB)", lambda v, _: f"{v:g}", "log"),
              ("auc", "test ROC AUC (learning curve)", lambda v, _: f"{v:.4g}", "linear")]
    d_all = ml.assign(mem_gb=ml["mem_mb"] / 1024)
    fig, axes = plt.subplots(1, 3, figsize=(FULL, 2.3), sharex=True)
    for ax, (col, title, fmt, scale) in zip(axes, panels):
        for t in trainers:
            d = d_all[d_all["trainer"] == t].sort_values("rows")
            good = d.dropna(subset=[col])
            color, marker, _ = TRAINERS[t]
            ax.plot(good["rows"], good[col], color=color, marker=marker)
            if f"{col}_min" in good and (good["n"] > 1).any():  # run-to-run spread (min..max) where repeated
                rep = good[good["n"] > 1]
                ax.vlines(rep["rows"], rep[f"{col}_min"], rep[f"{col}_max"], color=color, linewidth=1.2, alpha=0.8)
            failed = d[d["failure"].notna() & d[col].isna()]
            if col != "auc" and len(failed) and len(good):
                x = failed["rows"].iloc[0]
                ax.plot([good["rows"].iloc[-1], x], [good[col].iloc[-1]] * 2, color=color, linestyle=":", linewidth=1)
                ax.plot([x], [good[col].iloc[-1]], color=color, marker="x", markersize=6)
                ax.annotate(failed["failure"].iloc[0], (x, good[col].iloc[-1]), fontsize=6, color=INK,
                            xytext=(2, 2), textcoords="offset points")
        ax.set_xscale("log")
        ax.set_yscale(scale)
        ax.xaxis.set_major_formatter(FuncFormatter(rows_fmt))
        ax.yaxis.set_major_formatter(FuncFormatter(fmt))
        ax.set_xlabel("training reviews")
        ax.set_title(title, loc="left")
    fig.legend(handles=legend_handles(TRAINERS, trainers), loc="upper center", ncol=len(trainers), bbox_to_anchor=(0.5, 1.09))
    fig.tight_layout()
    save(fig, cfg, "ml_scaling")


def fig_ml_cache(cfg, ml):
    keys = [t for t in ("spark_grid_nocache", "spark_grid_cache") if t in set(ml["trainer"])]
    if len(keys) < 2:
        return
    fig, ax = plt.subplots(figsize=(COL, 2.1))
    for t in keys:
        d = ml[ml["trainer"] == t].sort_values("rows")
        good = d.dropna(subset=["train_s"])
        color, marker, label = TRAINERS[t]
        ax.plot(good["rows"], good["train_s"], color=color, marker=marker, label=label.replace("Spark, 4-model sweep, ", ""))
        failed = d[d["failure"].notna() & d["train_s"].isna()]
        if len(failed) and len(good):
            x = failed["rows"].iloc[0]
            ax.plot([good["rows"].iloc[-1], x], [good["train_s"].iloc[-1]] * 2, color=color, linestyle=":", linewidth=1)
            ax.plot([x], [good["train_s"].iloc[-1]], color=color, marker="x", markersize=6)
            ax.annotate(failed["failure"].iloc[0], (x, good["train_s"].iloc[-1]), fontsize=6, color=INK,
                        xytext=(2, 2), textcoords="offset points")
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.xaxis.set_major_formatter(FuncFormatter(rows_fmt))
    ax.yaxis.set_major_formatter(FuncFormatter(secs_fmt))
    ax.set_xlabel("training reviews")
    ax.set_ylabel("time for the 4-model sweep")
    ax.set_title("Spark: featurised data cached vs recomputed", loc="left")
    ax.legend(loc="upper left")
    save(fig, cfg, "ml_cache")


def fig_convergence(cfg):
    path = cfg.results_dir / "ml_convergence.json"
    if not path.exists():
        return None
    conv = json.loads(path.read_text())
    runs = [r for r in conv["runs"] if r.get("status") == "ok"]
    ref = next((r for r in runs if r["trainer"] == "sklearn"), None)
    fig, ax = plt.subplots(figsize=(COL, 2.2))
    styles = {False: ("#2a78d6", "o", "Spark, standardisation off (same objective)"),
              True: ("#eb6834", "s", "Spark, standardisation on (Spark default)")}
    rows = []
    for std, (color, marker, label) in styles.items():
        d = sorted((r for r in runs if r["trainer"] == "spark" and r["standardization"] == std), key=lambda r: r["max_iter"])
        if d:
            ax.plot([r["max_iter"] for r in d], [r["auc"] for r in d], color=color, marker=marker, label=label)
            rows += [{"standardization": std, "max_iter": r["max_iter"], "iterations_used": r["info"]["n_iter"],
                      "auc": r["auc"], "train_s": r["train_s"]} for r in d]
    its = sorted({r["max_iter"] for r in runs if r["max_iter"]})
    if ref:
        ax.axhline(ref["auc"], color=INK, linewidth=0.9, linestyle="--")
        ax.annotate(f"scikit-learn, converged in {ref['info']['n_iter']} iterations", (its[0], ref["auc"]),
                    xytext=(0, 3), textcoords="offset points", fontsize=6.5, color=INK, ha="left", va="bottom")
        rows.append({"standardization": None, "max_iter": None, "iterations_used": ref["info"]["n_iter"],
                     "auc": ref["auc"], "train_s": ref["train_s"], "trainer": "sklearn"})
    ax.set_xscale("log", base=2)
    ax.set_xticks(its)
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}"))
    ax.set_xlabel("Spark maxIter")
    ax.set_ylabel("test ROC AUC")
    ax.set_title(f"Spark convergence, {rows_fmt(conv['rows'])} training reviews", loc="left")
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.32), fontsize=6.5, ncol=1)
    save(fig, cfg, "ml_convergence")
    return pd.DataFrame(rows)


# -------------------------------------------------------------------------- tables
def write_tables(cfg, med, manifest, sp, latency, viz, ml=None):
    tables = cfg.results_dir / "tables"
    tables.mkdir(parents=True, exist_ok=True)
    ml_lines = []
    if ml is not None:
        ml.sort_values(["rows", "trainer"]).round(5).to_csv(tables / "ml_medians.csv", index=False)
        top = ml.dropna(subset=["train_s"]).sort_values("rows").groupby("trainer").tail(1)
        ml_lines = ["## ML: largest training set each trainer completed", "",
                    top[["trainer", "rows", "train_s", "mem_mb", "auc", "balanced_accuracy", "f1_negative"]].round(4)
                    .to_markdown(index=False), ""]
        fails = ml[ml["failure"].notna()][["trainer", "rows", "failure"]]
        if len(fails):
            ml_lines += ["ML failures:", "", fails.to_markdown(index=False), ""]
    if med is None:
        (cfg.results_dir / "summary.md").write_text("\n".join(["# Results summary", ""] + ml_lines))
        return
    base = med[(med["variant"] == "default") & (med["fmt"] == "parquet") & (med["threads"] == 0)]
    time_tbl = base.pivot_table(index=["rows", "query"], columns="engine", values="time_s").round(3)
    mem_tbl = base.pivot_table(index=["rows", "query"], columns="engine", values="mem_mb").round(0)
    time_tbl.to_csv(tables / "engines_time_s.csv")
    mem_tbl.to_csv(tables / "engines_peak_mem_mb.csv")
    med.sort_values(["rows", "engine", "variant", "fmt", "query", "threads"]).to_csv(tables / "all_medians.csv", index=False)
    storage = pd.DataFrame([{"rows": s["rows"], "layout": k, "gb_on_disk": round(v["bytes"] / 1e9, 4), "write_s": v["write_s"]}
                            for s in manifest["scales"] for k, v in s["layouts"].items()])
    storage.to_csv(tables / "storage_layouts.csv", index=False)
    if not sp.empty:
        sp.round(4).to_csv(tables / "optimisation_speedups.csv", index=False)
    if latency is not None:
        latency.to_csv(tables / "dashboard_latency.csv", index=False)
    if viz is not None:
        viz.to_csv(tables / "viz_scaling.csv", index=False)

    env = json.loads((cfg.results_dir / "environment.json").read_text())
    top = manifest["scales"][-1]
    lines = [f"# Results summary", "",
             f"Machine: {env['cpu']}, {env['logical_cores']} logical cores, {env['ram_gb']} GB RAM, {env['os']}",
             "Libraries: " + ", ".join(f"{k} {v}" for k, v in env["libraries"].items() if v), "",
             f"## Median time to answer (s), Parquet, {top['rows']:,} rows", "",
             time_tbl.xs(top["rows"]).to_markdown(), "",
             f"## Peak memory (MB), Parquet, {top['rows']:,} rows", "",
             mem_tbl.xs(top["rows"]).to_markdown(), "",
             "## Storage layouts at the largest scale", "",
             storage[storage["rows"] == top["rows"]].drop(columns="rows").to_markdown(index=False), ""]
    if not sp.empty:
        lines += ["## Optimisation speed-ups at the largest scale", "", sp.round(3).to_markdown(index=False), ""]
    failures = med[med["failure"].notna()][["engine", "variant", "fmt", "query", "threads", "rows", "failure"]]
    lines += ["## Failed configurations", "", failures.to_markdown(index=False) if len(failures) else "none", ""]
    lines += ml_lines
    (cfg.results_dir / "summary.md").write_text("\n".join(lines))


def main() -> None:
    """Every part is optional: figures are drawn for whichever result files exist."""
    cfg = config.load()
    cfg.figures_dir.mkdir(parents=True, exist_ok=True)
    manifest = json.loads(cfg.manifest_path.read_text())
    largest = manifest["scales"][-1]["label"]
    runs_path = cfg.results_dir / "runs.jsonl"
    med = medians(load_runs(cfg)) if runs_path.exists() else None
    lat_path, viz_path = cfg.results_dir / "latency.json", cfg.results_dir / "viz.jsonl"
    latency = pd.DataFrame(json.loads(lat_path.read_text())) if lat_path.exists() else None
    viz = pd.DataFrame([json.loads(x) for x in viz_path.read_text().splitlines()]) if viz_path.exists() else None
    ml, _ = load_ml(cfg)

    if med is not None:
        fig_engines(cfg, med, "time_s", "time to answer", "engines_time", secs_fmt)
        fig_engines(cfg, med.assign(mem_gb=med["mem_mb"] / 1024), "mem_gb", "peak memory (GB)", "engines_memory",
                    lambda v, _: f"{v:g}")
        fig_storage_time(cfg, med, largest)
        fig_threads(cfg, med, largest)
    fig_storage_size(cfg, manifest)
    sp = speedups(med, latency, largest, ml)
    fig_optim(cfg, sp)
    if latency is not None:
        fig_latency(cfg, latency)
    if viz is not None:
        fig_viz(cfg, viz)
    if ml is not None:
        fig_ml(cfg, ml)
        fig_ml_cache(cfg, ml)
    conv = fig_convergence(cfg)
    if conv is not None:
        (cfg.results_dir / "tables").mkdir(parents=True, exist_ok=True)
        conv.to_csv(cfg.results_dir / "tables" / "ml_convergence.csv", index=False)
    tuning = cfg.results_dir / "ml_tuning.json"
    if tuning.exists():
        (cfg.results_dir / "tables").mkdir(parents=True, exist_ok=True)
        pd.DataFrame(json.loads(tuning.read_text())["grid"]).to_csv(cfg.results_dir / "tables" / "ml_tuning.csv", index=False)
    write_tables(cfg, med, manifest, sp, latency, viz, ml)
    print(f"figures -> {cfg.figures_dir}\ntables  -> {cfg.results_dir / 'tables'}\nsummary -> {cfg.results_dir / 'summary.md'}")


if __name__ == "__main__":
    main()
