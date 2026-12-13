"""Figures and tables for the cluster / cloud-database experiments.

    python -m cluster.analyze --results <folder with cluster.jsonl, postgres.jsonl> --out figures_cluster

Every time is the median over repeats. Figures use the same style and colours as scalebench.analyze.
  cluster_strong      speed-up vs nodes at the largest data size (ideal = dashed)
  cluster_weak        time vs nodes with the data per node held constant
  cluster_vs_single   largest data: DuckDB / Polars on one node vs Spark on 1, 2, 4 nodes
  cluster_cost        node-seconds per query (time x nodes): what the speed-up costs
  cluster_join        broadcast vs sort-merge join: time and bytes shuffled
  cluster_ml          logistic regression and k-means fit time vs data size, per cluster size
  cloud_db            PostgreSQL (load + queries, with/without indexes) vs DuckDB on Parquet
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import pandas as pd
from matplotlib.ticker import FuncFormatter, LogLocator, NullFormatter

from scalebench.analyze import ENGINES, FULL, COL, MUTED, plt, rows_fmt, secs_fmt

NODE_COLORS = {1: "#9ccaf2", 2: "#4f97dc", 4: "#1f5fa8", 8: "#0d3566", 16: "#061a33"}
QUERY_ORDER = ["q1", "q2", "q3", "q4", "q5", "q6", "q7"]
QUERY_NAMES = {"q1": "Q1 filter", "q2": "Q2 group-by", "q3": "Q3 top users", "q4": "Q4 distinct",
               "q5": "Q5 text", "q6": "Q6 join (small)", "q7": "Q7 join (large)",
               "logreg": "LogReg fit", "kmeans": "k-means"}
BAR_NAMES = {k: v.replace(" ", "\n", 1) for k, v in QUERY_NAMES.items()}
QUERY_COLORS = dict(zip(list(QUERY_NAMES), ["#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4",
                                             "#7a5bd1", "#52514e", "#b23a48", "#2f8f9d"]))


def load(path: Path) -> pd.DataFrame:
    if not path.exists():
        return pd.DataFrame()
    df = pd.DataFrame([json.loads(line) for line in path.read_text().splitlines() if line.strip()])
    if "nodes" in df:
        df["nodes"] = df["nodes"].fillna(1).astype(int)
    return df


def medians(df: pd.DataFrame, keys: list[str]) -> pd.DataFrame:
    ok = df[df["status"] == "ok"]
    return ok.groupby(keys, dropna=False)["seconds"].median().reset_index()


def save(fig, out: Path, name: str) -> None:
    out.mkdir(parents=True, exist_ok=True)
    for ax in fig.axes:  # log axes: no minor labels; add 2 and 5 when a range spans less than a decade
        for axis, scale in ((ax.xaxis, ax.get_xscale()), (ax.yaxis, ax.get_yscale())):
            if scale != "log":
                continue
            lo, hi = sorted(ax.get_xlim() if axis is ax.xaxis else ax.get_ylim())
            if hi / lo < 12:
                axis.set_major_locator(LogLocator(subs=(1, 2, 5)))
            axis.set_minor_formatter(NullFormatter())
            fmt = axis.get_major_formatter()
            if not isinstance(fmt, FuncFormatter):
                axis.set_major_formatter(FuncFormatter(lambda v, _=None: f"{v:g}"))
    for ext in ("pdf", "png"):
        fig.savefig(out / f"{name}.{ext}", dpi=300 if ext == "png" else None)
    plt.close(fig)
    print("wrote", out / f"{name}.pdf")


def spark_runs(c: pd.DataFrame) -> pd.DataFrame:
    s = c[c["suite"].isin(["queries", "join", "ml", "kmeans"])].copy()
    s["variant"] = s.get("variant", pd.Series(index=s.index, dtype=object)).fillna("auto")
    # one key per workload: the queries, Q7, and the ML fits (forced join variants are separate)
    s = s[(s["suite"] != "join") | ((s["query"] == "q7") & (s["variant"] == "auto"))]
    return s


# ------------------------------------------------------------------ figures
def fig_strong(s, out, lines):
    big = s.groupby("query")["rows"].transform("max")
    m = medians(s[s["rows"] == big], ["query", "rows", "nodes"])
    fig, ax = plt.subplots(figsize=(COL, 2.4))
    nmax = int(m["nodes"].max())
    ax.plot([1, nmax], [1, nmax], ls="--", color=MUTED, lw=0.9, label="ideal")
    for q in [q for q in list(QUERY_NAMES) if q in set(m["query"])]:
        g = m[m["query"] == q].sort_values("nodes")
        if 1 not in set(g["nodes"]) or len(g) < 2:
            continue
        t1 = float(g[g["nodes"] == 1]["seconds"].iloc[0])
        ax.plot(g["nodes"], t1 / g["seconds"], marker="o", color=QUERY_COLORS[q], label=QUERY_NAMES[q])
        for _, r in g.iterrows():
            lines.append(f"| strong | {QUERY_NAMES[q]} | {rows_fmt(r['rows'])} | {int(r['nodes'])} | "
                         f"{r['seconds']:.2f} | {t1 / r['seconds']:.2f}x |")
    ax.set(xlabel="nodes", ylabel="speed-up over 1 node", xticks=sorted(m["nodes"].unique()))
    ax.legend(ncol=2, fontsize=6.5)
    save(fig, out, "cluster_strong")


def fig_weak(s, out, lines):
    m = medians(s, ["query", "rows", "nodes"])
    base = m[m["nodes"] == 1]
    if base.empty or m["nodes"].nunique() < 2:
        return
    fig, ax = plt.subplots(figsize=(COL, 2.4))
    for q in [q for q in list(QUERY_NAMES) if q in set(m["query"])]:
        g = m[m["query"] == q]
        # choose the 1-node size for which every larger cluster has a subset of about nodes x that size
        best = None
        for r1 in sorted(g[g["nodes"] == 1]["rows"]):
            pts = []
            for n in sorted(g["nodes"].unique()):
                cand = g[g["nodes"] == n]
                if cand.empty:
                    continue
                near = cand.iloc[(cand["rows"] / (n * r1) - 1).abs().argsort()[:1]]
                if abs(float(near["rows"].iloc[0]) / (n * r1) - 1) <= 0.15:
                    pts.append((n, float(near["rows"].iloc[0]), float(near["seconds"].iloc[0])))
            if len(pts) >= 2 and (best is None or len(pts) >= len(best[1])):
                best = (r1, pts)
        if not best:
            continue
        r1, pts = best
        t1 = pts[0][2]
        ax.plot([p[0] for p in pts], [t1 / p[2] for p in pts], marker="o", color=QUERY_COLORS[q], label=QUERY_NAMES[q])
        for n, rows, sec in pts:
            lines.append(f"| weak | {QUERY_NAMES[q]} | {rows_fmt(rows)} | {int(n)} | {sec:.2f} | eff {t1 / sec:.2f} |")
    ax.axhline(1, ls="--", color=MUTED, lw=0.9)
    ax.set(xlabel="nodes (data grows with the nodes)", ylabel="weak-scaling efficiency  $t_1/t_n$",
           xticks=sorted(m["nodes"].unique()), ylim=(0, 1.3))
    ax.legend(ncol=2, fontsize=6.5)
    save(fig, out, "cluster_weak")


def fig_vs_single(s, single, out, lines):
    if single.empty:
        return
    big = int(min(s["rows"].max(), single["rows"].max()))
    sp = medians(s[(s["rows"] == big) & s["query"].isin(QUERY_ORDER)], ["query", "nodes"])
    si = medians(single[single["rows"] == big], ["engine", "query"])
    failed = single[(single["rows"] == big) & (single["status"] != "ok")].groupby(["engine", "query"])["status"].first()
    series = [(f"{e.capitalize() if e != 'duckdb' else 'DuckDB'} (1 node)", ENGINES[e][0], si[si["engine"] == e], e)
              for e in ("duckdb", "polars")]
    series += [(f"Spark, {n} node{'s' if n > 1 else ''}", NODE_COLORS.get(n, "#333"), sp[sp["nodes"] == n], None)
               for n in sorted(sp["nodes"].unique())]
    qs = [q for q in QUERY_ORDER if q in set(sp["query"]) | set(si["query"])]
    fig, ax = plt.subplots(figsize=(FULL, 2.4))
    w = 0.8 / len(series)
    for i, (label, color, d, eng) in enumerate(series):
        for j, q in enumerate(qs):
            x = j + (i - (len(series) - 1) / 2) * w
            v = d[d["query"] == q]["seconds"]
            if len(v):
                ax.bar(x, float(v.iloc[0]), w * 0.92, color=color, label=label if j == 0 else None)
                lines.append(f"| vs single | {QUERY_NAMES[q]} | {rows_fmt(big)} | {label} | {float(v.iloc[0]):.2f} |")
            elif eng and (eng, q) in failed.index:
                ax.text(x, ax.get_ylim()[0] if ax.get_yscale() == "log" else 0, failed[(eng, q)], rotation=90,
                        fontsize=6, ha="center", va="bottom", color=color)
            if j == 0 and not len(v):
                ax.bar(x, 0, w, color=color, label=label)
    ax.set_yscale("log")
    ax.yaxis.set_major_formatter(FuncFormatter(secs_fmt))
    ax.set_xticks(range(len(qs)), [BAR_NAMES[q] for q in qs])
    ax.set_ylabel(f"time at {rows_fmt(big)} reviews")
    ax.legend(ncol=len(series), loc="upper left", bbox_to_anchor=(0, 1.18), fontsize=6.5)
    save(fig, out, "cluster_vs_single")


def fig_cost(s, out, lines):
    big = s.groupby("query")["rows"].transform("max")
    m = medians(s[s["rows"] == big], ["query", "nodes"])
    m["node_s"] = m["seconds"] * m["nodes"]
    qs = [q for q in list(QUERY_NAMES) if q in set(m["query"])]
    nodes = sorted(m["nodes"].unique())
    fig, ax = plt.subplots(figsize=(FULL, 2.2))
    w = 0.8 / len(nodes)
    for i, n in enumerate(nodes):
        d = m[m["nodes"] == n].set_index("query")
        xs = [j + (i - (len(nodes) - 1) / 2) * w for j, q in enumerate(qs) if q in d.index]
        ax.bar(xs, [d.loc[q, "node_s"] for q in qs if q in d.index], w * 0.92, color=NODE_COLORS.get(n, "#333"),
               label=f"{n} node{'s' if n > 1 else ''}")
        for q in qs:
            if q in d.index:
                lines.append(f"| cost | {QUERY_NAMES[q]} | {int(n)} | {d.loc[q, 'seconds']:.2f} | {d.loc[q, 'node_s']:.1f} node-s |")
    ax.set_yscale("log")
    ax.set_xticks(range(len(qs)), [BAR_NAMES[q] for q in qs])
    ax.set_ylabel("node-seconds (time x nodes)")
    ax.legend(ncol=len(nodes), fontsize=6.5)
    save(fig, out, "cluster_cost")


def fig_join(c, out, lines):
    j = c[(c["suite"] == "join") & (c["query"] == "q6") & (c["status"] == "ok")]
    if j.empty:
        return
    n = int(j["nodes"].max())
    j = j[j["nodes"] == n]
    m = j.groupby(["variant", "rows"]).agg(seconds=("seconds", "median"),
                                           shuffle=("shuffleWriteBytes", "median")).reset_index()
    fig, axes = plt.subplots(2, 1, figsize=(COL, 3.6), sharex=True)
    styles = {"auto": ("#52514e", "o", "Spark's choice (AQE)"), "broadcast": ("#1baf7a", "^", "broadcast join"),
              "sortmerge": ("#eb6834", "s", "sort-merge (shuffle) join")}
    for v, (color, mk, label) in styles.items():
        g = m[m["variant"] == v].sort_values("rows")
        if g.empty:
            continue
        axes[0].plot(g["rows"], g["seconds"], marker=mk, color=color, label=label)
        axes[1].plot(g["rows"], g["shuffle"] / 2**20, marker=mk, color=color, label=label)
        for _, r in g.iterrows():
            lines.append(f"| join ({n} nodes) | {label} | {rows_fmt(r['rows'])} | {r['seconds']:.2f} | {r['shuffle'] / 2**20:.0f} MiB |")
    for ax, yl in zip(axes, ["time", "data shuffled (MiB)"]):
        ax.set_xscale("log")
        ax.set_yscale("log")
        ax.xaxis.set_major_formatter(FuncFormatter(rows_fmt))
        ax.set(ylabel=yl)
    axes[1].set_xlabel("reviews")
    axes[0].yaxis.set_major_formatter(FuncFormatter(secs_fmt))
    axes[0].legend(fontsize=6.5)
    save(fig, out, "cluster_join")


def fig_ml(c, out, lines):
    ml = c[c["suite"].isin(["ml", "kmeans"]) & (c["status"] == "ok")]
    if ml.empty:
        return
    fig, axes = plt.subplots(1, 2, figsize=(FULL, 2.1))
    for ax, suite, title in zip(axes, ["ml", "kmeans"], ["logistic regression (sentiment)", "k-means (user segments)"]):
        d = ml[ml["suite"] == suite]
        for n in sorted(d["nodes"].unique()):
            g = d[d["nodes"] == n].sort_values("rows")
            ax.plot(g["rows"], g["seconds"], marker="o", color=NODE_COLORS.get(n, "#333"),
                    label=f"{n} node{'s' if n > 1 else ''}")
            for _, r in g.iterrows():
                extra = f"AUC {r['auc']:.3f}" if suite == "ml" else f"{int(r['n_users']):,} users, k={int(r['k'])}"
                lines.append(f"| {suite} | {int(n)} nodes | {rows_fmt(r['rows'])} | {r['seconds']:.1f} | {extra} |")
        ax.set_xscale("log")
        ax.set_yscale("log")
        ax.xaxis.set_major_formatter(FuncFormatter(rows_fmt))
        ax.yaxis.set_major_formatter(FuncFormatter(secs_fmt))
        ax.set(xlabel="training reviews" if suite == "ml" else "reviews", ylabel="fit time", title=title)
        ax.legend(fontsize=6.5)
    save(fig, out, "cluster_ml")


def fig_cloud_db(pg, single, out, lines):
    q = pg[(pg["suite"] == "postgres") & (pg["status"] == "ok")]
    if q.empty:
        return
    loads = pg[pg["suite"] == "postgres_load"].set_index("rows")
    m = q.groupby(["variant", "query", "rows"])["seconds"].median().reset_index()
    big = int(m["rows"].max())
    fig, ax = plt.subplots(figsize=(COL, 2.5))
    series = [("PostgreSQL, no index", "#7a5bd1", m[(m["variant"] == "noindex") & (m["rows"] == big)]),
              ("PostgreSQL, indexed", "#c2a8f0", m[(m["variant"] == "indexed") & (m["rows"] == big)])]
    if not single.empty:
        d = medians(single[(single["engine"] == "duckdb") & (single["rows"] == big)], ["query"])
        series.append(("DuckDB on Parquet", ENGINES["duckdb"][0], d))
    qs = [x for x in QUERY_ORDER if x in set(m["query"])]
    w = 0.8 / len(series)
    for i, (label, color, d) in enumerate(series):
        d = d.set_index("query")
        xs = [j + (i - (len(series) - 1) / 2) * w for j, qq in enumerate(qs) if qq in d.index]
        ax.bar(xs, [d.loc[qq, "seconds"] for qq in qs if qq in d.index], w * 0.92, color=color, label=label)
        for qq in qs:
            if qq in d.index:
                lines.append(f"| cloud db | {label} | {QUERY_NAMES[qq]} | {rows_fmt(big)} | {d.loc[qq, 'seconds']:.3f} |")
    ax.set_yscale("log")
    ax.yaxis.set_major_formatter(FuncFormatter(secs_fmt))
    ax.set_xticks(range(len(qs)), [BAR_NAMES[x] for x in qs], fontsize=6.5)
    ax.set_ylabel(f"query time at {rows_fmt(big)} reviews")
    ax.legend(fontsize=6.5, loc="lower center", bbox_to_anchor=(0.5, 1.0), ncol=3, frameon=False)
    for r, row in loads.iterrows():
        lines.append(f"| cloud db load | {rows_fmt(r)} | {row['load_s']:.1f} s | table {row['table_bytes'] / 2**30:.2f} GiB "
                     f"vs Parquet {row['parquet_bytes'] / 2**30:.2f} GiB |")
    save(fig, out, "cloud_db")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--results", default="results_cluster")
    ap.add_argument("--out", default="figures_cluster")
    args = ap.parse_args()
    res, out = Path(args.results), Path(args.out)
    c = load(res / "cluster.jsonl")
    pg = load(res / "postgres.jsonl")
    lines = ["# Cluster and cloud-database results (medians over repeats)", "",
             "| experiment | what | size/nodes | ... | seconds | derived |", "|---|---|---|---|---|---|"]
    if not c.empty:
        for _, r in c[c["suite"] == "cluster"].iterrows():
            lines.insert(1, f"Cluster run: {int(r['nodes'])} nodes, {int(r['total_cores'])} cores, executor memory "
                            f"{r['executor_memory']}, Spark {r['spark_version']}, machine {r.get('machine', '')}  ")
        s = spark_runs(c)
        single = c[c["suite"] == "single"]
        fig_strong(s, out, lines)
        fig_weak(s, out, lines)
        fig_vs_single(s, single, out, lines)
        fig_cost(s, out, lines)
        fig_join(c, out, lines)
        fig_ml(c, out, lines)
        for _, r in c[c["suite"].isin(["ingest", "kmeans_select", "kmeans_profile"])].iterrows():
            lines.append("")
            lines.append(f"{r['suite']}: " + json.dumps({k: v for k, v in r.items() if isinstance(v, (int, float, str, list, dict))
                                                        and k not in ("t", "host")}, default=str)[:3000])
    else:
        single = pd.DataFrame()
    if not pg.empty:
        fig_cloud_db(pg, single, out, lines)
    (out / "summary_cluster.md").write_text("\n".join(lines) + "\n")
    print("wrote", out / "summary_cluster.md")


if __name__ == "__main__":
    main()
