"""Project configuration (config.toml) and the on-disk layout."""
from __future__ import annotations

import os
import tomllib
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


@dataclass(frozen=True)
class Config:
    categories: list[str]
    data_root: Path
    dedupe: bool
    scale_rows: list[int]
    repeats: int
    timeout_s: float
    mem_cap_frac: float
    engines: list[str]
    spark_driver_memory: str
    ml: dict = field(default_factory=dict)
    results_root: Path = ROOT / "results"
    figures_root: Path = ROOT / "figures"

    # ---- layout -------------------------------------------------------------
    @property
    def raw_dir(self) -> Path:
        return self.data_root / "raw"

    @property
    def clean_dir(self) -> Path:
        return self.data_root / "clean"

    @property
    def subsets_dir(self) -> Path:
        return self.data_root / "subsets"

    @property
    def manifest_path(self) -> Path:
        return self.subsets_dir / "manifest.json"

    @property
    def results_dir(self) -> Path:
        return self.results_root

    @property
    def figures_dir(self) -> Path:
        return self.figures_root


def load(path: str | Path | None = None) -> Config:
    """config.toml in the project root, or the file named by $SCALEBENCH_CONFIG."""
    path = Path(path or os.environ.get("SCALEBENCH_CONFIG") or ROOT / "config.toml")
    with open(path, "rb") as fh:
        raw = tomllib.load(fh)
    data_root = Path(raw["data"]["root"])
    if not data_root.is_absolute():
        data_root = ROOT / data_root
    return Config(
        categories=list(raw["data"]["categories"]),
        data_root=data_root,
        dedupe=bool(raw["data"].get("dedupe", True)),
        scale_rows=sorted(int(r) for r in raw["scales"]["rows"]),
        repeats=int(raw["bench"]["repeats"]),
        timeout_s=float(raw["bench"]["timeout_s"]),
        mem_cap_frac=float(raw["bench"]["mem_cap_frac"]),
        engines=list(raw["bench"]["engines"]),
        spark_driver_memory=str(raw["bench"].get("spark_driver_memory", "")),
        ml=dict(raw.get("ml", {})),
        results_root=_resolve(raw["data"].get("results", "results")),
        figures_root=_resolve(raw["data"].get("figures", "figures")),
    )


def _resolve(p: str) -> Path:
    p = Path(p)
    return p if p.is_absolute() else ROOT / p
