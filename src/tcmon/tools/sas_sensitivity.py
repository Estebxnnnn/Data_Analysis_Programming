"""Sensitivity of the Storm Analog Similarity (SAS) to its parameters.

For every current storm (newest Silver data), every historical candidate is scored once with the
baseline parameters (config/indicator.yaml); the four normalized terms of each candidate are then
re-weighted under alternative settings and the top-5 list is compared with the baseline:
  * overlap = how many of the baseline top-5 storms stay in the top-5 (5/5 = same set);
  * same #1 = whether the best analog stays the same;
  * SAS of #1 = how the score itself moves (the bands high/moderate/low depend on it).

    python -m tcmon.tools.sas_sensitivity                # inside the Airflow container
    -> prints a Markdown table and saves datalake_gold/_checks/sas_sensitivity_<ts>.md

Limitation: the anchor (matching point) of each candidate is chosen with the baseline weights; with other
weights a different anchor could score slightly better, so the overlaps are a lower bound of stability.
"""
from __future__ import annotations

import math
from datetime import datetime, timezone

import pandas as pd

from ..gold import analogs as an
from ..pipeline import paths, reference


def scenarios() -> list[tuple[str, dict, dict]]:
    base_w = dict(an.WEIGHTS)
    out = [("baseline", {}, {})]
    for term in base_w:                                    # one term counts double
        w = {k: (2 if k == term else 1) * v for k, v in base_w.items()}
        out.append((f"weight {term} x2", w, {}))
    for term in base_w:                                    # one term removed
        w = {k: (0 if k == term else 1) * v for k, v in base_w.items()}
        out.append((f"without {term}", w, {}))
    for name, key in (("track scale", "track"), ("wind scale", "wind")):
        out.append((f"{name} x0.5", {}, {key: 0.5}))
        out.append((f"{name} x2", {}, {key: 2.0}))
    out.append(("missing term 0.5", {}, {"missing": 0.5}))
    out.append(("missing term 2", {}, {"missing": 2.0}))
    return out


def rescore(cands: pd.DataFrame, weights: dict, scale: dict) -> pd.DataFrame:
    w = {**an.WEIGHTS, **weights}
    total = sum(w.values()) or 1.0
    w = {k: v / total for k, v in w.items()}
    miss = scale.get("missing", an.MISSING_TERM)
    terms = {"track": cands["track_km"] / (an.D0_KM * scale.get("track", 1)),
             "wind": cands["dv_kt"] / (an.V0_KT * scale.get("wind", 1)),
             "heading": cands["dtheta_deg"] / an.THETA0_DEG, "doy": cands["ddoy_days"] / an.T0_DAYS}
    D = sum(w[k] * t.fillna(miss) for k, t in terms.items())
    return cands.assign(D=D, sas=100 * (-D).map(math.exp)).sort_values(["storm_id", "D", "sid"])


def run() -> str:
    silver_files = sorted(paths.silver_dir().glob(f"{paths.SILVER_TOPIC}_*.parquet"))
    if not silver_files:
        return "No Silver files: nothing to analyse."
    silver = pd.concat([pd.read_parquet(p) for p in silver_files], ignore_index=True)
    silver = silver.sort_values("processed_at_utc").drop_duplicates("event_id", keep="last")
    ref = pd.read_parquet(reference.parquet_path())
    cands = an.find_analogs_pandas(silver, ref, top_n=10_000)       # every candidate, baseline anchor
    if cands.empty:
        return "No current storm with a full 48-h window and candidates within the radius."
    names = ref.drop_duplicates("sid").set_index("sid")
    cands["label"] = cands["sid"].map(lambda s: f"{names.at[s, 'name']} ({names.at[s, 'season']})"
                                      if s in names.index else s)
    base = rescore(cands, {}, {})
    lines = [f"# SAS sensitivity - {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC", "",
             f"Parameters: weights {an.WEIGHTS}, scales track {an.D0_KM} km, wind {an.V0_KT} kt, heading "
             f"{an.THETA0_DEG} deg, season {an.T0_DAYS} d, missing term {an.MISSING_TERM}.", ""]
    for storm, g0 in base.groupby("storm_id"):
        top0 = g0.head(5)
        lines += [f"## Current storm {storm} ({len(g0)} candidates)", "",
                  "Baseline top 5: " + ", ".join(f"{r.label} {r.sas:.0f}" for r in top0.itertuples()), "",
                  "| Scenario | Top-5 overlap | Same #1 | #1 | SAS of #1 |", "| --- | --- | --- | --- | --- |"]
        for name, w, sc in scenarios():
            g = rescore(cands[cands["storm_id"] == storm], w, sc)
            top = g.head(5)
            overlap = len(set(top["sid"]) & set(top0["sid"]))
            first = top.iloc[0]
            lines.append(f"| {name} | {overlap}/5 | {'yes' if first['sid'] == top0.iloc[0]['sid'] else 'no'} | "
                         f"{first['label']} | {first['sas']:.0f} |")
        lines.append("")
    text = "\n".join(lines)
    out = paths.gold_dir() / "_checks" / f"sas_sensitivity_{datetime.now(timezone.utc):%Y%m%d_%H%M%S}.md"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(text, encoding="utf-8")
    return text + f"\n(saved to {out.relative_to(paths.datalake_root())})"


if __name__ == "__main__":
    print(run())
