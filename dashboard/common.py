"""Shared pieces of the two Dash applications (Workshop 4, final delivery).

* Gold data loading. Final delivery: the dashboards read the analytical views of the canonical
  PostgreSQL database (v_latest_governance, v_latest_storytelling, v_data_health, v_recent_events,
  see sql/002_canonical_schema.sql) when TCMON_DB_URL answers; otherwise they fall back to the Gold
  Parquet files with pandas.read_parquet, as in Workshop 4. They never read Silver, Bronze or any
  external API.
* One colour-blind-safe palette (Okabe & Ito) used by both dashboards.
* Header, metric card and figure helpers, so that every chart has a title, labelled
  axes and a source annotation.

Where the Gold files are looked for when the database is not available, in order:
  1. TCMON_GOLD_DIR, if set;
  2. <repository>/datalake_gold (written by the gold_processing DAG);
  3. the newest workshop_*/samples/gold folder of the repository, so that a fresh
     clone shows real Gold data before the pipeline has run (a banner says so).
"""
from __future__ import annotations

import os
import sys
from dataclasses import dataclass
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
from dash import html

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))
PROJECT = "TC-Analog Monitor"
TEAM = "Team 4 – Data Analysis Programming, Universidad Distrital"
TOPIC = "Tropical cyclones: the current storm compared with similar storms since 1980"

# Okabe & Ito (2008) colour-blind-safe palette
OKABE_ITO = ["#0072B2", "#E69F00", "#009E73", "#CC79A7", "#56B4E9", "#D55E00", "#F0E442", "#000000"]
STATUS_COLORS = {"ok": "#009E73", "warn": "#E69F00", "fail": "#D55E00", "info": "#8C8C8C", "n/a": "#C8C8C8"}
SOURCE_COLORS = {"ibtracs_active": "#0072B2", "gdacs_tc": "#CC79A7", "gdacs_tc_current": "#CC79A7",
                 "ibtracs_since1980": "#56B4E9", "gdacs_tc_archive": "#E69F00"}
SOURCE_NAMES = {"ibtracs_active": "IBTrACS best track", "gdacs_tc": "GDACS alerts", "gdacs_tc_current": "GDACS alerts",
                "ibtracs_since1980": "IBTrACS archive 1980-", "gdacs_tc_archive": "GDACS archive 2015-",
                "nhc_current_storms": "NHC (optional)"}
ALERT_COLORS = {"Green": "#009E73", "Orange": "#E69F00", "Red": "#D55E00"}
BAND_COLORS = {"high": "#08519C", "moderate": "#4292C6", "low": "#9ECAE1"}
CURRENT_COLOR = "#000000"
FONT = "Segoe UI, Helvetica Neue, Arial, sans-serif"


@dataclass
class GoldFile:
    kind: str
    path: Path | None                 # Parquet file, or the virtual name <kind>_<run>.parquet of a database run
    df: pd.DataFrame
    is_sample: bool
    from_db: bool = False

    @property
    def run_ts(self) -> str:
        return self.path.stem.split("_", 1)[1] if self.path else "-"

    @property
    def source_label(self) -> str:
        if self.path is None:
            return "no Gold data found"
        return f"PostgreSQL v_latest_{self.kind} (run {self.run_ts})" if self.from_db else self.path.name

    @property
    def updated(self) -> str:
        if self.df.empty or "computed_at_utc" not in self.df:
            return "no data"
        ts = pd.to_datetime(self.df["computed_at_utc"].iloc[0], utc=True)
        return f"{ts:%d %b %Y %H:%M} UTC"


def gold_dirs() -> list[tuple[Path, bool]]:
    dirs: list[tuple[Path, bool]] = []
    if os.getenv("TCMON_GOLD_DIR"):
        dirs.append((Path(os.environ["TCMON_GOLD_DIR"]), False))
    dirs.append((REPO / "datalake_gold", False))
    for d in sorted(REPO.glob("workshop_*/samples/gold"), reverse=True):
        dirs.append((d, True))
    return dirs


NUMERIC = ["value", "basis_n", "rank", "latitude", "longitude", "offset_h", "severity", "hours_since_success",
           "runs_24h", "failed_24h", "events", "rejected_total", "rejected_7d"]
TIMES = ["timestamp_utc", "computed_at_utc", "ts", "last_success", "last_finished"]


_DB_DOWN_UNTIL = 0.0          # after a failed connection, skip the database for a while (fast fallback)


def db_frame(sql: str) -> pd.DataFrame | None:
    """Query the canonical database; None when it is not configured or not reachable.
    A failed connection (no server, no database yet, unknown host) is remembered for 60 s, so the
    page falls back to the Gold Parquet files at once instead of waiting on every callback."""
    global _DB_DOWN_UNTIL
    import time
    if not os.getenv("TCMON_DB_URL") or time.time() < _DB_DOWN_UNTIL:
        return None
    try:
        from tcmon.warehouse import db
        df = db.query_df(sql)
    except Exception:
        _DB_DOWN_UNTIL = time.time() + 60
        return None
    for c in df.columns:
        if c in NUMERIC:
            df[c] = pd.to_numeric(df[c], errors="coerce")
        elif c in TIMES:
            df[c] = pd.to_datetime(df[c], errors="coerce", utc=True)
    return df


def load_latest(kind: str) -> GoldFile:
    """Newest Gold run of `kind` (governance | storytelling): database view first, then Parquet files."""
    df = db_frame(f"SELECT * FROM v_latest_{kind}")
    if df is not None and len(df):
        run = str(df["gold_run_ts"].iloc[0])
        return GoldFile(kind, Path(f"{kind}_{run}.parquet"), df.drop(columns="gold_run_ts"), False, True)
    for folder, is_sample in gold_dirs():
        files = sorted(folder.glob(f"{kind}_????????_??????.parquet"))
        if files:
            return GoldFile(kind, files[-1], pd.read_parquet(files[-1]), is_sample)
    return GoldFile(kind, None, pd.DataFrame(), False)


# ----------------------------------------------------------------- layout
def header(title: str, subtitle: str, gold: GoldFile, extra=None) -> html.Div:
    """Project title, topic angle, team name and data last-updated timestamp."""
    source = gold.source_label
    banner = []
    if gold.is_sample:
        banner = [html.Div("Showing the sample Gold file committed to the repository: run the pipeline to see "
                           "live data.", className="alert alert-warning py-1 px-2 mb-0 mt-2 small")]
    if gold.path is None:
        banner = [html.Div("No Gold file found. Trigger the gold_processing DAG in Airflow (localhost:8080).",
                           className="alert alert-danger py-1 px-2 mb-0 mt-2 small")]
    return html.Div(className="tc-header", children=[
        html.Div(className="d-flex flex-wrap justify-content-between align-items-end gap-2", children=[
            html.Div([
                html.Div(PROJECT.upper(), className="tc-eyebrow"),
                html.H1(title, className="tc-title"),
                html.Div(subtitle, className="tc-subtitle"),
            ]),
            html.Div(className="text-end small", children=[
                html.Div(TEAM),
                html.Div(TOPIC, className="text-muted"),
                html.Div([html.Span("Data last updated: "), html.B(gold.updated, id=f"{gold.kind}-updated")]),
                html.Div([html.Span("Data source: "), html.Code(source, id=f"{gold.kind}-file")]),
                *(extra or []),
            ]),
        ]),
        *banner,
    ])


def metric_card(label: str, value: str, note: str = "", status: str | None = None, id_: str | None = None):
    color = STATUS_COLORS.get(status or "", "#D0D7DE")
    return html.Div(className="tc-card", style={"borderTop": f"4px solid {color}"}, children=[
        html.Div(label, className="tc-card-label"),
        html.Div(value, className="tc-card-value", id=id_) if id_ else html.Div(value, className="tc-card-value"),
        html.Div(note, className="tc-card-note"),
    ])


def fmt(value, digits: int = 1, unit: str = "") -> str:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return "n/a"
    return f"{value:,.{digits}f}{unit}"


# ----------------------------------------------------------------- figures
def style_figure(fig: go.Figure, title: str, source: str, x_title: str | None = None,
                 y_title: str | None = None, height: int = 380, legend: bool = True,
                 source_width: int = 85) -> go.Figure:
    """Common look: title, axis titles, legend on top, source annotation at the bottom.

    The source note is wrapped at ``source_width`` characters so it is never cut at the
    right edge (85 fits a one-third-width panel; wide panels pass a larger value).
    """
    import textwrap
    lines = textwrap.wrap(f"Source: {source}", width=source_width) or [""]
    fig.update_layout(
        title={"text": title, "x": 0.01, "xanchor": "left", "font": {"size": 15}},
        font={"family": FONT, "size": 12, "color": "#24292F"},
        template="plotly_white", height=height, showlegend=legend,
        margin={"l": 10, "r": 10, "t": 60, "b": 58 + 13 * len(lines)},
        legend={"orientation": "h", "yanchor": "bottom", "y": 1.0, "xanchor": "right", "x": 1.0, "title": None},
        hoverlabel={"font": {"family": FONT}},
    )
    if x_title is not None:
        fig.update_xaxes(title_text=x_title)
    if y_title is not None:
        fig.update_yaxes(title_text=y_title)
    fig.add_annotation(text="<br>".join(lines), xref="paper", yref="paper", x=0, y=0, yshift=-50,
                       xanchor="left", yanchor="top", align="left", showarrow=False,
                       font={"size": 10, "color": "#6E7781"})
    return fig


def empty_figure(message: str, title: str = "", height: int = 300) -> go.Figure:
    fig = go.Figure()
    fig.update_layout(template="plotly_white", height=height, title={"text": title, "x": 0.01},
                      xaxis={"visible": False}, yaxis={"visible": False},
                      annotations=[{"text": message, "xref": "paper", "yref": "paper", "x": 0.5, "y": 0.5,
                                    "showarrow": False, "font": {"size": 13, "color": "#6E7781"}}])
    return fig


CSS = """
body { background: #F6F8FA; font-family: %s; }
.tc-header { background: #ffffff; border-bottom: 1px solid #D0D7DE; padding: 14px 20px; margin-bottom: 14px; }
.tc-eyebrow { font-size: 11px; letter-spacing: .12em; color: #0072B2; font-weight: 600; }
.tc-title { font-size: 24px; font-weight: 600; margin: 2px 0 2px 0; }
.tc-subtitle { color: #57606A; font-size: 14px; }
.tc-card { background: #fff; border: 1px solid #D0D7DE; border-radius: 6px; padding: 10px 14px; height: 100%%; }
.tc-card-label { font-size: 12px; color: #57606A; text-transform: uppercase; letter-spacing: .04em; }
.tc-card-value { font-size: 26px; font-weight: 600; line-height: 1.2; margin-top: 4px; }
.tc-card-note { font-size: 12px; color: #6E7781; }
.tc-panel { background: #fff; border: 1px solid #D0D7DE; border-radius: 6px; padding: 6px 8px; height: 100%%; }
.tc-section { font-size: 13px; font-weight: 600; color: #57606A; text-transform: uppercase; letter-spacing: .06em;
              margin: 18px 0 8px 2px; }
.tc-footer { color: #6E7781; font-size: 12px; padding: 16px 4px 24px 4px; }
.tc-narrative { font-size: 15px; line-height: 1.55; }
""" % FONT


def index_string(title: str) -> str:
    """Dash page template with the shared CSS inlined (no extra asset folder needed)."""
    return ("<!DOCTYPE html><html><head>{%metas%}<title>" + title + "</title>{%favicon%}{%css%}"
            "<style>" + CSS + "</style></head><body>{%app_entry%}<footer>{%config%}{%scripts%}{%renderer%}"
            "</footer></body></html>")


def run(app, default_port: int) -> None:
    app.run(host=os.getenv("DASH_HOST", "127.0.0.1"), port=int(os.getenv("DASH_PORT", default_port)),
            debug=os.getenv("DASH_DEBUG", "0") == "1")
