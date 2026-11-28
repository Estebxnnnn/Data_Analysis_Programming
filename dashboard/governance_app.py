"""Governance dashboard - TC-Analog Monitor (Workshop 4).

Audience: the data team. Reads ONLY the newest datalake_gold/governance_*.parquet with
pandas and shows:

* KPI summary cards: records, completeness of required fields, duplicate rate,
  schema compliance, extraction success and the status of all KPIs;
* null rate per field (horizontal bars, ordered by severity, filter by source);
* volume over time per source (records stored per day);
* outlier rate per numeric field;
* status of the KPI values by quality dimension;
* the full KPI table with value, target (threshold) and status.

Run:  python dashboard/governance_app.py      ->  http://localhost:8050
The page reloads the newest Gold file every 5 minutes and with the Refresh button.
"""
from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import dash_bootstrap_components as dbc
from dash import Dash, Input, Output, dash_table, dcc, html

sys.path.insert(0, str(Path(__file__).resolve().parent))
import common as c  # noqa: E402

PORT = 8050
REFRESH_MS = 5 * 60 * 1000
SOURCE = "Gold governance file (TC-Analog Monitor pipeline)"


# ------------------------------------------------------------------ data
def kpi(gov: pd.DataFrame, kpi_id: str) -> pd.DataFrame:
    return gov[gov["kpi_id"] == kpi_id] if not gov.empty else gov


def split_scope(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    parts = out["scope_value"].fillna("").str.split("/", n=1, expand=True)
    out["part1"] = parts[0]
    out["part2"] = parts[1] if parts.shape[1] > 1 else None
    return out


def summary_cards(gov: pd.DataFrame) -> list:
    if gov.empty:
        return [c.metric_card("No data", "-", "Run the gold_processing DAG")]
    e5 = kpi(gov, "E5")
    records = e5["value"].sum()
    storms = e5["basis_n"].sum()
    c1 = kpi(gov, "C1")
    req = c1[c1["detail"] == "required field"]
    completeness = 100 - req["value"].mean() if len(req) else float("nan")
    opt = c1[c1["detail"] != "required field"]
    u1 = kpi(gov, "U1")
    f1 = kpi(gov, "F1")
    c3 = kpi(gov, "C3")
    worst_src = c3.sort_values("value").iloc[0] if len(c3) else None
    status = gov["status"].value_counts()
    return [
        c.metric_card("Records in the current Silver view", c.fmt(records, 0),
                      f"{int(storms)} storms/events across both sources", "info"),
        c.metric_card("Completeness of required fields", c.fmt(completeness, 1, " %"),
                      f"mean null rate of optional fields {c.fmt(opt['value'].mean(), 1, ' %')}",
                      "ok" if completeness == 100 else "fail"),
        c.metric_card("Duplicate rate (cross-batch)", c.fmt(u1["value"].iloc[0] if len(u1) else None, 1, " %"),
                      "rows already in Silver when a batch arrived", "info"),
        c.metric_card("Schema compliance", c.fmt(f1["value"].iloc[0] if len(f1) else None, 1, " %"),
                      "Silver files matching the 38-field schema",
                      f1["status"].iloc[0] if len(f1) else None),
        c.metric_card("Lowest extraction success",
                      c.fmt(worst_src["value"] if worst_src is not None else None, 1, " %"),
                      c.SOURCE_NAMES.get(worst_src["scope_value"], "-") if worst_src is not None else "",
                      worst_src["status"] if worst_src is not None else None),
        c.metric_card("KPI status", f"{status.get('fail', 0)} fail · {status.get('warn', 0)} warn",
                      f"{status.get('ok', 0)} ok · {status.get('info', 0)} descriptive · {len(gov)} values",
                      "fail" if status.get("fail", 0) else ("warn" if status.get("warn", 0) else "ok")),
    ]


# --------------------------------------------------------------- figures
def fig_nulls(gov: pd.DataFrame, source: str, only_gaps: bool, run: str, hide_structural: bool = True) -> go.Figure:
    title = "Null rate per field (latest version of each record)"
    c1 = kpi(gov, "C1")
    if c1.empty:
        return c.empty_figure("KPI C1 not in this Gold file", title)
    d = split_scope(c1).rename(columns={"part1": "source", "part2": "field"})
    if source != "all":
        d = d[d["source"] == source]
    hidden = 0
    if hide_structural:                       # 100 % null = the source never publishes that field
        hidden = int((d["value"] >= 100).sum())
        d = d[d["value"] < 100]
    if only_gaps:
        keep = d.groupby("field")["value"].transform("max") > 0
        d = d[keep]
    if d.empty:
        return c.empty_figure("No field with missing values for this selection", title)
    order = d.groupby("field")["value"].max().sort_values().index.tolist()   # most severe at the top
    fig = go.Figure()
    for src, g in d.groupby("source"):
        g = g.set_index("field").reindex(order).reset_index()
        fig.add_trace(go.Bar(
            y=g["field"], x=g["value"], orientation="h", name=c.SOURCE_NAMES.get(src, src),
            marker_color=c.SOURCE_COLORS.get(src, "#999"),
            customdata=g[["detail", "basis_n"]].values,
            hovertemplate="<b>%{y}</b><br>null rate %{x:.1f} %<br>%{customdata[0]}, %{customdata[1]} records"
                          "<extra>%{fullData.name}</extra>"))
    fig.update_layout(barmode="group", bargap=0.25)
    fig.update_xaxes(range=[0, 105], ticksuffix=" %")
    h = max(360, 26 * len(order) + 150)
    note = (f"{hidden} source/field pairs that are always empty (the source never publishes the field) are hidden."
            if hide_structural else "A source that never publishes a field shows 100 %.")
    return c.style_figure(fig, title, f"{SOURCE}, KPI C1, run {run}. {note}", "Null rate (%)", None, height=h)


def fig_volume(gov: pd.DataFrame, run: str) -> go.Figure:
    title = "Records stored in Bronze per day and source"
    e3 = kpi(gov, "E3")
    if e3.empty:
        return c.empty_figure("KPI E3 not in this Gold file", title)
    d = split_scope(e3).rename(columns={"part1": "source", "part2": "day"})
    d["day"] = pd.to_datetime(d["day"])
    fig = go.Figure()
    for src, g in d.sort_values("day").groupby("source"):
        fig.add_trace(go.Bar(x=g["day"], y=g["value"], name=c.SOURCE_NAMES.get(src, src),
                             marker_color=c.SOURCE_COLORS.get(src, "#999"),
                             customdata=g[["basis_n", "detail"]].values,
                             hovertemplate="%{x|%d %b %Y}<br>%{y:,.0f} records in %{customdata[0]} files "
                                           "(%{customdata[1]})<extra>%{fullData.name}</extra>"))
    fig.update_layout(barmode="group")
    fig.update_xaxes(tickformat="%d %b", dtick=86400000)
    return c.style_figure(fig, title, f"{SOURCE}, KPI E3, run {run}. IBTrACS is stored only when NCEI publishes "
                                      f"a new file.", "Day (UTC)", "Records stored")


def fig_outliers(gov: pd.DataFrame, run: str) -> go.Figure:
    title = "Outlier rate per numeric field"
    v10 = kpi(gov, "V10")
    if v10.empty:
        return c.empty_figure("KPI V10 is computed from Workshop 4 on; this Gold file predates it", title)
    d = v10.sort_values("value")
    fig = go.Figure(go.Bar(
        y=d["scope_value"], x=d["value"], orientation="h", marker_color=c.OKABE_ITO[5],
        customdata=d[["basis_n", "detail"]].values, name="outlier rate",
        hovertemplate="<b>%{y}</b><br>%{x:.2f} % of %{customdata[0]} values<br>%{customdata[1]}<extra></extra>"))
    fig.update_xaxes(ticksuffix=" %", rangemode="tozero")
    return c.style_figure(fig, title, f"{SOURCE}, KPI V10, run {run}. Values are flagged, never deleted.",
                          "Share of values flagged (%)", None, legend=False)


def fig_status(gov: pd.DataFrame, run: str) -> go.Figure:
    title = "KPI values by quality dimension and status"
    if gov.empty:
        return c.empty_figure("No governance data", title)
    t = gov.groupby(["dimension", "status"]).size().unstack(fill_value=0)
    t = t.loc[t.sum(axis=1).sort_values().index]
    fig = go.Figure()
    for st in ["ok", "warn", "fail", "info", "n/a"]:
        if st in t:
            fig.add_trace(go.Bar(y=t.index, x=t[st], orientation="h", name=st, marker_color=c.STATUS_COLORS[st],
                                 hovertemplate="%{y}: %{x} KPI values " + st + "<extra></extra>"))
    fig.update_layout(barmode="stack")
    return c.style_figure(fig, title, f"{SOURCE}, all KPIs, run {run}. Dimensions after DAMA-DMBOK and ISO/IEC 25012.",
                          "Number of KPI values", None)


def kpi_table_data(gov: pd.DataFrame) -> list[dict]:
    if gov.empty:
        return []
    t = gov[["kpi_id", "dimension", "kpi_name", "scope_value", "value", "unit", "target", "status", "detail"]].copy()
    t["value"] = t["value"].round(2)
    t["scope_value"] = t["scope_value"].fillna("pipeline")
    order = {"fail": 0, "warn": 1, "ok": 2, "info": 3, "n/a": 4}
    t = t.sort_values(["status", "kpi_id"], key=lambda s: s.map(order) if s.name == "status" else s)
    return t.astype(object).where(t.notna(), "").to_dict("records")


TABLE_COLUMNS = [{"name": n, "id": i} for n, i in [
    ("KPI", "kpi_id"), ("Dimension", "dimension"), ("Indicator", "kpi_name"), ("Scope", "scope_value"),
    ("Value", "value"), ("Unit", "unit"), ("Target", "target"), ("Status", "status"), ("Detail", "detail")]]


# ---------------------------------------------------------------- layout
def build_layout():
    gold = c.load_latest("governance")
    gov = gold.df
    sources = sorted(split_scope(kpi(gov, "C1"))["part1"].unique()) if not gov.empty else []
    return html.Div([
        dcc.Interval(id="tick", interval=REFRESH_MS),
        c.header("Data governance dashboard", "Quality of the Bronze → Silver → Gold pipeline: "
                 "completeness, duplicates, validity, timeliness and volume", gold,
                 extra=[html.Button("Refresh", id="refresh", n_clicks=0, className="btn btn-sm btn-outline-primary mt-1")]),
        html.Div(className="container-fluid px-4", children=[
            html.Div("Summary", className="tc-section"),
            dbc.Row(id="cards", className="g-2", children=[dbc.Col(x, xs=6, lg=2) for x in summary_cards(gov)]),
            html.Div("Completeness and quality dimensions", className="tc-section"),
            dbc.Row(className="g-3", children=[
                dbc.Col(lg=7, children=html.Div(className="tc-panel", children=[
                    html.Div(className="d-flex gap-3 align-items-center px-2 pt-1 small", children=[
                        html.Span("Source"),
                        dcc.Dropdown(id="null-source", clearable=False, value="all", style={"width": 230},
                                     options=[{"label": "Both sources", "value": "all"}] +
                                             [{"label": c.SOURCE_NAMES.get(s, s), "value": s} for s in sources]),
                        dcc.Checklist(id="null-gaps", value=["gaps", "structural"], inline=True,
                                      inputStyle={"marginRight": 4}, labelStyle={"marginRight": 14},
                                      options=[{"label": "only fields with missing values", "value": "gaps"},
                                               {"label": "hide fields the source never publishes",
                                                "value": "structural"}]),
                    ]),
                    dcc.Graph(id="fig-nulls", config={"displaylogo": False}),
                ])),
                dbc.Col(lg=5, children=html.Div(className="tc-panel", children=[
                    dcc.Graph(id="fig-status", config={"displaylogo": False})])),
            ]),
            html.Div("Volume and validity", className="tc-section"),
            dbc.Row(className="g-3", children=[
                dbc.Col(lg=7, children=html.Div(className="tc-panel", children=[
                    dcc.Graph(id="fig-volume", config={"displaylogo": False})])),
                dbc.Col(lg=5, children=html.Div(className="tc-panel", children=[
                    dcc.Graph(id="fig-outliers", config={"displaylogo": False})])),
            ]),
            html.Div("All KPIs with current value and threshold", className="tc-section"),
            html.Div(className="tc-panel p-2", children=[
                dash_table.DataTable(
                    id="kpi-table", columns=TABLE_COLUMNS, data=kpi_table_data(gov), page_size=15,
                    sort_action="native", filter_action="native",
                    style_table={"overflowX": "auto"},
                    style_cell={"fontFamily": c.FONT, "fontSize": 12, "padding": "4px 8px", "textAlign": "left",
                                "whiteSpace": "normal", "height": "auto", "maxWidth": 380},
                    style_header={"fontWeight": 600, "backgroundColor": "#F6F8FA"},
                    style_data_conditional=[
                        {"if": {"filter_query": f'{{status}} = "{s}"', "column_id": "status"},
                         "backgroundColor": col, "color": "white" if s in ("ok", "fail", "info") else "black",
                         "fontWeight": 600}
                        for s, col in c.STATUS_COLORS.items()]),
                html.Div("Filter any column by typing in the row under the header (e.g. fail in Status). "
                         "Target is the threshold; descriptive KPIs have none.", className="small text-muted px-1 pt-1"),
            ]),
            html.Div(className="tc-footer", children=[
                "Source: Gold layer of the TC-Analog Monitor pipeline (Apache Airflow + PySpark), built from GDACS "
                "(European Commission JRC / UN OCHA) and IBTrACS v04r01 (NOAA NCEI). Colours: Okabe-Ito palette."]),
        ]),
    ])


app = Dash(__name__, title="TC-Analog Monitor – Governance", external_stylesheets=[dbc.themes.FLATLY])
app.index_string = c.index_string("TC-Analog Monitor – Governance")
app.layout = build_layout
server = app.server


@app.callback(
    Output("cards", "children"), Output("fig-status", "figure"), Output("fig-volume", "figure"),
    Output("fig-outliers", "figure"), Output("kpi-table", "data"),
    Output("governance-updated", "children"), Output("governance-file", "children"),
    Input("refresh", "n_clicks"), Input("tick", "n_intervals"))
def refresh(_clicks=None, _ticks=None):
    gold = c.load_latest("governance")
    gov, run = gold.df, gold.run_ts
    cards = [dbc.Col(x, xs=6, lg=2) for x in summary_cards(gov)]
    return (cards, fig_status(gov, run), fig_volume(gov, run), fig_outliers(gov, run), kpi_table_data(gov),
            gold.updated, gold.path.name if gold.path else "no Gold file found")


@app.callback(Output("fig-nulls", "figure"),
              Input("null-source", "value"), Input("null-gaps", "value"),
              Input("refresh", "n_clicks"), Input("tick", "n_intervals"))
def update_nulls(source, gaps, _clicks=None, _ticks=None):
    gold = c.load_latest("governance")
    gaps = gaps or []
    return fig_nulls(gold.df, source or "all", "gaps" in gaps, gold.run_ts, "structural" in gaps)


if __name__ == "__main__":
    c.run(app, PORT)
