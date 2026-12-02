"""Storytelling dashboard - TC-Analog Monitor (Workshop 4).

Audience: the emergency-management analyst of Workshop 1 (reads maps and time series,
knows the Saffir-Simpson scale and alert levels, is not a programmer, works under time
pressure). Reads ONLY the newest datalake_gold/storytelling_*.parquet with pandas.

Story flow, from overview to detail:
  1. Which storm, and what is it doing now?     -> storm picker, status cards        (US-01, US-06)
  2. What does the data say in one paragraph?   -> narrative card                    (all)
  3. Has a storm like this happened before?     -> map of tracks + similarity bars   (US-03, US-05)
  4. What did those storms do next?             -> aligned intensity curves, outcomes (US-05)
  5. Context: alerts, freshness, activity       -> alert donut, source comparison,
                                                   observations per day               (US-01, US-02, US-04)
  6. Can I trust the data right now?             -> recent events map (all storms, both sources),
                                                   data-health table: last run, watermark age,
                                                   rejected records per source       (US-02, US-07)
Clicking a bar of the similarity chart highlights that storm on the map and on the
intensity chart. The analogs describe resemblance; they are NOT a forecast.

Run:  python dashboard/storytelling_app.py    ->  http://localhost:8050 (main monitoring dashboard)
"""
from __future__ import annotations

import math
import sys
from pathlib import Path

import dash_bootstrap_components as dbc
import pandas as pd
import plotly.graph_objects as go
from dash import Dash, Input, Output, State, ctx, dash_table, dcc, html

sys.path.insert(0, str(Path(__file__).resolve().parent))
import common as c  # noqa: E402

PORT = 8050
REFRESH_MS = 5 * 60 * 1000
SOURCE = "Gold storytelling file (TC-Analog Monitor), built from IBTrACS v04r01 and GDACS"
BASINS = {"NA": "North Atlantic", "EP": "Eastern Pacific", "WP": "Western Pacific", "NI": "North Indian Ocean",
          "SI": "South Indian Ocean", "SP": "South Pacific", "SA": "South Atlantic"}
COMPASS = ["north", "north-northeast", "northeast", "east-northeast", "east", "east-southeast", "southeast",
           "south-southeast", "south", "south-southwest", "southwest", "west-southwest", "west",
           "west-northwest", "northwest", "north-northwest"]


# ------------------------------------------------------------------ data
def section(story: pd.DataFrame, name: str, storm: str | None = None) -> pd.DataFrame:
    if story.empty:
        return story
    d = story[story["section"] == name]
    return d[d["storm_id"] == storm] if storm else d


def label(row) -> str:
    return row["storm_name"] if isinstance(row["storm_name"], str) and row["storm_name"] else row["storm_id"]


def storms(story: pd.DataFrame) -> pd.DataFrame:
    """One row per current storm with its status metrics (wide)."""
    cs = section(story, "current_status")
    if cs.empty:
        return pd.DataFrame()
    val = cs.pivot_table(index="storm_id", columns="metric", values="value", aggfunc="first")
    txt = cs.dropna(subset=["value_text"]).pivot_table(index="storm_id", columns="metric", values="value_text",
                                                       aggfunc="first")
    base = cs.groupby("storm_id").agg(storm_name=("storm_name", "first"), basin=("basin", "first"),
                                      time=("timestamp_utc", "max"), lat=("latitude", "first"),
                                      lon=("longitude", "first"))
    out = base.join(val).join(txt.add_suffix("_txt"))
    out["label"] = [label(r) for _, r in out.reset_index().iterrows()]
    keys = [k for k in ("status", "wind_kt") if k in out]
    return out.sort_values(keys, ascending=False) if keys else out


def analog_table(story: pd.DataFrame, storm: str) -> pd.DataFrame:
    a = section(story, "analogs", storm)
    a = a[a["item_id"] != "TOP5"]
    if a.empty:
        return pd.DataFrame()
    w = a.pivot_table(index=["item_id", "item_name", "rank"], columns="metric", values="value", aggfunc="first")
    band = a[a["metric"] == "sas"].drop_duplicates("item_id").set_index("item_id")["value_text"]
    w = w.reset_index().sort_values("rank")
    w["band"] = w["item_id"].map(band)
    out = section(story, "analog_outcomes", storm)
    if not out.empty:
        o = out[out["item_id"] != "TOP5"].pivot_table(index="item_id", columns="metric", values="value", aggfunc="first")
        w = w.merge(o, left_on="item_id", right_index=True, how="left", suffixes=("", "_outcome"))
    for col in ("sas", "mean_track_km", "mean_abs_dwind_kt", "doy_difference_days"):
        if col not in w:
            w[col] = float("nan")
    return w


def compass(deg) -> str:
    if deg is None or (isinstance(deg, float) and math.isnan(deg)):
        return "n/a"
    return COMPASS[int((deg % 360) / 22.5 + 0.5) % 16]


def alert_status(s) -> str:
    level = s.get("gdacs_alert_txt")
    return level if isinstance(level, str) else "no alert"


# --------------------------------------------------------------- cards
def status_cards(s: pd.Series, story: pd.DataFrame, storm: str) -> list:
    clim = section(story, "basin_climatology", storm)
    pct = clim.loc[clim["metric"] == "current_max_wind_percentile_in_basin", "value"] if not clim.empty else []
    new = section(story, "whats_new", storm)
    new_n = new.loc[new["metric"] == "new_records_24h", "value"].sum() if not new.empty else 0
    cat = s.get("sshs_category_txt")
    alert = alert_status(s)
    alert_col = {"Green": "ok", "Orange": "warn", "Red": "fail"}.get(alert)
    when = pd.to_datetime(s["time"], utc=True)
    status_txt = s.get("status_txt") if isinstance(s.get("status_txt"), str) else ""
    lat, lon = s["lat"], s["lon"]
    pos = (f"{abs(lat):.1f}°{'N' if lat >= 0 else 'S'} {abs(lon):.1f}°{'E' if lon >= 0 else 'W'}"
           if pd.notna(lat) and pd.notna(lon) else "n/a")
    return [
        c.metric_card("Strength now", c.fmt(s.get("wind_kt"), 0, " kt"),
                      f"{cat if isinstance(cat, str) else 'category n/a'} · 1-minute sustained wind"),
        c.metric_card("Strongest so far", c.fmt(s.get("max_wind_so_far_kt"), 0, " kt"),
                      f"stronger than {c.fmt(pct.iloc[0], 0, ' %')} of basin storms since 1980" if len(pct) else ""),
        c.metric_card("Heading", compass(s.get("storm_dir_deg")).capitalize(),
                      f"moving at {c.fmt(s.get('storm_speed_kt'), 0, ' kt')}"),
        c.metric_card("GDACS alert", alert, status_txt, alert_col),
        c.metric_card("Last best-track position", pos, f"{when:%d %b %H:%M} UTC" if pd.notna(when) else ""),
        c.metric_card("New records (24 h)", c.fmt(new_n, 0), "fixes and alerts added by the pipeline"),
    ]


# --------------------------------------------------------------- figures
def map_view(points: pd.DataFrame) -> dict:
    """Centre and zoom of the map. Longitudes are unwrapped around the newest point, so a
    storm near the 180th meridian (South Pacific, Western Pacific) is not shown as a whole world."""
    if points.empty:
        return {}
    ref = points["longitude"].iloc[-1]
    lon = ((points["longitude"] - ref + 180) % 360) - 180 + ref
    lat = points["latitude"]
    lon_c, lat_c = (lon.min() + lon.max()) / 2, (lat.min() + lat.max()) / 2
    span = max((lon.max() - lon.min()) * 1.25, (lat.max() - lat.min()) * 2.5, 25)
    lon_c = ((lon_c + 180) % 360) - 180
    return {"center": {"lon": lon_c, "lat": lat_c}, "projection_rotation_lon": lon_c,
            "projection_scale": max(1, min(12, 330 / span))}


def fig_map(story: pd.DataFrame, storm: str, name: str, highlight: str | None, run: str) -> go.Figure:
    title = f"Where {name} has been, and where its most similar past storms went"
    tr = section(story, "analog_tracks", storm)
    cur = section(story, "intensity_track", storm)
    cur = cur[cur["metric"] == "wind_kt"].sort_values("timestamp_utc") if not cur.empty else cur
    if cur.empty and tr.empty:
        return c.empty_figure("No track for this storm in the Gold file", title, 520)
    fig = go.Figure()
    analogs = tr[tr["rank"].fillna(0) > 0].sort_values(["rank", "offset_h"]) if not tr.empty else tr
    for i, (key, g) in enumerate(analogs.groupby("rank") if not analogs.empty else []):
        item = g["item_id"].iloc[0]
        emph = highlight is None or highlight == item
        color = c.OKABE_ITO[i % 6]
        fig.add_trace(go.Scattergeo(
            lon=g["longitude"], lat=g["latitude"], mode="lines", name=f"#{int(key)} {g['item_name'].iloc[0]}",
            line={"width": 3 if highlight == item else 2, "color": color}, opacity=1 if emph else 0.25,
            customdata=g[["offset_h", "value"]].values,
            hovertemplate="%{customdata[0]:+.0f} h from matching point<br>%{customdata[1]:.0f} kt"
                          "<extra>%{fullData.name}</extra>"))
        m = g[g["offset_h"] == 0]
        fig.add_trace(go.Scattergeo(lon=m["longitude"], lat=m["latitude"], mode="markers", showlegend=False,
                                    marker={"size": 7, "color": color}, opacity=1 if emph else 0.25,
                                    hoverinfo="skip"))
    if not cur.empty:
        fig.add_trace(go.Scattergeo(
            lon=cur["longitude"], lat=cur["latitude"], mode="lines+markers", name=f"{name} (now)",
            line={"width": 4, "color": c.CURRENT_COLOR}, marker={"size": 4, "color": c.CURRENT_COLOR},
            customdata=cur[["value"]].values, text=pd.to_datetime(cur["timestamp_utc"]).dt.strftime("%d %b %H:%M UTC"),
            hovertemplate="%{text}<br>%{customdata[0]:.0f} kt<extra>" + name + "</extra>"))
        last = cur.iloc[-1]
        fig.add_trace(go.Scattergeo(lon=[last["longitude"]], lat=[last["latitude"]], mode="markers", showlegend=False,
                                    marker={"size": 13, "color": c.CURRENT_COLOR, "symbol": "star"},
                                    hovertemplate="Last position<extra></extra>"))
    view = map_view(pd.concat([cur[["longitude", "latitude"]], tr[["longitude", "latitude"]]]).dropna())
    fig.update_geos(showcountries=True, countrycolor="#BFC5CC", showland=True, landcolor="#EEF0F2",
                    showocean=True, oceancolor="#F7FBFF", showcoastlines=True, coastlinecolor="#9AA4AE",
                    projection_type="natural earth", lataxis_showgrid=True, lonaxis_showgrid=True,
                    lataxis_gridcolor="#E1E4E8", lonaxis_gridcolor="#E1E4E8", **view)
    fig = c.style_figure(fig, title, f"{SOURCE}, sections intensity_track and analog_tracks, run {run}. "
                                     "Dots: matching point of each past storm.", height=520)
    fig.update_layout(legend={"orientation": "v", "y": 0.5, "yanchor": "middle", "x": 1.01, "xanchor": "left"},
                      margin={"l": 0, "r": 0, "t": 50, "b": 70})
    return fig


def fig_similarity(an: pd.DataFrame, name: str, highlight: str | None, run: str) -> go.Figure:
    title = f"The 5 past storms most similar to {name}"
    if an.empty:
        return c.empty_figure("No historical storm passed within 300 km with a full 48-hour window", title)
    d = an.sort_values("rank", ascending=False)
    colors = [c.BAND_COLORS.get(b, "#999999") for b in d["band"]]
    line = [3 if highlight == i else 0 for i in d["item_id"]]
    fig = go.Figure(go.Bar(
        y=d["item_name"], x=d["sas"], orientation="h", showlegend=False,
        marker={"color": colors, "line": {"width": line, "color": "#000000"}},
        text=[f"{v:.0f} · {b}" for v, b in zip(d["sas"], d["band"])], textposition="outside",
        customdata=d[["item_id", "mean_track_km", "mean_abs_dwind_kt", "doy_difference_days"]].values,
        hovertemplate="<b>%{y}</b><br>similarity %{x:.0f}/100<br>tracks %{customdata[1]:.0f} km apart on average"
                      "<br>wind differs by %{customdata[2]:.0f} kt<br>%{customdata[3]:.0f} days apart in the season"
                      "<extra>click to highlight</extra>"))
    fig.update_xaxes(range=[0, 125])
    return c.style_figure(fig, title, f"{SOURCE}, section analogs, run {run}. Score 0–100; high ≥ 70, "
                                      "moderate 40–69.", "Similarity score (0–100)", None, height=330)


def fig_intensity(story: pd.DataFrame, storm: str, name: str, highlight: str | None, run: str) -> go.Figure:
    title = f"Wind of {name} compared with its past look-alikes"
    tr = section(story, "analog_tracks", storm)
    cur = section(story, "intensity_track", storm)
    cur = cur[cur["metric"] == "wind_kt"].sort_values("timestamp_utc") if not cur.empty else cur
    if tr.empty and cur.empty:
        return c.empty_figure("No intensity data for this storm", title)
    fig = go.Figure()
    fig.add_vrect(x0=0, x1=72, fillcolor="#F2F4F7", line_width=0, layer="below",
                  annotation_text="what the past storms did next (not a forecast)", annotation_position="top left",
                  annotation_font={"size": 11, "color": "#57606A"})
    past = tr[tr["rank"].fillna(0) > 0].sort_values("offset_h") if not tr.empty else tr
    for i, (key, g) in enumerate(past.groupby("rank") if not past.empty else []):
        item = g["item_id"].iloc[0]
        emph = highlight is None or highlight == item
        fig.add_trace(go.Scatter(x=g["offset_h"], y=g["value"], mode="lines", name=f"#{int(key)} {g['item_name'].iloc[0]}",
                                 line={"width": 3 if highlight == item else 1.8, "color": c.OKABE_ITO[i % 6]},
                                 opacity=1 if emph else 0.25,
                                 hovertemplate="%{x:+.0f} h: %{y:.0f} kt<extra>%{fullData.name}</extra>"))
    if not cur.empty:
        t = pd.to_datetime(cur["timestamp_utc"])
        h = (t - t.max()).dt.total_seconds() / 3600
        fig.add_trace(go.Scatter(x=h, y=cur["value"], mode="lines+markers", name=f"{name} (now)",
                                 line={"width": 4, "color": c.CURRENT_COLOR}, marker={"size": 4},
                                 hovertemplate="%{x:+.0f} h: %{y:.0f} kt<extra>" + name + "</extra>"))
    for kt, lab in [(34, "tropical storm"), (64, "Category 1"), (96, "Category 3")]:
        fig.add_hline(y=kt, line={"dash": "dot", "width": 1, "color": "#9AA4AE"}, annotation_text=lab,
                      annotation_position="bottom right", annotation_font={"size": 10, "color": "#6E7781"})
    fig.update_xaxes(range=[-96, 72], dtick=24, zeroline=True, zerolinecolor="#57606A")
    return c.style_figure(fig, title, f"{SOURCE}, sections intensity_track and analog_tracks, run {run}. "
                                      "0 h = last observation of the current storm = matching point of each past storm.",
                          "Hours from now (past storms: from their matching point)", "Sustained wind (kt)", height=420)


def fig_outcomes(an: pd.DataFrame, run: str) -> go.Figure:
    title = "Wind change of each look-alike 48 hours after its match"
    if an.empty or "dwind_48h_kt" not in an:
        return c.empty_figure("No outcome data", title)
    d = an.sort_values("rank", ascending=False)
    vals = d["dwind_48h_kt"]
    colors = ["#D55E00" if v > 0 else "#0072B2" for v in vals.fillna(0)]
    land = d["landfall_72h"].fillna(0) if "landfall_72h" in d else pd.Series(0, index=d.index)
    text = [("no data" if pd.isna(v) else f"{v:+.0f} kt") + (" · reached land" if lf == 1 else "")
            for v, lf in zip(vals, land)]
    fig = go.Figure(go.Bar(y=d["item_name"], x=vals.fillna(0), orientation="h", marker_color=colors, text=text,
                           textposition="outside", cliponaxis=False, name="change in 48 h",
                           hovertemplate="<b>%{y}</b><br>%{text}<extra></extra>"))
    fig.add_vline(x=0, line={"width": 1, "color": "#57606A"})
    lo, hi = min(0, vals.min(skipna=True) if vals.notna().any() else 0), max(0, vals.max(skipna=True) if vals.notna().any() else 0)
    pad = max(15, (hi - lo) * 0.45)
    fig.update_xaxes(range=[lo - (pad if lo < 0 else 2), hi + pad])
    return c.style_figure(fig, title, f"{SOURCE}, section analog_outcomes, run {run}. Orange: strengthened; blue: "
                                      "weakened. History, not a forecast.", "Change in wind after 48 h (kt)", None,
                          height=330, legend=False)


def fig_alerts(story: pd.DataFrame, run: str) -> go.Figure:
    title = "Alert level of the storms in the GDACS feed"
    al = section(story, "gdacs_alerts")
    al = al[al["metric"] == "alert_score"] if not al.empty else al
    if al.empty:
        return c.empty_figure("No GDACS alerts in the Gold file", title)
    key = al["storm_name"].fillna(al["storm_id"])
    latest = al.assign(key=key).sort_values("timestamp_utc").groupby("key").tail(1)
    counts = latest["value_text"].value_counts().reindex(["Green", "Orange", "Red"], fill_value=0)
    fig = go.Figure(go.Pie(labels=list(counts.index), values=list(counts.values), hole=0.55, sort=False,
                           marker={"colors": [c.ALERT_COLORS[k] for k in counts.index]},
                           text=[f"{k}<br>{v}" if v else "" for k, v in counts.items()], textinfo="text",
                           hovertemplate="%{label}: %{value} storms<extra></extra>"))
    fig.add_annotation(text=f"{int(counts.sum())}<br>storms", showarrow=False, font={"size": 16})
    return c.style_figure(fig, title, f"{SOURCE}, section gdacs_alerts (latest episode of each storm), run {run}.",
                          height=340)


def fig_sources(story: pd.DataFrame, run: str) -> go.Figure:
    title = "Peak wind reported by each source"
    sc = section(story, "source_comparison")
    if sc.empty:
        return c.empty_figure("No storm present in both sources", title)
    w = sc.assign(name=sc["storm_name"].fillna(sc["storm_id"])).pivot_table(
        index="name", columns="metric", values="value", aggfunc="first").reset_index()
    for col in ("ibtracs_max_wind_kt", "gdacs_peak_wind_kt", "gdacs_lead_h"):
        if col not in w:
            w[col] = float("nan")
    fig = go.Figure()
    fig.add_trace(go.Bar(x=w["name"], y=w["ibtracs_max_wind_kt"], name="IBTrACS best track",
                         marker_color=c.SOURCE_COLORS["ibtracs_active"],
                         hovertemplate="%{x}: %{y:.0f} kt<extra>IBTrACS</extra>"))
    fig.add_trace(go.Bar(x=w["name"], y=w["gdacs_peak_wind_kt"], name="GDACS alert feed",
                         marker_color=c.SOURCE_COLORS["gdacs_tc"], customdata=w[["gdacs_lead_h"]].values,
                         hovertemplate="%{x}: %{y:.0f} kt<br>last GDACS update %{customdata[0]:+.0f} h vs IBTrACS"
                                       "<extra>GDACS</extra>"))
    for _, r in w.dropna(subset=["gdacs_lead_h"]).iterrows():
        top = max(v for v in (r["ibtracs_max_wind_kt"], r["gdacs_peak_wind_kt"]) if pd.notna(v)) \
            if pd.notna(r["ibtracs_max_wind_kt"]) or pd.notna(r["gdacs_peak_wind_kt"]) else 0
        fig.add_annotation(x=r["name"], y=top, text=f"GDACS update {r['gdacs_lead_h']:+.0f} h vs IBTrACS", showarrow=False,
                           yshift=12, font={"size": 10})
    fig.update_layout(barmode="group")
    return c.style_figure(fig, title, f"{SOURCE}, section source_comparison, run {run}. Hours: last GDACS update "
                                      "minus last IBTrACS fix.", None, "Peak sustained wind (kt)", height=340)


def fig_activity(story: pd.DataFrame, run: str) -> go.Figure:
    title = "Observations per day for each storm"
    it = section(story, "intensity_track")
    it = it[it["metric"] == "wind_kt"] if not it.empty else it
    if it.empty:
        return c.empty_figure("No observations", title)
    it = it.assign(day=pd.to_datetime(it["timestamp_utc"]).dt.floor("D"), name=it["storm_name"].fillna(it["storm_id"]))
    t = it.groupby(["day", "name"]).size().unstack(fill_value=0)
    fig = go.Figure()
    for i, n in enumerate(t.columns):
        fig.add_trace(go.Bar(x=t.index, y=t[n], name=str(n), marker_color=c.OKABE_ITO[i % 8],
                             hovertemplate="%{x|%d %b}: %{y} observations<extra>" + str(n) + "</extra>"))
    fig.update_layout(barmode="stack")
    fig.update_xaxes(tickformat="%d %b")
    return c.style_figure(fig, title, f"{SOURCE}, section intensity_track, run {run}. Best-track positions every "
                                      "3 hours while a storm is active.", "Day (UTC)", "Observations", height=340)


def fig_recent(recent: pd.DataFrame | None) -> go.Figure:
    title = "Storms in the database, last 30 days of data"
    if recent is None or recent.empty:
        return c.empty_figure("Database not reachable: run the pipeline (docker compose up -d)", title, 420)
    fig = go.Figure()
    for kind, sym, label in (("tc_track_fix", "circle", "IBTrACS last best-track fix"),
                             ("tc_alert_episode", "diamond", "GDACS last alert")):
        d = recent[recent["event_type"] == kind]
        if d.empty:
            continue
        names = d["storm_name"].fillna(d["storm_key"]).astype(str)
        colors = d["alert_level"].map(c.ALERT_COLORS).fillna(c.SOURCE_COLORS["ibtracs_active"]) \
            if kind == "tc_alert_episode" else c.SOURCE_COLORS["ibtracs_active"]
        fig.add_trace(go.Scattergeo(
            lon=d["longitude"], lat=d["latitude"], mode="markers+text", name=label, text=names,
            textposition="top center", textfont={"size": 10},
            marker={"size": 9 if kind == "tc_track_fix" else 11, "symbol": sym, "color": colors,
                    "line": {"width": 1, "color": "#FFFFFF"}},
            customdata=d[["ts", "severity", "group_id"]].astype(str).values,
            hovertemplate="<b>%{text}</b><br>%{customdata[0]}<br>%{customdata[1]} kt<br>storm group %{customdata[2]}"
                          "<extra>" + label + "</extra>"))
    fig.update_geos(showcountries=True, countrycolor="#BFC5CC", showland=True, landcolor="#EEF0F2",
                    showocean=True, oceancolor="#F7FBFF", projection_type="natural earth")
    return c.style_figure(fig, title, "PostgreSQL view v_recent_events (event, event_group). Diamonds: GDACS "
                                      "alerts coloured by alert level; circles: IBTrACS.", height=420)


HEALTH_COLUMNS = [{"name": "Source", "id": "source"}, {"name": "Last run (UTC)", "id": "last_run"},
                  {"name": "Status", "id": "last_status"}, {"name": "Watermark", "id": "watermark"},
                  {"name": "Hours since last success", "id": "age"}, {"name": "Runs 24 h", "id": "runs_24h"},
                  {"name": "Failed 24 h", "id": "failed_24h"}, {"name": "Records", "id": "events"},
                  {"name": "Rejected", "id": "rejected_total"}]


def health_rows(health: pd.DataFrame | None) -> list[dict]:
    if health is None or health.empty:
        return [{"source": "database not reachable", "last_run": "", "last_status": "", "watermark": "", "age": "",
                 "runs_24h": "", "failed_24h": "", "events": "", "rejected_total": ""}]
    def txt(v):
        return "-" if v is None or (not isinstance(v, str) and pd.isna(v)) else str(v)

    out = []
    for _, r in health.sort_values("source_id").iterrows():
        key = txt(r.get("last_run_key"))
        out.append({"source": c.SOURCE_NAMES.get(r["source_id"], r["source_id"]),
                    "last_run": f"{key[6:8]}/{key[4:6]} {key[9:11]}:{key[11:13]}" if len(key) == 15 else "-",
                    "last_status": txt(r.get("last_status")), "watermark": txt(r.get("watermark")),
                    "age": c.fmt(r.get("hours_since_success"), 1), "runs_24h": int(r.get("runs_24h") or 0),
                    "failed_24h": int(r.get("failed_24h") or 0), "events": f"{int(r.get('events') or 0):,}",
                    "rejected_total": int(r.get("rejected_total") or 0)})
    return out


# ---------------------------------------------------------------- layout
def panel(*children):
    return html.Div(className="tc-panel", children=list(children))


def graph(id_: str, scroll_zoom: bool | None = None):
    config = {"displaylogo": False}
    if scroll_zoom is not None:          # maps zoom with the mouse wheel by default; off so the page scrolls
        config["scrollZoom"] = scroll_zoom
    return dcc.Graph(id=id_, config=config)


def storm_options(story: pd.DataFrame) -> list[dict]:
    st = storms(story)
    return [{"label": f"{r['label']} – {BASINS.get(r['basin'], r['basin'])}"
                      + (" (active)" if r.get("status") == 1 else ""), "value": sid} for sid, r in st.iterrows()]


def build_layout():
    gold = c.load_latest("storytelling")
    options = storm_options(gold.df)
    return html.Div([
        dcc.Interval(id="tick", interval=REFRESH_MS),
        dcc.Store(id="highlight"),
        c.header("Is this storm like any storm we have seen before?",
                 "Current tropical cyclones compared with their five most similar storms since 1980", gold,
                 extra=[html.Button("Refresh", id="refresh", n_clicks=0, className="btn btn-sm btn-outline-primary mt-1")]),
        html.Div(className="container-fluid px-4", children=[
            dbc.Row(className="g-2 align-items-center mt-1", children=[
                dbc.Col(html.B("Choose a storm"), width="auto"),
                dbc.Col(dcc.Dropdown(id="storm", options=options, clearable=False,
                                     value=options[0]["value"] if options else None), xs=12, md=5),
                dbc.Col(html.Span("Storms with a best-track position in the last 7 days of data.",
                                  className="small text-muted")),
            ]),
            html.Div("1 · What is the storm doing now?", className="tc-section"),
            dbc.Row(id="cards", className="g-2"),
            html.Div("2 · In one paragraph", className="tc-section"),
            panel(html.Div(id="narrative", className="tc-narrative p-2")),
            html.Div("3 · Has a storm like this happened before?", className="tc-section"),
            dbc.Row(className="g-3", children=[
                dbc.Col(lg=8, children=panel(graph("fig-map", scroll_zoom=False))),
                dbc.Col(lg=4, children=panel(graph("fig-sim"),
                                             html.Div("Tip: click a bar to highlight that storm on the map and on "
                                                      "the wind chart; click it again to show all.",
                                                      className="small text-muted px-2 pb-1"))),
            ]),
            html.Div("4 · What did those storms do next?", className="tc-section"),
            dbc.Row(className="g-3", children=[
                dbc.Col(lg=8, children=panel(graph("fig-int"))),
                dbc.Col(lg=4, children=panel(graph("fig-out"))),
            ]),
            html.Div("5 · Context: alerts, sources and activity", className="tc-section"),
            dbc.Row(className="g-3", children=[
                dbc.Col(lg=4, children=panel(graph("fig-alerts"))),
                dbc.Col(lg=4, children=panel(graph("fig-sources"))),
                dbc.Col(lg=4, children=panel(graph("fig-activity"))),
            ]),
            html.Div("6 \u00b7 Can I trust the data right now?", className="tc-section"),
            dbc.Row(className="g-3", children=[
                dbc.Col(lg=6, children=panel(graph("fig-recent"))),
                dbc.Col(lg=6, children=panel(
                    html.Div("Data health per source", className="fw-semibold px-2 pt-2"),
                    dash_table.DataTable(
                        id="health-table", columns=HEALTH_COLUMNS, data=[], page_action="none",
                        style_table={"overflowX": "auto"},
                        style_cell={"fontFamily": c.FONT, "fontSize": 13, "padding": "6px", "textAlign": "left",
                                    "whiteSpace": "normal", "height": "auto"},
                        style_header={"fontWeight": "600", "backgroundColor": "#F6F8FA"},
                        style_data_conditional=[
                            {"if": {"filter_query": '{last_status} = "failed"', "column_id": "last_status"},
                             "backgroundColor": c.STATUS_COLORS["fail"], "color": "white"},
                            {"if": {"filter_query": '{last_status} = "success"', "column_id": "last_status"},
                             "backgroundColor": c.STATUS_COLORS["ok"], "color": "white"},
                            {"if": {"filter_query": '{last_status} = "not_modified"', "column_id": "last_status"},
                             "backgroundColor": c.STATUS_COLORS["info"], "color": "white"}]),
                    html.Div("From the PostgreSQL view v_data_health (ingestion_run, ingestion_state, "
                             "rejected_record). 'not_modified' = the source answered HTTP 304: nothing new.",
                             className="small text-muted px-2 pb-2 pt-1"))),
            ]),
            html.Div(className="tc-footer", children=[
                html.B("Similar past storms are shown to give context; they are not a forecast. "),
                "For official forecasts and warnings follow the responsible national meteorological service. "
                "Data: IBTrACS v04r01 (NOAA NCEI, doi:10.25921/82ty-9e16) and GDACS (European Commission JRC / UN "
                "OCHA), processed by the TC-Analog Monitor pipeline. Colours: Okabe-Ito palette."]),
        ]),
    ])


app = Dash(__name__, title="TC-Analog Monitor – Storytelling", external_stylesheets=[dbc.themes.FLATLY])
app.index_string = c.index_string("TC-Analog Monitor – Storytelling")
app.layout = build_layout
server = app.server


@app.callback(Output("highlight", "data"), Input("fig-sim", "clickData"), Input("storm", "value"),
              State("highlight", "data"))
def set_highlight(click, _storm, current):
    if ctx.triggered_id != "fig-sim" or not click:
        return None
    item = click["points"][0].get("customdata", [None])[0]
    return None if item == current else item


@app.callback(
    Output("cards", "children"), Output("narrative", "children"), Output("fig-map", "figure"),
    Output("fig-sim", "figure"), Output("fig-int", "figure"), Output("fig-out", "figure"),
    Output("fig-alerts", "figure"), Output("fig-sources", "figure"), Output("fig-activity", "figure"),
    Output("storytelling-updated", "children"), Output("storytelling-file", "children"),
    Input("storm", "value"), Input("highlight", "data"), Input("refresh", "n_clicks"), Input("tick", "n_intervals"))
def render(storm, highlight, _clicks=None, _ticks=None):
    return _render(storm, highlight)


@app.callback(Output("fig-recent", "figure"), Output("health-table", "data"),
              Input("refresh", "n_clicks"), Input("tick", "n_intervals"))
def render_health(_clicks=None, _ticks=None):
    recent = c.db_frame("SELECT * FROM v_recent_events")
    health = c.db_frame("SELECT * FROM v_data_health")
    return fig_recent(recent), health_rows(health)


def _render(storm, highlight):
    gold = c.load_latest("storytelling")
    story, run = gold.df, gold.run_ts
    st = storms(story)
    file_name = gold.source_label
    if st.empty or storm not in st.index:
        msg = c.empty_figure("No current storm in the Gold file")
        return ([dbc.Col(c.metric_card("No current storm", "-", "Trigger the pipeline in Airflow"))],
                "No storm has a best-track position in the last 7 days of data.",
                msg, msg, msg, msg, fig_alerts(story, run), fig_sources(story, run), fig_activity(story, run),
                gold.updated, file_name)
    s = st.loc[storm]
    name = s["label"]
    an = analog_table(story, storm)
    nar = section(story, "narrative", storm)
    text = nar["value_text"].dropna().iloc[0] if len(nar) and nar["value_text"].notna().any() \
        else "No narrative for this storm."
    cards = [dbc.Col(x, xs=6, lg=2) for x in status_cards(s, story, storm)]
    return (cards, text, fig_map(story, storm, name, highlight, run), fig_similarity(an, name, highlight, run),
            fig_intensity(story, storm, name, highlight, run), fig_outcomes(an, run),
            fig_alerts(story, run), fig_sources(story, run), fig_activity(story, run), gold.updated, file_name)


if __name__ == "__main__":
    c.run(app, PORT)
