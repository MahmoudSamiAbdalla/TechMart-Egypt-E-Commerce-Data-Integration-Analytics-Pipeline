"""Phase 3: Streamlit + Folium + Plotly dashboard for ARGO warehouse data."""
import os

import folium
import pandas as pd
import plotly.express as px
import streamlit as st
import streamlit.components.v1 as components
from sqlalchemy import text

import argo_phase2 as p2

st.set_page_config(page_title="ARGO Ocean Dashboard", layout="wide")

# Aggregated star-schema queries pushed down to the database
SQL_PROFILES = """
    SELECT fl.FloatId, t.Year, t.FullDate, loc.Latitude, loc.Longitude, f.CycleNumber,
           AVG(f.TemperatureC) AS AvgTempC
    FROM FactOceanReadings f
    JOIN DimFloat fl ON fl.FloatKey = f.FloatKey
    JOIN DimTime t ON t.TimeKey = f.TimeKey
    JOIN DimLocation loc ON loc.LocationKey = f.LocationKey
    GROUP BY fl.FloatId, t.Year, t.FullDate, loc.Latitude, loc.Longitude, f.CycleNumber
"""
SQL_DEPTH = """
    SELECT fl.FloatId, t.Year, l.LayerName, l.DepthLayerKey,
           CAST(f.PressureDbar / 50 AS INTEGER) * 50 AS PressureBin,
           AVG(f.TemperatureC) AS AvgTempC, AVG(f.SalinityPsu) AS AvgSalinity,
           COUNT(*) AS Readings, COUNT(f.TemperatureC) AS TempN,
           COUNT(f.SalinityPsu) AS SalN, MAX(f.PressureDbar) AS MaxPressure
    FROM FactOceanReadings f
    JOIN DimFloat fl ON fl.FloatKey = f.FloatKey
    JOIN DimTime t ON t.TimeKey = f.TimeKey
    JOIN DimDepthLayer l ON l.DepthLayerKey = f.DepthLayerKey
    GROUP BY fl.FloatId, t.Year, l.LayerName, l.DepthLayerKey,
             CAST(f.PressureDbar / 50 AS INTEGER) * 50
"""


@st.cache_resource
def engine():
    return p2.get_engine(use_sqlite=bool(os.environ.get("ARGO_USE_SQLITE")))


@st.cache_data(ttl=600)
def load_data():
    with engine().connect() as c:
        return pd.read_sql(text(SQL_PROFILES), c), pd.read_sql(text(SQL_DEPTH), c)


st.title("🌊 ARGO Ocean Dashboard")
try:
    profiles, depth = load_data()
except Exception as e:
    st.error(f"Could not read the warehouse. Did you run argo_phase2.py? Details: {e}")
    st.stop()
    raise SystemExit(f"Could not read the warehouse: {e}")

# Sidebar filters
floats = sorted(profiles["FloatId"].unique())
years = sorted(profiles["Year"].unique())
sel_floats = st.sidebar.multiselect("Float ID", floats, default=floats)
sel_years = st.sidebar.multiselect("Year", years, default=years)
prof = profiles[profiles["FloatId"].isin(sel_floats) & profiles["Year"].isin(sel_years)]
dep = depth[depth["FloatId"].isin(sel_floats) & depth["Year"].isin(sel_years)]
if prof.empty:
    st.warning("No data for this filter.")
    st.stop()

# KPIs
w = dep["Readings"]
c1, c2, c3, c4, c5 = st.columns(5)
c1.metric("Readings", f"{int(w.sum()):,}")
c2.metric("Floats", prof["FloatId"].nunique())
c3.metric("Profiles", len(prof))
# Weight averages by non-null counts so missing salinity values do not skew results
temp_n = dep["TempN"].sum()
sal_n = dep["SalN"].sum()
avg_temp_str = f"{(dep['AvgTempC'] * dep['TempN']).sum() / temp_n:.2f}" if temp_n > 0 else "N/A"
avg_sal_str = f"{(dep['AvgSalinity'] * dep['SalN']).sum() / sal_n:.2f}" if sal_n > 0 else "N/A"
c4.metric("Avg temp (°C)", avg_temp_str)
c5.metric("Avg salinity (PSU)", avg_sal_str)

left, right = st.columns([3, 2])

# Float trajectories map
with left:
    st.subheader("Float trajectories")
    m = folium.Map(location=[prof["Latitude"].mean(), prof["Longitude"].mean()],
                   zoom_start=4, tiles="OpenStreetMap")
    palette = ["red", "blue", "green", "purple", "orange", "darkred", "cadetblue", "black"]
    for i, (fid, g) in enumerate(prof.sort_values("FullDate").groupby("FloatId")):
        color = palette[i % len(palette)]
        pts = g[["Latitude", "Longitude"]].values.tolist()
        # Split tracks across the antimeridian (dateline)
        segments, cur = [], []
        for pt in pts:
            if cur and abs(pt[1] - cur[-1][1]) > 180:
                segments.append(cur)
                cur = []
            cur.append(pt)
        segments.append(cur)
        for seg in segments:
            folium.PolyLine(seg, color=color, weight=2, opacity=0.7, tooltip=f"Float {fid}").add_to(m)
        for _, r in g.iterrows():
            temp_label = f"{r.AvgTempC:.1f} °C" if pd.notna(r.AvgTempC) else "N/A"
            folium.CircleMarker([r.Latitude, r.Longitude], radius=3, color=color, fill=True,
                                tooltip=f"{fid} cycle {r.CycleNumber} | {r.FullDate} | "
                                        f"{temp_label}").add_to(m)
    m.fit_bounds([[prof["Latitude"].min(), prof["Longitude"].min()],
                  [prof["Latitude"].max(), prof["Longitude"].max()]])
    html = m._repr_html_()
    if hasattr(st, "iframe"):
        st.iframe(html, height=480)
    else:
        components.html(html, height=480)

# Temperature vs depth profile (reversed y-axis: surface at top)
with right:
    st.subheader("Temperature vs depth")
    prof_depth = (dep.assign(wT=dep["AvgTempC"] * dep["TempN"])
                  .groupby("PressureBin", as_index=False)
                  .agg(wT=("wT", "sum"), n=("TempN", "sum")))
    prof_depth = prof_depth[prof_depth["n"] > 0]
    prof_depth["Temperature (°C)"] = prof_depth["wT"] / prof_depth["n"]
    fig = px.line(prof_depth, x="Temperature (°C)", y="PressureBin", markers=True)
    fig.update_yaxes(autorange="reversed", title="Pressure / depth (dbar)")
    st.plotly_chart(fig, width="stretch")

st.subheader("Average by depth layer and year")
layer = (dep.assign(wT=dep["AvgTempC"] * dep["TempN"], wS=dep["AvgSalinity"] * dep["SalN"])
         .groupby(["DepthLayerKey", "LayerName", "Year"], as_index=False)
         .agg(wT=("wT", "sum"), wS=("wS", "sum"), Readings=("Readings", "sum"),
              TempN=("TempN", "sum"), SalN=("SalN", "sum")))
layer["AvgTempC"] = (layer["wT"] / layer["TempN"].replace(0, float("nan"))).round(2)
layer["AvgSalinity"] = (layer["wS"] / layer["SalN"].replace(0, float("nan"))).round(2)
st.dataframe(layer.sort_values(["Year", "DepthLayerKey"])[
    ["Year", "LayerName", "AvgTempC", "AvgSalinity", "Readings"]],
    width="stretch", hide_index=True)
