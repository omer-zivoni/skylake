"""A small Streamlit dashboard, so the pipeline has a face.

Reads the same API the rest of the world would — not the database directly. A dashboard
that bypasses its own API drifts from it, and then there are two definitions of "the
latest reading" that agree only by accident.
"""

from __future__ import annotations

import os

import pandas as pd
import requests
import streamlit as st

API = os.environ.get("SKYLAKE_API", "http://localhost:8000")

st.set_page_config(page_title="SkyLake", page_icon="🌤", layout="wide")
st.title("SkyLake")
st.caption("Kafka → Spark → Delta → MongoDB · live view from the speed layer, history from gold")


def get(path: str, **params):
    response = requests.get(f"{API}{path}", params=params, timeout=10)
    response.raise_for_status()
    return response.json()


try:
    health = get("/health")
except requests.RequestException as exc:
    st.error(f"the API is not reachable at {API} — is `make api` running? ({exc})")
    st.stop()

mongo_ok = health["backends"]["mongo"]["ok"]
duck_ok = health["backends"]["duckdb"]["ok"]
c1, c2 = st.columns(2)
c1.metric("live readings (Mongo)", "up" if mongo_ok else "down")
c2.metric("history (DuckDB)", "up" if duck_ok else "down")

stations = get("/stations")

# --- now ---------------------------------------------------------------------------
st.subheader("Right now")
st.caption("One document per station, upserted by the speed layer. Point lookup by key.")

rows = []
for station in stations:
    try:
        reading = get(f"/stations/{station['station_id']}/latest")
        rows.append(
            {
                "station": station["name"],
                "id": station["station_id"],
                "°C": reading.get("temp_c"),
                "humidity %": reading.get("humidity_pct"),
                "wind m/s": reading.get("wind_speed_ms"),
                "observed": reading.get("observed_at"),
            }
        )
    except requests.HTTPError:
        rows.append({"station": station["name"], "id": station["station_id"], "°C": None})

live = pd.DataFrame(rows)
st.dataframe(live, width="stretch", hide_index=True)
if live["°C"].notna().any():
    st.map(
        pd.DataFrame([{"lat": s["lat"], "lon": s["lon"]} for s in stations]),
        size=20000,
    )

# --- history -----------------------------------------------------------------------
st.subheader("Daily history")
st.caption(
    "From gold: invalid readings excluded, and completeness_pct saying how many were. "
    "These are the numbers to trust."
)

chosen = st.selectbox("station", [s["station_id"] for s in stations], format_func=lambda i: f"{i}")
daily = pd.DataFrame(get(f"/stations/{chosen}/daily"))

if daily.empty:
    st.info("no gold rows yet — run `make batch DATE=...`")
else:
    daily = daily.sort_values("dt")
    st.line_chart(daily.set_index("dt")[["min_temp_c", "avg_temp_c", "max_temp_c"]])
    worst = daily["completeness_pct"].min()
    st.metric("lowest completeness in range", f"{worst:.1f}%")
    st.dataframe(daily, width="stretch", hide_index=True)

# --- quality -----------------------------------------------------------------------
st.subheader("Quality gate")
st.caption("Every run, published or blocked. A blocked day is the interesting row.")

runs = get("/quality", limit=5)
if not runs:
    st.info("no quality runs recorded yet")
for run in runs:
    label = "published" if run["published"] else "BLOCKED"
    with st.expander(f"{run['dt']} — {label}", expanded=not run["published"]):
        st.dataframe(pd.DataFrame(run["checks"]), width="stretch", hide_index=True)
