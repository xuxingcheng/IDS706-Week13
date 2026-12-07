import os
from datetime import datetime, timezone

import altair as alt
import streamlit as st

from weather.dashboard_data import snapshot
from weather.hosted import launch_demo

AIRPORTS = {"KJFK": "JFK", "KLGA": "LaGuardia", "KEWR": "Newark", "KTEB": "Teterboro"}
AIRPORT_COLORS = ["#087e83", "#315d9d", "#967015", "#8d5186"]
CONDITIONS = ["Fair", "Cloudy", "Showers", "Squall"]
TIME = alt.X("time:T", title="Time (UTC)", scale=alt.Scale(type="utc"), axis=alt.Axis(format="%H:%M:%S"))


@st.cache_resource
def hosted_pipeline():
    return launch_demo()


def gust_chart(rows):
    labeled = rows.rename(columns={
        "gust_kt": "Observed gust",
        "forecast_kt": "Expected gust",
        "alert_threshold_kt": "Anomaly threshold",
    })
    lines = alt.Chart(labeled).transform_fold(
        ["Observed gust", "Expected gust", "Anomaly threshold"], as_=["Series", "Gust"]
    ).mark_line(point=alt.OverlayMarkDef(size=26, filled=True)).encode(
        x=TIME,
        y=alt.Y("Gust:Q", title="Gust (kt)"),
        color=alt.Color("Series:N", scale=alt.Scale(
            domain=["Observed gust", "Expected gust", "Anomaly threshold"],
            range=["#087e83", "#315d9d", "#95721b"],
        ), legend=alt.Legend(title=None, orient="top")),
        strokeDash=alt.StrokeDash("Series:N", scale=alt.Scale(
            domain=["Observed gust", "Expected gust", "Anomaly threshold"],
            range=[[1, 0], [6, 3], [2, 3]],
        ), legend=None),
        tooltip=[
            alt.Tooltip("time:T", title="UTC", format="%H:%M:%S", timeUnit="utchoursminutesseconds"),
            "Series:N", alt.Tooltip("Gust:Q", format=".1f"),
        ],
    )
    flags = alt.Chart(rows[rows["is_anomaly"] == 1]).mark_point(
        color="#b63438", filled=True, shape="diamond", size=110
    ).encode(
        x=TIME, y=alt.Y("gust_kt:Q"),
        tooltip=[
            alt.Tooltip("time:T", title="UTC", format="%H:%M:%S", timeUnit="utchoursminutesseconds"),
            alt.Tooltip("gust_kt:Q", title="Flagged gust (kt)", format=".1f"),
        ],
    )
    return (lines + flags).properties(height=280)


def visibility_chart(rows):
    return alt.Chart(rows).mark_line(point=alt.OverlayMarkDef(size=22, filled=True)).encode(
        x=TIME,
        y=alt.Y("visibility_km:Q", title="Visibility (km)", scale=alt.Scale(zero=True)),
        color=alt.Color("airport:N", title=None, scale=alt.Scale(
            domain=list(AIRPORTS), range=AIRPORT_COLORS,
        ), legend=alt.Legend(orient="top")),
        tooltip=["airport:N", alt.Tooltip("visibility_km:Q", title="Visibility (km)")],
    ).properties(height=255)


def conditions_chart(rows):
    return alt.Chart(rows).mark_bar().encode(
        x=alt.X("count():Q", title="Observations", axis=alt.Axis(tickMinStep=1)),
        y=alt.Y("airport:N", title=None, sort=list(AIRPORTS)),
        color=alt.Color("condition:N", title=None, scale=alt.Scale(
            domain=CONDITIONS, range=["#6e9f84", "#92a6c3", "#5584b9", "#77569a"],
        ), legend=alt.Legend(orient="top")),
        order=alt.Order("condition:N"),
        tooltip=["airport:N", "condition:N", alt.Tooltip("count():Q", title="Observations")],
    ).properties(height=255)


st.set_page_config(page_title="NYC Airport Weather Stream", page_icon="🌦️", layout="wide")
pipeline = hosted_pipeline() if "KAFKA_BOOTSTRAP_SERVERS" not in os.environ else None

st.title("NYC Airport Weather Stream")
st.caption("Simulated surface observations · JFK, LaGuardia, Newark and Teterboro")
airport_column, window_column = st.columns(2)
airport = airport_column.selectbox("Airport for gust chart", AIRPORTS, format_func=lambda code: f"{code} · {AIRPORTS[code]}")
minutes = window_column.selectbox("Chart window", [5, 10, 15], format_func=lambda value: f"Last {value} minutes")


@st.fragment(run_every="2s")
def live_panel():
    if pipeline is not None and pipeline.poll() is not None:
        st.error("The hosted pipeline stopped during startup. Check the app logs.")
        return

    result = snapshot(minutes)
    if result is None or result[1] is None:
        st.info("Waiting for the first Kafka observations. The dashboard refreshes every two seconds.")
        return

    total, latest, rows = result
    last_observation = datetime.fromisoformat(latest)
    age = (datetime.now(timezone.utc) - last_observation).total_seconds()
    if age > 20:
        st.warning(f"The stream is delayed. The latest observation is {age:.0f} seconds old.")
    st.caption(f"Latest observation {last_observation:%H:%M:%S} UTC · Refreshes every 2 seconds")

    observations, stations, gust, anomalies = st.columns(4)
    observations.metric("Observations stored", f"{total:,}")
    stations.metric("Airports reporting", f"{rows['airport'].nunique()} / {len(AIRPORTS)}")
    peak = rows["gust_kt"].max()
    gust.metric("Peak gust in window", f"{peak:.1f} kt" if not rows.empty else "—")
    anomalies.metric("Gust anomalies in window", int(rows["is_anomaly"].sum()))

    if rows.empty:
        st.info("No observations in the selected window.")
        return

    st.subheader(f"Gusts and anomaly threshold at {airport}")
    airport_rows = rows[rows["airport"] == airport]
    if airport_rows.empty:
        st.info("Waiting for an observation from this airport.")
    else:
        st.altair_chart(gust_chart(airport_rows), width="stretch")
        if not airport_rows["forecast_kt"].notna().any():
            st.caption("The model needs eight earlier observations from this airport before it scores gusts.")
        else:
            st.caption("Red diamonds mark gusts at or above the adaptive threshold.")

    left, right = st.columns(2)
    left.subheader("Visibility by airport")
    left.altair_chart(visibility_chart(rows), width="stretch")
    right.subheader("Weather conditions by airport")
    right.altair_chart(conditions_chart(rows), width="stretch")

    with st.expander("Recent observations"):
        recent = rows.tail(12).iloc[::-1].assign(UTC=lambda entries: entries["time"].dt.strftime("%H:%M:%S"))
        st.dataframe(
            recent[["UTC", "airport", "condition", "air_temp_c", "gust_kt", "visibility_km", "rain_rate_mm_h"]]
            .rename(columns={
                "airport": "Airport", "condition": "Condition", "air_temp_c": "Temperature (°C)",
                "gust_kt": "Gust (kt)", "visibility_km": "Visibility (km)", "rain_rate_mm_h": "Rain (mm/h)",
            }),
            hide_index=True, width="stretch",
        )


live_panel()
