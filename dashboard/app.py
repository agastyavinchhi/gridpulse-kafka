"""GridPulse live dashboard (Part 5).

Reads only from the database (meter_readings, grid_load_minute,
meter_forecasts). It computes no derived results of its own: the per-minute
grid load comes from the load_aggregator consumer and the anomaly flags from
the anomaly_detector consumer.

The live section re-runs every few seconds by itself (st.fragment run_every),
so there is no refresh button.

Run locally:  streamlit run dashboard/app.py
Connection:   st.secrets["DATABASE_URL"] (Streamlit Cloud) or DATABASE_URL in .env / environment.
"""

import os
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import psycopg
import streamlit as st

REFRESH_SECONDS = 3

# Fixed categorical order (validated palette): color follows the building type, never its rank.
TYPE_ORDER = ["residential", "office", "retail", "school", "hospital", "data_center"]
TYPE_COLORS = {
    "residential": "#2a78d6", "office": "#eb6834", "retail": "#1baf7a",
    "school": "#eda100", "hospital": "#e87ba4", "data_center": "#008300",
}
TYPE_LABELS = {t: t.replace("_", " ").title() for t in TYPE_ORDER}
CRITICAL = "#d03b3b"
INK, INK_2, GRID = "#0b0b0b", "#52514e", "#e6e5e0"

st.set_page_config(page_title="GridPulse | Live city grid", page_icon="⚡", layout="wide")


# ---------- connection ----------
def database_url() -> str:
    try:
        if "DATABASE_URL" in st.secrets:
            return st.secrets["DATABASE_URL"]
    except Exception:  # no secrets.toml locally
        pass
    if os.getenv("DATABASE_URL"):
        return os.environ["DATABASE_URL"]
    env = Path(__file__).resolve().parent.parent / ".env"
    if env.exists():
        for line in env.read_text().splitlines():
            if line.startswith("DATABASE_URL="):
                return line.split("=", 1)[1].strip().strip('"')
    st.error("DATABASE_URL is not configured (st.secrets or environment).")
    st.stop()


@st.cache_resource
def get_conn():
    return psycopg.connect(database_url(), autocommit=True, prepare_threshold=None)


def query(sql: str, params: tuple = ()) -> pd.DataFrame:
    for attempt in (1, 2):
        try:
            with get_conn().cursor() as cur:
                cur.execute(sql, params)
                cols = [c.name for c in cur.description]
                return pd.DataFrame(cur.fetchall(), columns=cols)
        except psycopg.OperationalError:
            get_conn.clear()  # stale connection: reconnect once
            if attempt == 2:
                raise


# ---------- chart helpers ----------
def style(fig: go.Figure, height: int = 320, y_title: str = "", x_title: str = "") -> go.Figure:
    fig.update_layout(
        height=height, margin=dict(l=8, r=8, t=8, b=8),
        paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
        font=dict(color=INK_2, size=12), hovermode="x unified",
        legend=dict(orientation="h", yanchor="bottom", y=1.02, x=0, traceorder="normal", font=dict(color=INK_2)),
    )
    fig.update_xaxes(showgrid=False, linecolor=GRID, title=x_title)
    fig.update_yaxes(gridcolor=GRID, zeroline=False, title=y_title, rangemode="tozero")
    return fig


def fmt_kw(kw: float) -> str:
    return f"{kw / 1000:,.2f} MW" if kw >= 1000 else f"{kw:,.0f} kW"


# ---------- page ----------
st.title("⚡ GridPulse: live city electricity grid")
st.caption(
    "40 smart meters stream readings → Kafka topic `meter-readings` → Postgres. "
    "Per-minute grid load is computed by a stream-processing consumer; anomalies by a per-meter forecasting model."
)

c1, c2 = st.columns([1, 2])
minutes = c1.segmented_control("Time range", [15, 30, 60], default=30, format_func=lambda m: f"Last {m} min") or 30
meters = query("SELECT DISTINCT meter_id FROM meter_readings ORDER BY 1")
meter_list = meters["meter_id"].tolist() if not meters.empty else []
default_meter = meter_list.index("MTR-OFF-01") if "MTR-OFF-01" in meter_list else 0
chosen_meter = c2.selectbox("Meter for the forecast chart", meter_list, index=default_meter) if meter_list else None


@st.fragment(run_every=REFRESH_SECONDS)
def live(minutes: int, chosen_meter: str | None):
    # Anchor every window to the newest event, so the page still shows the last
    # stretch of data if the pipeline is paused.
    head = query("""
        SELECT max(event_ts) AS latest, count(*) AS total,
               extract(epoch FROM now() - max(event_ts)) AS age_s
        FROM meter_readings""")
    if head.empty or head.loc[0, "total"] == 0:
        st.info("No readings yet. Start the producer and consumers (see README).")
        return
    latest, total, age_s = head.loc[0, "latest"], int(head.loc[0, "total"]), float(head.loc[0, "age_s"])

    status = "🟢 Live" if age_s < 30 else "⏸️ Paused"
    st.markdown(f"**{status}** · newest reading {age_s:,.0f} s ago · auto-refresh every {REFRESH_SECONDS} s")

    since = latest - pd.Timedelta(minutes=minutes)
    recent = query("""
        SELECT meter_id, building_type, neighborhood, event_ts, sim_time, power_kw, voltage_v,
               outdoor_temp_c, extract(epoch FROM ingested_at - event_ts) AS latency_s
        FROM meter_readings WHERE event_ts > %s ORDER BY event_ts""", (since,))
    last_min = recent[recent["event_ts"] > latest - pd.Timedelta(seconds=60)]
    current = recent.sort_values("event_ts").groupby("meter_id").tail(1)
    current_now = current[current["event_ts"] > latest - pd.Timedelta(seconds=30)]
    fc = query("""
        SELECT meter_id, building_type, event_ts, actual_kw, forecast_kw, z_score,
               is_anomaly, anomaly_kind, fault_injected
        FROM meter_forecasts WHERE event_ts > %s ORDER BY event_ts""", (since,))
    anomalies = fc[fc["is_anomaly"]] if not fc.empty else fc

    # ---- summary numbers ----
    k = st.columns(6)
    k[0].metric("Current grid load", fmt_kw(current_now["power_kw"].sum()),
                help="Sum of each meter's latest reading (last 30 s).")
    k[1].metric("Readings stored", f"{total:,}", f"+{len(last_min):,} last min")
    k[2].metric("Meters reporting", f"{current_now['meter_id'].nunique()} / 40")
    k[3].metric("Avg voltage", f"{last_min['voltage_v'].mean():.1f} V" if not last_min.empty else "–")
    k[4].metric(f"Anomalies ({minutes} min)", f"{len(anomalies)}")
    k[5].metric("Pipeline latency (p50)",
                f"{last_min['latency_s'].median():.1f} s" if not last_min.empty else "–",
                help="Event timestamp → row committed in the database.")

    # ---- derived result (Part 4) ----
    st.subheader("Grid load per minute by building type")
    st.caption("Derived result: tumbling 1-minute windows from the `grid-load-aggregator` consumer "
               "(table `grid_load_minute`, topic `grid-load-per-minute`). The newest minute fills in live.")
    gl = query("""
        SELECT window_start, building_type, readings, meters, avg_kw, peak_kw, total_load_kw, is_final
        FROM grid_load_minute WHERE window_start > %s ORDER BY window_start""", (since,))
    left, right = st.columns([3, 2])
    if gl.empty:
        left.info("Waiting for the first window from the aggregator…")
    else:
        fig = go.Figure()
        for t in TYPE_ORDER:
            d = gl[gl["building_type"] == t]
            if d.empty:
                continue
            fig.add_trace(go.Scatter(
                x=d["window_start"], y=d["total_load_kw"] / 1000, name=TYPE_LABELS[t], mode="lines",
                stackgroup="load", line=dict(width=1.5, color=TYPE_COLORS[t]),
                hovertemplate="%{y:.2f} MW"))
        left.plotly_chart(style(fig, 340, "Load (MW)", "Window start (UTC)"), width="stretch", key="gl")

        show = gl.sort_values(["window_start", "building_type"], ascending=[False, True]).head(18).copy()
        show["window"] = show["window_start"].dt.tz_convert(None).dt.strftime("%H:%M")
        show["state"] = show["is_final"].map({True: "final", False: "open ⏳"})
        show["building"] = show["building_type"].map(TYPE_LABELS)
        right.dataframe(
            show[["window", "building", "meters", "readings", "total_load_kw", "peak_kw", "state"]],
            hide_index=True, height=340, width="stretch",
            column_config={"total_load_kw": st.column_config.NumberColumn("load kW", format="%.0f"),
                           "peak_kw": st.column_config.NumberColumn("peak kW", format="%.0f")})

    # ---- domain charts ----
    a, b = st.columns(2)
    with a:
        st.subheader("Demand over the simulated day")
        st.caption("Average reading per building type in 10-minute simulated-clock bins (clock runs 60× real time).")
        prof = recent.assign(bin=recent["sim_time"].dt.floor("10min")) \
                     .groupby(["bin", "building_type"], as_index=False)["power_kw"].mean()
        fig = go.Figure()
        for t in TYPE_ORDER:
            d = prof[prof["building_type"] == t]
            if not d.empty:
                fig.add_trace(go.Scatter(x=d["bin"], y=d["power_kw"], name=TYPE_LABELS[t], mode="lines",
                                         line=dict(width=2, color=TYPE_COLORS[t]), hovertemplate="%{y:.0f} kW"))
        st.plotly_chart(style(fig, 320, "Avg kW per meter", "Simulated local time"), width="stretch", key="prof")
    with b:
        st.subheader("Current load by neighborhood")
        st.caption("Each meter's latest reading, summed per neighborhood and stacked by building type.")
        nb = current_now.groupby(["neighborhood", "building_type"], as_index=False)["power_kw"].sum()
        order = nb.groupby("neighborhood")["power_kw"].sum().sort_values().index.tolist()
        fig = go.Figure()
        for t in TYPE_ORDER:
            d = nb[nb["building_type"] == t].set_index("neighborhood")["power_kw"].reindex(order).fillna(0.0)
            fig.add_trace(go.Bar(y=order, x=d, name=TYPE_LABELS[t], orientation="h",
                                 marker=dict(color=TYPE_COLORS[t], line=dict(color="#fcfcfb", width=2)),
                                 hovertemplate="%{x:.0f} kW"))
        fig.update_layout(barmode="stack", hovermode="y unified")
        st.plotly_chart(style(fig, 320, "", "kW"), width="stretch", key="nb")

    c, d = st.columns(2)
    with c:
        st.subheader("Readings per minute")
        st.caption("Stream throughput as stored in Postgres: about 240/min means all 40 meters are reporting.")
        tp = recent.assign(minute=recent["event_ts"].dt.floor("1min")).groupby("minute").size().reset_index(name="n")
        fig = go.Figure(go.Bar(x=tp["minute"], y=tp["n"], marker=dict(color=TYPE_COLORS["residential"]),
                               hovertemplate="%{y} readings"))
        st.plotly_chart(style(fig, 300, "Readings", "Minute (UTC)"), width="stretch", key="tp")
    with d:
        st.subheader("Voltage vs. load")
        st.caption("Voltage sags under heavy load and drops during equipment surges. Outages (≈0 V) are left out here; see the anomaly panel.")
        sample = recent[recent["voltage_v"] > 100].tail(1500)
        fig = go.Figure()
        for t in ["office", "hospital", "data_center"]:  # three series max on a scatter
            s = sample[sample["building_type"] == t]
            fig.add_trace(go.Scatter(x=s["power_kw"], y=s["voltage_v"], name=TYPE_LABELS[t], mode="markers",
                                       marker=dict(size=7, color=TYPE_COLORS[t], opacity=0.7,
                                                   line=dict(color="#fcfcfb", width=1)),
                                       hovertemplate="%{x:.0f} kW, %{y:.1f} V"))
        style(fig, 300, "Voltage (V)", "Power (kW)")
        fig.update_layout(hovermode="closest")
        fig.update_yaxes(rangemode="normal")
        st.plotly_chart(fig, width="stretch", key="volt")

    # ---- bonus: sequential model ----
    st.subheader("Anomaly detection: per-meter forecast vs. actual")
    st.caption("Bonus. Holt's level + trend smoothing forecasts each meter's next reading; a reading is flagged when "
               "the miss is > 5 robust standard deviations and > 25 % of the forecast.")
    m1, m2 = st.columns([3, 2])
    with m1:
        if chosen_meter and not fc.empty:
            mf = fc[fc["meter_id"] == chosen_meter]
            fig = go.Figure()
            fig.add_trace(go.Scatter(x=mf["event_ts"], y=mf["forecast_kw"], name="Forecast", mode="lines",
                                     line=dict(width=2, color=INK_2, dash="dot"), hovertemplate="%{y:.0f} kW"))
            fig.add_trace(go.Scatter(x=mf["event_ts"], y=mf["actual_kw"], name="Actual", mode="lines",
                                     line=dict(width=2, color=TYPE_COLORS["residential"]), hovertemplate="%{y:.0f} kW"))
            an = mf[mf["is_anomaly"]]
            fig.add_trace(go.Scatter(x=an["event_ts"], y=an["actual_kw"], name="⚠ Anomaly", mode="markers",
                                     marker=dict(size=11, color=CRITICAL, symbol="diamond",
                                                 line=dict(color="#fcfcfb", width=2)),
                                     hovertemplate="%{y:.0f} kW (anomaly)"))
            st.plotly_chart(style(fig, 320, f"{chosen_meter} (kW)", "Event time (UTC)"), width="stretch", key="fc")
    with m2:
        scored = query("""
            SELECT count(*) FILTER (WHERE is_anomaly AND fault_injected) AS tp,
                   count(*) FILTER (WHERE is_anomaly AND NOT fault_injected) AS fp,
                   count(*) FILTER (WHERE NOT is_anomaly AND fault_injected) AS fn,
                   count(*) AS n
            FROM meter_forecasts WHERE model_ready""").iloc[0]
        tp_, fp_, fn_ = int(scored["tp"]), int(scored["fp"]), int(scored["fn"])
        p = tp_ / (tp_ + fp_) if tp_ + fp_ else float("nan")
        r = tp_ / (tp_ + fn_) if tp_ + fn_ else float("nan")
        e1, e2, e3 = st.columns(3)
        e1.metric("Precision", f"{p:.0%}" if p == p else "–")
        e2.metric("Recall", f"{r:.0%}" if r == r else "–")
        e3.metric("Readings scored", f"{int(scored['n']):,}")
        st.caption("Scored against the generator's injected faults, all time, excluding each meter's 8-reading warm-up. "
                   "The model never sees that label.")
        if anomalies.empty:
            st.write("No anomalies in this time range.")
        else:
            tbl = anomalies.sort_values("event_ts", ascending=False).head(12).copy()
            tbl["time"] = tbl["event_ts"].dt.tz_convert(None).dt.strftime("%H:%M:%S")
            tbl["kind"] = "⚠ " + tbl["anomaly_kind"]
            tbl["true fault?"] = tbl["fault_injected"].map({True: "yes", False: "no"})
            st.dataframe(tbl[["time", "meter_id", "kind", "actual_kw", "forecast_kw", "z_score", "true fault?"]],
                         hide_index=True, height=250, width="stretch",
                         column_config={"actual_kw": st.column_config.NumberColumn("actual kW", format="%.0f"),
                                        "forecast_kw": st.column_config.NumberColumn("forecast kW", format="%.0f"),
                                        "z_score": st.column_config.NumberColumn("z", format="%.1f")})


live(minutes, chosen_meter)
