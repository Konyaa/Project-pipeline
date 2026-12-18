"""Dashboard Streamlit (read-only) - semua angka berasal dari warehouse hasil pipeline."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

import pandas as pd  # noqa: E402
import streamlit as st  # noqa: E402
from src.common import db as dbm  # noqa: E402

st.set_page_config(page_title="Pipeline Suhu Ruang", layout="wide")
st.title("Dashboard Pipeline Suhu Ruang")
st.caption("Sumber: tabel warehouse hasil pipeline batch (REST API) dan stream (MQTT). Koneksi read-only.")


def df(sql, params=()):
    con = dbm.connect_readonly()
    try:
        return pd.read_sql_query(sql, con, params=params)
    finally:
        con.close()


@st.fragment(run_every=5)
def body():
    try:
        kpi = df("""SELECT (SELECT COUNT(*) FROM clean_readings) AS batch_valid,
                           (SELECT COUNT(*) FROM clean_stream) AS stream_valid,
                           (SELECT COUNT(*) FROM quarantine) AS karantina,
                           (SELECT COUNT(*) FROM audit_log WHERE level='ERROR') AS error_log""").iloc[0]
    except Exception as e:
        st.warning(f"Warehouse belum siap: {e}. Jalankan batch/stream terlebih dahulu."); return
    last = df("SELECT run_id,status,duration_s,rows_raw,throughput_rps,finished_at FROM run_metrics "
              "ORDER BY started_at DESC LIMIT 1")
    c = st.columns(5)
    c[0].metric("Data valid (batch)", int(kpi.batch_valid))
    c[1].metric("Data valid (stream)", int(kpi.stream_valid))
    c[2].metric("Data dikarantina", int(kpi.karantina))
    c[3].metric("Log ERROR", int(kpi.error_log))
    c[4].metric("Run batch terakhir", last.status.iloc[0] if len(last) else "-")

    t1, t2, t3, t4 = st.tabs(["Suhu per ruang", "Stream (window)", "Kualitas data", "Monitoring & log"])
    with t1:
        d = df("SELECT room_id, COUNT(*) AS n, ROUND(AVG(temperature),2) AS rata_rata "
               "FROM clean_readings GROUP BY room_id ORDER BY room_id")
        st.subheader("Rata-rata suhu per ruang (batch, data valid)")
        if d.empty: st.info("Belum ada data batch.")
        else:
            st.bar_chart(d.set_index("room_id")["rata_rata"]); st.dataframe(d, use_container_width=True)
    with t2:
        w = df("SELECT room_id, window_start, n, avg_temp, min_temp, max_temp FROM stream_agg "
               "ORDER BY window_start DESC, room_id LIMIT 300")
        st.subheader("Rata-rata suhu per ruang per window (stream)")
        if w.empty: st.info("Belum ada data stream. Jalankan producer dan consumer.")
        else:
            piv = w.pivot_table(index="window_start", columns="room_id", values="avg_temp").sort_index()
            st.line_chart(piv); st.dataframe(w.head(30), use_container_width=True)
    with t3:
        a, b = st.columns(2)
        qs = df("SELECT source, reason_code, COUNT(*) AS jumlah FROM quarantine GROUP BY source, reason_code")
        with a:
            st.subheader("Karantina per alasan")
            if not qs.empty: st.bar_chart(qs.pivot_table(index="reason_code", columns="source", values="jumlah", fill_value=0))
        with b:
            st.subheader("Sebelum vs sesudah pemrosesan (batch)")
            ba = df("""SELECT m.rows_raw AS mentah, m.rows_duplicate AS duplikat_dibuang,
                       (SELECT COUNT(*) FROM quarantine WHERE source='BATCH') AS karantina,
                       (SELECT COUNT(*) FROM clean_readings) AS valid FROM run_metrics m
                       WHERE m.status='SUCCESS' ORDER BY m.started_at DESC LIMIT 1""")
            st.caption("Rekonsiliasi: mentah = duplikat dibuang + karantina + valid")
            st.dataframe(ba, use_container_width=True)
        st.subheader("Contoh data yang dikarantina")
        st.dataframe(df("SELECT source, event_id, device_id, temperature_raw, reason_code, reason_detail "
                        "FROM quarantine ORDER BY q_id DESC LIMIT 50"), use_container_width=True)
    with t4:
        a, b = st.columns(2)
        with a:
            st.subheader("Run batch")
            st.dataframe(df("SELECT run_id,status,duration_s,rows_raw,throughput_rps,error FROM run_metrics "
                            "ORDER BY started_at DESC LIMIT 15"), use_container_width=True)
        with b:
            st.subheader("Throughput & latensi stream")
            m = df("SELECT ts, throughput_eps, avg_latency_ms FROM stream_metrics ORDER BY ts DESC LIMIT 100")
            if not m.empty: st.line_chart(m.sort_values("ts").set_index("ts"))
        lvl = st.multiselect("Level log", ["INFO", "WARNING", "ERROR"], default=["WARNING", "ERROR"])
        if lvl:
            st.dataframe(df(f"SELECT created_at, run_id, step, level, message FROM audit_log WHERE level IN "
                            f"({','.join('?' * len(lvl))}) ORDER BY log_id DESC LIMIT 100", tuple(lvl)),
                         use_container_width=True)


body()
