# dags/hw6_build_session_summary_dag.py
from __future__ import annotations
from datetime import datetime, timedelta
import os

from airflow import DAG
from airflow.decorators import task
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

# ---- Config (pull from env; defaults match your setup) ----
DB = os.environ.get("SF_DATABASE", "USER_DB_COYOTE")
RAW = "RAW"
ANL = "ANALYTICS"
T_CHANNEL = "USER_SESSION_CHANNEL"
T_TS = "SESSION_TIMESTAMP"
T_SUMMARY = "SESSION_SUMMARY"
CONN_ID = "snowflake_default"

default_args = dict(owner="airflow", retries=0, retry_delay=timedelta(minutes=2))

# ---------- helpers ----------
def _get_conn_cursor():
    hook = SnowflakeHook(snowflake_conn_id=CONN_ID)
    conn = hook.get_conn()
    return conn, conn.cursor()

def _desc_table(db: str, schema: str, table: str):
    """Return [(name, type)] from DESCRIBE TABLE."""
    conn, cur = _get_conn_cursor()
    try:
        cur.execute(f"USE DATABASE {db}")
        cur.execute(f"USE SCHEMA {schema}")
        cur.execute(f"DESCRIBE TABLE {table}")
        return [(r[0], r[1]) for r in cur.fetchall()]
    finally:
        cur.close()
        conn.close()

def _pick(cols):
    """
    From [(NAME, TYPE), ...] choose:
      user: user_id / userid / user
      session: session_id / sessionid / session (if present)
      channel: channel / session_channel / channel_name (if present)
      ts: first TIMESTAMP*/DATE column
    """
    by_lower = {n.lower(): (n, t) for n, t in cols}

    def find_any(cands):
        for c in cands:
            if c in by_lower:
                return by_lower[c][0]
        return None

    user = find_any(["user_id", "userid", "user"])
    sess = find_any(["session_id", "sessionid", "session"])
    chan = find_any(["channel", "session_channel", "channel_name"])

    ts = None
    for n, t in cols:
        tt = t.upper()
        if tt.startswith("TIMESTAMP") or tt.startswith("DATE"):
            ts = n
            break

    return dict(user=user, session=sess, channel=chan, ts=ts)

def _q(ident: str) -> str:
    return f'"{ident}"'  # preserve case just in case

# ---------- DAG ----------
with DAG(
    dag_id="hw6_build_session_summary_dag",
    description="HW6: Join RAW tables into ANALYTICS.SESSION_SUMMARY (robust to schema variants).",
    start_date=datetime(2024, 9, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["hw6", "snowflake"],
):

    @task(task_id="create_session_summary")
    def create_session_summary():
        # Inspect both RAW tables
        ch_cols = _desc_table(DB, RAW, T_CHANNEL)
        ts_cols = _desc_table(DB, RAW, T_TS)

        ch = _pick(ch_cols)
        ts = _pick(ts_cols)

        # Must have: user in both, and a timestamp in the TS table
        missing = []
        if not ts["ts"]:
            missing.append(f"{T_TS}.<timestamp column>")
        if not ts["user"]:
            missing.append(f"{T_TS}.USER_ID")
        if not ch["user"]:
            missing.append(f"{T_CHANNEL}.USER_ID")
        if missing:
            raise RuntimeError("Missing required columns: " + ", ".join(missing))

        # Optional: session id on both (preferred join)
        have_sess_both = bool(ts["session"] and ch["session"])

        # Optional: channel column
        has_channel = ch["channel"] is not None

        fq_ch = f"{DB}.{RAW}.{T_CHANNEL}"
        fq_ts = f"{DB}.{RAW}.{T_TS}"
        fq_anl = f"{DB}.{ANL}.{T_SUMMARY}"

        user_ch = _q(ch["user"])
        user_ts = _q(ts["user"])
        ts_col = _q(ts["ts"])

        # Build join condition
        if have_sess_both:
            sess_ch = _q(ch["session"])
            sess_ts = _q(ts["session"])
            join_cond = f"c.{user_ch} = t.{user_ts} AND c.{sess_ch} = t.{sess_ts}"
            session_select = f"t.{sess_ts} AS SESSION_ID"
            dedupe_keys = "t.{0}, t.{1}".format(user_ts, sess_ts)
        else:
            join_cond = f"c.{user_ch} = t.{user_ts}"
            session_select = "NULL::STRING AS SESSION_ID"
            dedupe_keys = f"t.{user_ts}, t.{ts_col}"

        channel_select = (f"c.{_q(ch['channel'])} AS CHANNEL") if has_channel else "'unknown' AS CHANNEL"

        sql = f"""
        USE DATABASE {DB};
        CREATE SCHEMA IF NOT EXISTS {DB}.{ANL};

        CREATE OR REPLACE TABLE {fq_anl} AS
        WITH joined AS (
          SELECT
            t.{user_ts} AS USER_ID,
            {session_select},
            {channel_select},
            t.{ts_col} AS SESSION_TS,
            DATE_TRUNC('week', t.{ts_col}) AS WEEK_START,
            ROW_NUMBER() OVER (
              PARTITION BY {dedupe_keys}
              ORDER BY t.{ts_col} DESC
            ) AS rn
          FROM {fq_ts} t
          JOIN {fq_ch} c
            ON {join_cond}
        )
        SELECT USER_ID, SESSION_ID, CHANNEL, SESSION_TS, WEEK_START
        FROM joined
        WHERE rn = 1;
        """

        # Run statements one by one (Snowflake connector prefers single statements)
        stmts = [s.strip() for s in sql.split(";\n") if s.strip()]
        conn, cur = _get_conn_cursor()
        try:
            for s in stmts:
                cur.execute(s)
            # Optional: light clustering for WAU queries
            cur.execute(f"ALTER TABLE {fq_anl} CLUSTER BY (WEEK_START, CHANNEL)")
        finally:
            cur.close()
            conn.close()

    create_session_summary()

