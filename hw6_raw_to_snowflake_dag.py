from __future__ import annotations

import os
from datetime import datetime, timedelta

import numpy as np
import pandas as pd

from airflow import DAG
from airflow.decorators import task
from airflow.utils.log.logging_mixin import LoggingMixin
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from snowflake.connector.pandas_tools import write_pandas

# --- Your Snowflake setup (matches earlier homeworks) ---
SNOWFLAKE_CONN_ID = "snowflake_default"
DB = "USER_DB_COYOTE"
RAW = "RAW"
WAREHOUSE = "COYOTE_QUERY_WH"  # Connection extra already has it, but we also USE it explicitly

default_args = {
    "owner": "airflow",
    "retries": 0,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="hw6_raw_to_snowflake_dag",
    description="HW6: Load RAW tables user_session_channel and session_timestamp",
    start_date=datetime(2025, 1, 1),
    schedule=None,          # trigger manually for screenshots
    catchup=False,
    default_args=default_args,
    tags=["hw6", "etl", "snowflake", "raw"],
) as dag:

    @task(task_id="generate_user_session_channel")
    def generate_user_session_channel() -> str:
        """
        Produce a small but realistic user->channel mapping.
        Columns: USER_ID, CHANNEL, FIRST_SESSION_TS
        """
        users = [f"U{i:03d}" for i in range(1, 41)]  # 40 users
        channels = np.random.choice(
            ["organic", "paid_search", "email", "social", "referral"], size=len(users)
        )
        first_ts = pd.to_datetime("2025-08-01") + pd.to_timedelta(
            np.random.randint(0, 28, size=len(users)), unit="D"
        )
        df = pd.DataFrame(
            {"USER_ID": users, "CHANNEL": channels, "FIRST_SESSION_TS": first_ts}
        )
        out = "/opt/airflow/tmp/hw6_user_session_channel.csv"
        os.makedirs("/opt/airflow/tmp", exist_ok=True)
        df.to_csv(out, index=False)
        LoggingMixin().log.info("Generated %s (%d rows)", out, len(df))
        return out

    @task(task_id="generate_session_timestamp")
    def generate_session_timestamp() -> str:
        """
        Produce daily sessions for 12 weeks with some duplicates (to test the ELT dedupe).
        Columns: SESSION_ID, USER_ID, SESSION_TS
        """
        rng = np.random.default_rng(42)
        days = pd.date_range("2025-08-01", periods=84, freq="D")  # 12 weeks
        all_rows = []
        session_counter = 1

        users = [f"U{i:03d}" for i in range(1, 41)]
        for d in days:
            # 0–3 sessions per user per day with skew
            active_today = rng.choice(users, size=rng.integers(5, 25), replace=False)
            for u in active_today:
                k = rng.integers(1, 4)
                for _ in range(k):
                    ts = d + pd.to_timedelta(rng.integers(8, 22), unit="h")
                    all_rows.append(
                        {"SESSION_ID": f"S{session_counter:06d}", "USER_ID": u, "SESSION_TS": ts}
                    )
                    session_counter += 1

        df = pd.DataFrame(all_rows)

        # introduce a few exact-duplicate rows intentionally (for the extra-point dedupe)
        if len(df) > 10:
            dupe = df.sample(10, random_state=7)
            df = pd.concat([df, dupe], ignore_index=True)

        out = "/opt/airflow/tmp/hw6_session_timestamp.csv"
        os.makedirs("/opt/airflow/tmp", exist_ok=True)
        df.to_csv(out, index=False)
        LoggingMixin().log.info("Generated %s (%d rows incl. dupes)", out, len(df))
        return out

    def _full_refresh_table(
        csv_path: str, table_fqn: str, dtype_order: list[tuple[str, str]]
    ) -> int:
        """
        Load a CSV into Snowflake via write_pandas with a full refresh:
        - CREATE SCHEMA IF NOT EXISTS
        - DROP TABLE IF EXISTS
        - write_pandas(auto_create_table=True)
        dtype_order = [("COL", "TYPE"), ...] is used to pre-create the table in the right order.
        """
        df = pd.read_csv(csv_path)
        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
        conn = hook.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(f"USE WAREHOUSE {WAREHOUSE}")
            cur.execute(f"USE DATABASE {DB}")
            schema = table_fqn.split(".")[1]
            table = table_fqn.split(".")[2]
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {DB}.{schema}")
            cur.execute(f"DROP TABLE IF EXISTS {table_fqn}")

            # pre-create explicit column order/types
            col_defs = ", ".join([f"{c} {t}" for c, t in dtype_order])
            cur.execute(f"CREATE TABLE {table_fqn} ({col_defs})")

            # load
            write_pandas(
                conn,
                df,
                table,                 # table name only
                database=DB,
                schema=schema,
                auto_create_table=False,
            )
            return len(df)
        finally:
            cur.close()
            conn.close()

    @task(task_id="load_user_session_channel")
    def load_user_session_channel(csv_path: str) -> int:
        table = f"{DB}.{RAW}.USER_SESSION_CHANNEL"
        dtypes = [
            ("USER_ID", "STRING"),
            ("CHANNEL", "STRING"),
            ("FIRST_SESSION_TS", "TIMESTAMP_NTZ"),
        ]
        rows = _full_refresh_table(csv_path, table, dtypes)
        LoggingMixin().log.info("Loaded %d rows into %s", rows, table)
        return rows

    @task(task_id="load_session_timestamp")
    def load_session_timestamp(csv_path: str) -> int:
        table = f"{DB}.{RAW}.SESSION_TIMESTAMP"
        dtypes = [
            ("SESSION_ID", "STRING"),
            ("USER_ID", "STRING"),
            ("SESSION_TS", "TIMESTAMP_NTZ"),
        ]
        rows = _full_refresh_table(csv_path, table, dtypes)
        LoggingMixin().log.info("Loaded %d rows into %s", rows, table)
        return rows

    # --- DAG wiring (two independent ETL streams) ---
    usc_csv = generate_user_session_channel()
    st_csv = generate_session_timestamp()

    load_user_session_channel(usc_csv)
    load_session_timestamp(st_csv)

