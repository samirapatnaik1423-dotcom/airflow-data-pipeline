from airflow import DAG
from airflow.operators.python import PythonOperator # type: ignore
from datetime import datetime
import pandas as pd
import json
import os
import re

DATA_PATH = "/opt/airflow/data/customer_data.csv"
REPORT_PATH = "/opt/airflow/data/dq_report.json"


def run_data_quality_checks():
    if not os.path.exists(DATA_PATH):
        raise FileNotFoundError("customer_data.csv not found")

    # ✅ Read CSV and normalize missing values
    df = pd.read_csv(DATA_PATH)

    # 🔥 VERY IMPORTANT FIX
    # Convert empty strings & spaces to real NULLs
    df = df.replace(r'^\s*$', pd.NA, regex=True)

    report = {
        "row_count": len(df),
        "null_checks": {},
        "unique_checks": {},
        "column_validation": {},
        "profiling": {}
    }

    # ---------------- NULL CHECKS ----------------
    for col in df.columns:
        report["null_checks"][col] = int(df[col].isna().sum())

    # ---------------- UNIQUENESS CHECK ----------------
    if "email" in df.columns:
        report["unique_checks"]["email_duplicates"] = int(
            df["email"].duplicated().sum()
        )

    # ---------------- REGEX VALIDATION ----------------
    if "email" in df.columns:
        email_regex = r"^[\w\.-]+@[\w\.-]+\.\w+$"
        invalid_emails = df[
            df["email"].notna() &
            ~df["email"].astype(str).str.match(email_regex)
        ]
        report["column_validation"]["invalid_emails"] = len(invalid_emails)

    # ---------------- NUMERIC RANGE CHECK ----------------
    if "age" in df.columns:
        df["age"] = pd.to_numeric(df["age"], errors="coerce")

        invalid_age = df[
            df["age"].notna() &
            ((df["age"] < 18) | (df["age"] > 100))
        ]
        report["column_validation"]["invalid_age"] = len(invalid_age)

    # ---------------- DATA PROFILING ----------------
    for col in df.select_dtypes(include=["int64", "float64"]).columns:
        report["profiling"][col] = {
            "min": df[col].min(),
            "max": df[col].max(),
            "mean": round(df[col].mean(), 2)
        }

    # ---------------- WRITE REPORT ----------------
    os.makedirs(os.path.dirname(REPORT_PATH), exist_ok=True)

    with open(REPORT_PATH, "w") as f:
        json.dump(report, f, indent=4)


def validate_quality_status():
    with open(REPORT_PATH) as f:
        report = json.load(f)

    if report["unique_checks"].get("email_duplicates", 0) > 0:
        raise ValueError("❌ Data Quality Failed: Duplicate emails found")


with DAG(
    dag_id="customer_data_quality_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["dq", "customer"]
) as dag:

    dq_checks = PythonOperator(
        task_id="run_data_quality_checks",
        python_callable=run_data_quality_checks
    )

    validate = PythonOperator(
        task_id="validate_quality_status",
        python_callable=validate_quality_status
    )

    dq_checks >> validate
