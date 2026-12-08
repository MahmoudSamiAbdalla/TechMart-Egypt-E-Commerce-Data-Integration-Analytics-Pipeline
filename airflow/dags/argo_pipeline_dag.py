"""Airflow DAG: schedule the ARGO pipeline (extract -> load warehouse -> dbt marts -> checks).
"""
import os
import subprocess
import sys
from datetime import datetime, timedelta
import warnings

warnings.filterwarnings("ignore")

from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.utils.trigger_rule import TriggerRule

try:  # Airflow 3 (standard provider)
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:  # Airflow 2
    from airflow.operators.python import PythonOperator

ARGO_HOME = os.environ.get("ARGO_HOME", "/opt/airflow/argo")
sys.path.insert(0, ARGO_HOME)

default_args = {"owner": "data-eng", "retries": 2, "retry_delay": timedelta(minutes=5)}


def _use_sqlite():
    return os.environ.get("ARGO_USE_SQLITE") == "1"


def extract_and_clean():
    import argo_phase1 as p1
    p1.main()


def build_and_load():
    import argo_phase1 as p1
    import argo_phase2 as p2

    flat = p1.load_all()
    use_sqlite = _use_sqlite()
    if not use_sqlite:
        p2.ensure_database()
    engine = p2.get_engine(use_sqlite=use_sqlite)
    overwrite = os.environ.get("ARGO_OVERWRITE") == "1"
    p2.load(engine, p2.build_star(flat), overwrite=overwrite)


def dbt_run_and_test():
    if os.environ.get("ARGO_SKIP_DBT") == "1":
        raise AirflowSkipException("ARGO_SKIP_DBT=1: dbt targets SQL Server, so it is skipped in the SQLite test")
    dbt_dir = os.path.join(ARGO_HOME, "dbt_ocean")
    subprocess.run(["dbt", "run", "--profiles-dir", "."], cwd=dbt_dir, check=True)
    subprocess.run(["dbt", "test", "--profiles-dir", "."], cwd=dbt_dir, check=True)


def quality_check():
    import argo_phase2 as p2
    from sqlalchemy import text

    engine = p2.get_engine(use_sqlite=_use_sqlite())
    with engine.connect() as c:
        n = c.execute(text("SELECT COUNT(*) FROM FactOceanReadings")).scalar()
        orphans = c.execute(text(p2.CHECKS["Orphan check (must be 0)"])).scalar()
    assert n > 0, "fact table is empty"
    assert orphans == 0, f"{orphans} orphan fact rows"


with DAG(dag_id="argo_ocean_pipeline", default_args=default_args,
         start_date=datetime(2026, 1, 1), schedule="@weekly", catchup=False,
         tags=["argo", "oceans"]) as dag:
    t1 = PythonOperator(task_id="extract_and_clean", python_callable=extract_and_clean)
    t2 = PythonOperator(task_id="build_and_load_star_schema", python_callable=build_and_load)
    t3 = PythonOperator(task_id="dbt_run_and_test", python_callable=dbt_run_and_test)
    t4 = PythonOperator(task_id="quality_check", python_callable=quality_check,
                        trigger_rule=TriggerRule.NONE_FAILED)
    t1 >> t2 >> t3 >> t4