"""dbt test do my_analytics, numa DAG do Airflow separada do build.

Agendada no asset MY_ANALYTICS_BUILD: roda só depois de um dbt__build em que
nenhum model falhou (o disparo manual continua possível). Sem retry: os testes
só validam dados, repetir não muda o resultado e só segura o job.
"""

from datetime import datetime

from airflow.sdk import DAG
from cosmos.operators.local import DbtTestLocalOperator

from include.utils.dbt_my_analytics import (
    DBT_EXECUTABLE,
    DBT_PROJECT,
    MY_ANALYTICS_BUILD,
    profile_config,
)

with DAG(
    dag_id="dbt__test",
    schedule=[MY_ANALYTICS_BUILD],
    start_date=datetime(2026, 9, 13),
    catchup=False,
    max_active_runs=1,
    # única exceção à regra retries >= 2 de tests/dags (SEM_RETRY)
    default_args={"retries": 0},
    tags=["datawarehouses"],
) as dag:
    DbtTestLocalOperator(
        task_id="my_analytics_test",
        project_dir=DBT_PROJECT,
        profile_config=profile_config,
        dbt_executable_path=DBT_EXECUTABLE,
    )
