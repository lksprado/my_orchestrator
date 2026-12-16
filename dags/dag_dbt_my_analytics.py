"""dbt do my_analytics (todos os domínios) via Cosmos, em duas DAGs do Airflow.

- dbt__build: seeds, snapshots e models, um por task, sem testes. Quando tudo
  termina com sucesso, a task build_ok emite o asset MY_ANALYTICS_BUILD.
- dbt__test: um único dbt test, agendado nesse asset (roda só depois de um build
  bem-sucedido; o disparo manual continua possível). Sem retry: os testes só
  validam dados e repetir não muda o resultado.

O projeto é montado em dbt/my_analytics (em dev, bind mount de ~/workspace/my_analytics).
A conexão vem da connection postgres_dw; o target recebe o nome do ambiente
(ENV) só para o dbt saber onde está (target.name). O schema do profile é
irrelevante: generate_schema_name deriva o schema do caminho do model.
"""

import os
from datetime import datetime

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG, Asset
from cosmos import (
    DbtDag,
    ExecutionConfig,
    ProfileConfig,
    ProjectConfig,
    RenderConfig,
    TestBehavior,
)
from cosmos.operators.local import DbtTestLocalOperator
from cosmos.profiles import PostgresUserPasswordProfileMapping

DBT_PROJECT = "/usr/local/airflow/dbt/my_analytics"

profile_config = ProfileConfig(
    profile_name="my_analytics",
    target_name=os.environ.get("ENV", "dev"),
    profile_mapping=PostgresUserPasswordProfileMapping(
        conn_id="postgres_dw",
        # threads vai no profile (profiles.yml), único lugar de onde o dbt lê:
        # o Cosmos não conhece "threads" em operator_args. Como cada model é uma
        # task (dbt run --select <model>), threads pesa mesmo é no dbt test da
        # DAG dbt__test. Default 1 = dev; prod define DBT_THREADS no .env.
        profile_args={
            "schema": "public",
            "threads": int(os.environ.get("DBT_THREADS", "1")),
        },
    ),
)

DBT_EXECUTABLE = f"{os.environ['AIRFLOW_HOME']}/dbt_venv/bin/dbt"

# Emitido só quando todos os models do dbt__build terminam com sucesso
MY_ANALYTICS_BUILD = Asset("my_analytics_build")

dag_dbt_my_analytics = DbtDag(
    project_config=ProjectConfig(
        dbt_project_path=DBT_PROJECT,
        project_name="my_analytics",
    ),
    profile_config=profile_config,
    render_config=RenderConfig(
        # Testes na DAG dbt__test. (after_each também não serviria: põe o teste
        # relationships na task .test da dimensão, antes de a fato existir.)
        test_behavior=TestBehavior.NONE,
    ),
    execution_config=ExecutionConfig(
        dbt_executable_path=DBT_EXECUTABLE,
    ),
    operator_args={
        # dbt_packages/ é vendorado no my_analytics: sem install_deps
        "target": profile_config.target_name,
    },
    schedule="30 9 * * *",
    start_date=datetime(2026, 9, 13),
    dag_id="dbt__build",
    default_args={"retries": 2},
    tags=["datawarehouses"],
    # Paralelismo dos models: é daqui que vem o ganho, não do threads. Default 2
    # = dev (máquina compartilhada); prod define DBT_MAX_ACTIVE_TASKS no .env.
    max_active_tasks=int(os.environ.get("DBT_MAX_ACTIVE_TASKS", "2")),
)

# Fim do build: com o trigger rule padrão (all_success), só roda se nenhum
# model falhou, e é isso que dispara o dbt__test.
with dag_dbt_my_analytics:
    folhas = list(dag_dbt_my_analytics.leaves)
    folhas >> EmptyOperator(task_id="build_ok", outlets=[MY_ANALYTICS_BUILD])

with DAG(
    dag_id="dbt__test",
    schedule=[MY_ANALYTICS_BUILD],
    start_date=datetime(2026, 9, 13),
    catchup=False,
    max_active_runs=1,
    # Sem retry (exceção à regra retries >= 2 em tests/dags): o resultado de um
    # teste não muda ao repetir, e a nova tentativa só segura o job.
    default_args={"retries": 0},
    tags=["datawarehouses"],
) as dag_dbt_my_analytics_test:
    DbtTestLocalOperator(
        task_id="my_analytics_test",
        project_dir=DBT_PROJECT,
        profile_config=profile_config,
        dbt_executable_path=DBT_EXECUTABLE,
    )
