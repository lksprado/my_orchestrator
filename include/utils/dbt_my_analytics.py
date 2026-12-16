"""Configuração comum das DAGs do Airflow para o dbt do my_analytics (dbt__build e dbt__test).

O projeto é montado em dbt/my_analytics (em dev, bind mount de ~/workspace/my_analytics).
A conexão vem da connection postgres_dw; o target recebe o nome do ambiente
(ENV) só para o dbt saber onde está (target.name). O schema do profile é
irrelevante: generate_schema_name deriva o schema do caminho do model.
"""

import os

from airflow.sdk import Asset
from cosmos import ProfileConfig
from cosmos.profiles import PostgresUserPasswordProfileMapping

DBT_PROJECT = "/usr/local/airflow/dbt/my_analytics"
DBT_EXECUTABLE = f"{os.environ['AIRFLOW_HOME']}/dbt_venv/bin/dbt"

# Emitido pela task build_ok do dbt__build, só quando nenhum model falhou;
# é o schedule do dbt__test.
MY_ANALYTICS_BUILD = Asset("my_analytics_build")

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
