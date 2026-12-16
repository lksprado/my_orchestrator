"""dbt build do my_analytics (todos os domínios) via Cosmos, DAG do Airflow.

Seeds, snapshots e models, um por task, sem testes: o status do run reflete só
os models. A task final build_ok só roda se nenhum model falhou e emite o asset
MY_ANALYTICS_BUILD, que dispara a DAG dbt__test (dag_dbt_my_analytics_test.py).
Configuração comum (profile, caminhos, asset) em include/utils/dbt_my_analytics.py.
"""

import os
from datetime import datetime

from airflow.providers.standard.operators.empty import EmptyOperator
from cosmos import (
    DbtDag,
    ExecutionConfig,
    ProjectConfig,
    RenderConfig,
    TestBehavior,
)

from include.utils.dbt_my_analytics import (
    DBT_EXECUTABLE,
    DBT_PROJECT,
    MY_ANALYTICS_BUILD,
    profile_config,
)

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
