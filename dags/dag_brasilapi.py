"""BrasilAPI ISBN: dados dos catálogos brasileiros para os livros da
seed_biblioteca.

DAG do Airflow montada por include/utils/etl_dag.py. O extract lê os ISBNs da
seed seeds.seed_biblioteca (dbt) e só consulta na API os que não têm JSON no
landing; os demais vêm do landing no transform. ISBN não encontrado fica
pendente e é consultado de novo na próxima run.

Agenda igual à do google_books: a cada 60 dias por intervalo (``timedelta`` vira
``DeltaTriggerTimetable``); com ``catchup=False`` a primeira run sai ao despausar.
"""

from datetime import datetime, timedelta

from pipelines.livros.brasilapi.brasilapi_etl import CONFIG_FILE, ETLS

from include.utils.etl_dag import etl_group, source_dag

with source_dag(
    "brasilapi__livros__ingestion",
    schedule=timedelta(days=60),
    start_date=datetime(2026, 9, 30),
    tags=["books"],
    description="BrasilAPI ISBN: dados dos livros da seed_biblioteca",
) as dag:
    etl_group(CONFIG_FILE, ETLS, "livros")
