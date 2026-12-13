"""BrasilAPI ISBN: dados dos catálogos brasileiros para os livros da
seed_biblioteca.

DAG do Airflow montada por include/utils/etl_dag.py. O extract lê os ISBNs da
seed seeds.seed_biblioteca (dbt) e só consulta na API os que não têm JSON no
landing; os demais vêm do landing no transform. ISBN não encontrado fica
pendente e é consultado de novo na próxima run.
"""

from pipelines.livros.brasilapi.brasilapi_etl import CONFIG_FILE, ETLS

from include.utils.etl_dag import etl_group, source_dag

with source_dag(
    "brasilapi__livros__ingestion",
    schedule=None,  # em validação; depois timedelta(days=60), como o google_books
    tags=["books"],
    description="BrasilAPI ISBN: dados dos livros da seed_biblioteca",
) as dag:
    etl_group(CONFIG_FILE, ETLS, "livros")
