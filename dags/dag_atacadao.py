"""Atacadão: coleta mensal de preços da cesta pessoal.

DAG do Airflow montada por include/utils/etl_dag.py. O landing
(raw/inflation/atacadao) acumula os CSVs e cada carga refaz
raw_atacadao.atacadao_raw por inteiro a partir dele.
"""

from pipelines.precos.atacadao.atacadao_etl import CONFIG_FILE, ETLS

from include.utils.etl_dag import etl_group, source_dag

with source_dag(
    "atacadao__prices__ingestion",
    schedule="0 7 28 * *",
    tags=["inflation"],
    description="Atacadão: preços da cesta pessoal",
) as dag:
    etl_group(CONFIG_FILE, ETLS, "precos")
