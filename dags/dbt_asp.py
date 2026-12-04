"""DAG Airflow des modèles ASP."""  # necessaire pour que airflow voit le dag

from dags.common import dbt


dag = dbt.tag_build_dag(
    dag_id="dbt_asp",
    schedule=None,  # déclenché par populate_metabase_fluxiae
    tag="asp",
    build_args="--exclude-resource-type seed --indirect-selection cautious",
)
