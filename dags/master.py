from airflow import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.amazon.aws.operators.s3 import S3CreateBucketOperator
from airflow.sdk import TaskGroup
from functions.bronze import extract_dataset, create_bronze_master_metadata, validate_bronze_data
from functions.silver import transformation
from functions.gold import load

from datetime import datetime


default_args = {
    'owner': 'ikigami',
}


DATASETS = {
    'rd_spending': "https://ourworldindata.org/grapher/research-spending-gdp.csv?v=1&csvType=full&useColumnShortNames=true",
    "rd_researchers": "https://ourworldindata.org/grapher/researchers-in-rd-per-million-people.csv?v=1&csvType=full&useColumnShortNames=true",
    "patents": "https://ourworldindata.org/grapher/annual-patent-applications.csv?v=1&csvType=full&useColumnShortNames=true",
    "publications": "https://ourworldindata.org/grapher/scientific-and-technical-journal-articles.csv?v=1&csvType=full&useColumnShortNames=true",
    "internet_penetration": "https://ourworldindata.org/grapher/share-of-individuals-using-the-internet.csv?v=1&csvType=full&useColumnShortNames=true",
    "mobile_subscriptions": "https://ourworldindata.org/grapher/mobile-cellular-subscriptions-per-100-people.csv?v=1&csvType=full&useColumnShortNames=true",
    "gdp": "https://ourworldindata.org/grapher/gdp-per-capita-worldbank.csv?v=1&csvType=full&useColumnShortNames=true",
    "population": "https://ourworldindata.org/grapher/population.csv?v=1&csvType=full&useColumnShortNames=true",
}

with DAG(
    'innovation_connectivity_ETL',
    default_args=default_args,
    start_date=datetime(2025, 11, 1),
    description='Medallion ETL for Innovation & Connectivity metrics from OWID',
    schedule=None,
    catchup=False,
    tags=['medallion', 'innovation', 'owid', 'production']
) as dag:
    analytics_bucket = "innovation-connectivity"

    create_s3_bucket = S3CreateBucketOperator(
        task_id="create_s3_bucket",
        bucket_name=analytics_bucket,
        aws_conn_id="aws_default"
    )

    init_bronze = EmptyOperator(task_id="bronze")

    with TaskGroup('bronze_extract_data', tooltip="Extract datafile from specific data") as bronze_layer:
        bronze_tasks = []
        for dataset_name, url in DATASETS.items():
            task = PythonOperator(
                task_id=f"extract_{dataset_name.replace(' ', '_').lower()}",
                python_callable=extract_dataset,
                op_kwargs={"dataset_name": dataset_name, "url": url},
                dag=dag,
            )
            bronze_tasks.append(task)

    create_bronze_master = PythonOperator(
        task_id="create_bronze_master_metadata",
        python_callable=create_bronze_master_metadata,
    )

    validate_bronze_data = PythonOperator(
        task_id="validate_bronze_data",
        python_callable=validate_bronze_data,
    )

    init_silver = EmptyOperator(task_id="silver")

    silver_layer = PythonOperator(
        task_id="silver_layer",
        python_callable=transformation,
    )

    init_gold = EmptyOperator(task_id="gold")

    gold_layer = PythonOperator(
        task_id="gold_layer",
        python_callable=load,
    )

    end = EmptyOperator(task_id="end")

    create_s3_bucket >> init_bronze
    init_bronze >> bronze_layer >> create_bronze_master >> validate_bronze_data >> init_silver
    init_silver >> silver_layer >> init_gold
    init_gold >> gold_layer >> end
