from airflow.decorators import dag, task
from datetime import datetime

@dag(
    dag_id="test_dag",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
)
def test_dag():
    @task
    def hello():
        print("hello from airflow")

    hello()

test_dag()