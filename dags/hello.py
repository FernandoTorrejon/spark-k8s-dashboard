from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'ApacheAirflow_on_Kubernetes',
    'start_date': datetime(2026, 8, 1),
    'catchup': False
}

dag = DAG(
    'hello_world',
    default_args = default_args,
    schedule=timedelta(days=1)
)

task1 = BashOperator(
    task_id='hello_world',
    bash_command='echo "Hello World!"',
    dag = dag
)

task2 = BashOperator(
    task_id='hello_ApacheAirflow_Kubernetes',
    bash_command='echo "Hello ApacheAirflow on Kubernetes!"',
    dag = dag
)

task3 = BashOperator(
    task_id='hello_Kubernetes',
    bash_command='echo "Hello Kubernetes K8s"',
    dag = dag
)

task1 >> task2 >> task3


