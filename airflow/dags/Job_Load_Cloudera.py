from __future__ import annotations
import pendulum
from airflow import DAG, Dataset
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator 
from airflow.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup

import time 
import random 

def load_from_cloudera():
    timeRandom = random.uniform(300,720)
    return time.sleep(timeRandom)

dag1 = DAG(
    dag_id="dag_load_source",
    start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
    catchup=False,
    tags=["simulasi"],
    schedule="*/5 * * * *"
)

task_load = PythonOperator(
    task_id = 'load_from_cloudera',
    python_callable = load_from_cloudera
)

start = EmptyOperator(task_id = 'start', dag=dag1)
end = EmptyOperator(task_id = 'end', dag=dag1)

start >> task_load >> end 


