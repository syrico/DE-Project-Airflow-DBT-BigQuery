from __future__ import annotations
import pendulum
from airflow import DAG, Dataset
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator 
from airflow.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup
from airflow.sensors.external_task_sensor import ExternalTaskSensor 


import time 
import random 

from datetime import datetime, timedelta, date

def transform():
    timeRandom = random.uniform(120,180)
    return time.sleep(timeRandom)

dag1 = DAG(
    dag_id="dag_load_ETL",
    start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
    catchup=False,
    tags=["simulasi"],
    schedule="*/15 * * * *"
)

task_transform = PythonOperator(
    task_id = 'transform',
    python_callable = transform
)

task_wait_check = ExternalTaskSensor(task_id = 'check_cloudera', 
                                     external_dag_id = 'dag_load_source',
                                     external_task_id = 'load_from_cloudera',
                                     execution_delta = timedelta(minutes=-5),
                                     timeout = 60*60*18,
                                     trigger_rule = 'all_success',
                                     dag= dag1
                                     )

start = EmptyOperator(task_id = 'start', dag=dag1)
end = EmptyOperator(task_id = 'end', dag=dag1)

start >> task_wait_check >> task_transform >> end 


