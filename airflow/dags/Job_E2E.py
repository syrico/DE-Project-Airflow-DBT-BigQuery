from __future__ import annotations
import pendulum
from airflow import DAG, Dataset
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator 
from airflow.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.providers.ssh.operators.ssh import SSHOperator



import time 
import random 


dag1 = DAG(
    dag_id="dag_E2E",
    start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
    catchup=False,
    tags=["Project"],
    schedule="*/30 * * * *"
)

with TaskGroup("TaskGroup", tooltip="group upload to BQ", dag=dag1) as Taskgroup1:

    t_inventory_tran = DockerOperator(
        task_id="run_python_worker_uploadBQ_invent_trans",
            image="worker_python:latest",   # image custom yg kamu build
            command="python3 ./scripts/Upload_to_BQ.py ./bucket/inventory_transactions.csv inventory_transactions",
            docker_url="unix://var/run/docker.sock",  # default docker socket
            network_mode="bridge",  # atau "default" sesuai docker-compose network
            auto_remove=True,
            mount_tmp_dir=False,
            # mounts=[
            #     # "/path/on/host/scripts:/scripts",   # contoh bind mount
            #     # "/host/path:/container/path:rw"
            #     # "./scripts:/scripts:rw"
            #     Mount(source="/absolute/host/path/scripts", target="/scripts", type="bind")

            # ],
        )

    t_products = DockerOperator(
        task_id="run_python_worker_uploadBQ_products",
            image="worker_python:latest",   # image custom yg kamu build
            command="python3 ./scripts/Upload_to_BQ.py ./bucket/products.csv products",
            docker_url="unix://var/run/docker.sock",  # default docker socket
            network_mode="bridge",  # atau "default" sesuai docker-compose network
            auto_remove=True,
            mount_tmp_dir=False,
            # mounts=[
            #     # "/path/on/host/scripts:/scripts",   # contoh bind mount
            #     # "/host/path:/container/path:rw"
            #     # "./scripts:/scripts:rw"
            #     Mount(source="/absolute/host/path/scripts", target="/scripts", type="bind")

            # ],
        )

    t_suppliers = DockerOperator(
        task_id="run_python_worker_uploadBQ_suppliers",
            image="worker_python:latest",   # image custom yg kamu build
            command="python3 ./scripts/Upload_to_BQ.py ./bucket/suppliers.csv suppliers",
            docker_url="unix://var/run/docker.sock",  # default docker socket
            network_mode="bridge",  # atau "default" sesuai docker-compose network
            auto_remove=True,
            mount_tmp_dir=False,
            # mounts=[
            #     # "/path/on/host/scripts:/scripts",   # contoh bind mount
            #     # "/host/path:/container/path:rw"
            #     # "./scripts:/scripts:rw"
            #     Mount(source="/absolute/host/path/scripts", target="/scripts", type="bind")

            # ],
        )

ssh_task = SSHOperator(
        task_id="run_dbt",
        ssh_conn_id="ssh_host",
        command="cd ./dbt/dbt_airflow && /home/ubuntu/.local/bin/dbt run --select staging warehouses"
    )

start = EmptyOperator(task_id = 'start', dag=dag1)
end = EmptyOperator(task_id = 'end', dag=dag1)

start >> [t_inventory_tran,t_products,t_suppliers] >> ssh_task >> end 


