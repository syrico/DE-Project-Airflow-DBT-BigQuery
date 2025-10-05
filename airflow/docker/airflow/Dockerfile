FROM apache/airflow:2.7.1

# Tambah group dengan GID 999 agar bisa dipakai
RUN groupadd -g 999 dockergrp \
    && usermod -a -G dockergrp airflow

USER airflow
