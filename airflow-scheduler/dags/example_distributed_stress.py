"""DAG de estresse para validar a escalabilidade horizontal do Celery."""

import logging
import socket
import time
from datetime import datetime

from airflow import DAG
from airflow.decorators import task

logger = logging.getLogger(__name__)

NUM_TASKS = 30
TASK_DURATION_SECONDS = 60

with DAG(
    dag_id="example_distributed_celery_stress",
    description="Teste de carga prolongada para autoscaling de workers Celery",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=32,
    tags=["teste", "celery", "autoscaling", "stress"],
) as dag:

    @task
    def tarefa(numero: int) -> dict[str, int | str]:
        """Simula processamento e identifica o worker responsável.

        Args:
            numero: Identificador da tarefa.

        Returns:
            Identificador da tarefa e hostname do worker.
        """
        hostname = socket.gethostname()

        logger.info(
            "Iniciando tarefa %s no worker %s.",
            numero,
            hostname,
        )

        time.sleep(TASK_DURATION_SECONDS)

        logger.info(
            "Tarefa %s concluída no worker %s.",
            numero,
            hostname,
        )

        return {
            "tarefa": numero,
            "worker": hostname,
        }

    for numero in range(1, NUM_TASKS + 1):
        tarefa.override(task_id=f"tarefa_{numero}")(numero)
