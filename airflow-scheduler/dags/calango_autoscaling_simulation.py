"""DAG de carga para demonstrar o autoscaling de workers Celery."""

from __future__ import annotations

import logging
import socket
import time
from datetime import datetime

import pendulum
from airflow.decorators import dag, task

logger = logging.getLogger(__name__)

DURATION_SECONDS = 20
RESOURCES = ("users", "products", "carts")


@dag(
    dag_id="calango_autoscaling_simulation",
    description=(
        "Simula três capturas paralelas de 20 segundos por execução "
        "para validar o autoscaling entre 1 e 5 workers."
    ),
    schedule=None,
    start_date=pendulum.datetime(2025, 1, 1, tz="America/Sao_Paulo"),
    catchup=False,
    max_active_runs=5,
    max_active_tasks=15,
    tags=["calango", "simulacao", "celery", "autoscaling"],
)
def calango_autoscaling_simulation() -> None:
    """Cria três tasks paralelas por execução da DAG."""

    @task
    def simular_captura(recurso: str) -> dict[str, str | int]:
        """Simula 20 segundos de processamento e identifica o worker.

        Args:
            recurso: Recurso simulado (users, products ou carts).

        Returns:
            Metadados pequenos para XCom: recurso, worker e duração.
        """
        worker = socket.gethostname()
        inicio = datetime.now().astimezone()

        logger.info(
            "INÍCIO | recurso=%s | worker=%s | horário=%s",
            recurso,
            worker,
            inicio.isoformat(),
        )

        time.sleep(DURATION_SECONDS)

        fim = datetime.now().astimezone()
        logger.info(
            "FIM | recurso=%s | worker=%s | duração=%ss | horário=%s",
            recurso,
            worker,
            DURATION_SECONDS,
            fim.isoformat(),
        )

        return {
            "recurso": recurso,
            "worker": worker,
            "duracao_segundos": DURATION_SECONDS,
        }

    # As três chamadas não dependem umas das outras e podem executar em paralelo.
    for recurso in RESOURCES:
        simular_captura.override(task_id=f"captura_{recurso}")(recurso)


calango_autoscaling_simulation()
