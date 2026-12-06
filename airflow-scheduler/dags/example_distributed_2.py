"""DAG de carga: executa dez tarefas independentes de vinte segundos.

Purpose:
    Gerar uma carga maior que a capacidade simultânea dos workers para
    demonstrar o comportamento da fila do Celery.

    A capacidade simultânea é calculada por:
        workers disponíveis × concorrência por worker

    Se houver dez vagas ou mais, as dez tarefas poderão executar em paralelo.
    Se houver menos vagas, as tarefas excedentes aguardarão na fila default
    do Redis até que um worker esteja disponível.

What to observe:
    - Airflow Grid: tarefas em estados running e queued simultaneamente.
    - Flower: quantidade de tarefas ativas em cada worker.
    - Redis Commander: fila default e mensagens aguardando processamento.
    - Logs das tarefas: identificação do worker responsável pela execução.

A distribuição das tarefas é responsabilidade do executor configurado
no Airflow, não da implementação desta DAG.
"""

import socket
import time
from datetime import datetime

from airflow import DAG
from airflow.decorators import task

with DAG(
    dag_id="example_distributed_celery_fixed_sleep",
    description="Simula carga distribuída com dez tarefas de vinte segundos",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["aula", "celery", "distribuido"],
) as dag:

    @task
    def tarefa(numero: int) -> dict[str, int | str]:
        """Executa uma tarefa simulada e identifica o worker responsável.

        A função registra o início da execução, simula vinte segundos de
        processamento e retorna informações sobre a tarefa executada.

        Args:
            numero (int): Número identificador da tarefa.

        Returns:
            dict[str, int | str]: Número da tarefa e hostname do worker
                responsável pela execução.
        """
        hostname = socket.gethostname()

        print("=" * 50)
        print(f"Tarefa: {numero}")
        print(f"Worker: {hostname}")
        print(f"Início: {datetime.now()}")
        print("=" * 50)

        # Simula processamento para observar a concorrência dos workers.
        time.sleep(20)

        print(f"Tarefa {numero} finalizada em {hostname}")

        # Retorna apenas informações pequenas, adequadas para armazenamento
        # no XCom do Airflow.
        return {
            "tarefa": numero,
            "worker": hostname,
        }

    # Cria dez instâncias independentes da mesma função.
    # Cada chamada recebe um task_id próprio e pode ser distribuída
    # pelo Celery para qualquer worker com capacidade disponível.
    for numero in range(1, 11):
        tarefa.override(task_id=f"tarefa_{numero}")(numero)
