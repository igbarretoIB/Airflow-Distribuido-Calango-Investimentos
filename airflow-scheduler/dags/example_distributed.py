"""DAG de exemplo: execução distribuída com CeleryExecutor.

Estrutura:
    start → [task_a, task_b, task_c, task_d] → end

IDEIA CENTRAL DA AULA
    Repare que nada neste arquivo fala de Celery, Redis ou workers.
    Esta mesma DAG rodaria sem mudar uma linha com o LocalExecutor.
    Quem distribui as tasks é o EXECUTOR, configurado no docker-compose
    (AIRFLOW__CORE__EXECUTOR: CeleryExecutor), e não o código da DAG:
      1. O scheduler coloca cada task pronta na fila "default" do Redis.
      2. O primeiro worker livre pega a task e a executa.
      3. O resultado (estado e log) volta para o Postgres e para logs/.

O QUE OBSERVAR
    - No log de cada task (Grid → task → Logs): "Executando no worker".
    - No log da task "end": o resumo dos workers utilizados.
    - No Flower (http://localhost:5555), aba Tasks: tasks e seus workers.
"""

import socket
import time
from datetime import datetime

from airflow.decorators import dag, task


@dag(
    dag_id="example_distributed_celery",
    description="Demonstra distribuição de tasks entre workers Celery",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["aula", "celery", "distribuido"],
)
def example_distributed() -> None:
    """Define uma DAG para demonstrar a distribuição de tarefas entre workers.

    A DAG inicia um pipeline, executa quatro tarefas independentes em paralelo
    e finaliza apresentando os workers responsáveis por cada execução.

    Returns:
        None: A função define a estrutura da DAG por meio da TaskFlow API.
    """

    @task
    def start() -> dict[str, str]:
        """Inicia o pipeline e registra o worker responsável pela execução.

        Returns:
            dict[str, str]: Estado inicial do pipeline e hostname do worker.
        """
        hostname = socket.gethostname()
        print(f"[START] Iniciando pipeline no worker: {hostname}")

        return {"status": "started", "worker": hostname}

    @task
    def task_a() -> str:
        """Executa a tarefa A e identifica o worker utilizado.

        Simula três segundos de processamento e retorna o hostname do worker.

        Returns:
            str: Hostname do worker que executou a tarefa A.
        """
        hostname = socket.gethostname()
        print(f"[TASK_A] Executando no worker: {hostname}")

        time.sleep(3)

        print(f"[TASK_A] Concluída no worker: {hostname}")

        return hostname

    @task
    def task_b() -> str:
        """Executa a tarefa B e identifica o worker utilizado.

        Simula três segundos de processamento e retorna o hostname do worker.

        Returns:
            str: Hostname do worker que executou a tarefa B.
        """
        hostname = socket.gethostname()
        print(f"[TASK_B] Executando no worker: {hostname}")

        time.sleep(3)

        print(f"[TASK_B] Concluída no worker: {hostname}")

        return hostname

    @task
    def task_c() -> str:
        """Executa a tarefa C e identifica o worker utilizado.

        Simula três segundos de processamento e retorna o hostname do worker.

        Returns:
            str: Hostname do worker que executou a tarefa C.
        """
        hostname = socket.gethostname()
        print(f"[TASK_C] Executando no worker: {hostname}")

        time.sleep(3)

        print(f"[TASK_C] Concluída no worker: {hostname}")

        return hostname

    @task
    def task_d() -> str:
        """Executa a tarefa D e identifica o worker utilizado.

        Simula três segundos de processamento e retorna o hostname do worker.

        Returns:
            str: Hostname do worker que executou a tarefa D.
        """
        hostname = socket.gethostname()
        print(f"[TASK_D] Executando no worker: {hostname}")

        time.sleep(3)

        print(f"[TASK_D] Concluída no worker: {hostname}")

        return hostname

    @task
    def end(workers: list[str]) -> None:
        """Consolida os workers utilizados pelas tarefas paralelas.

        Recebe os hostnames retornados pelas quatro tarefas, apresenta
        a distribuição das execuções e identifica quantos workers distintos
        participaram do pipeline.

        Args:
            workers (list[str]): Hostnames retornados pelas tarefas A, B, C e D.

        Returns:
            None: A função apenas apresenta o resultado nos logs da tarefa.
        """
        print("[END] Pipeline concluído.")
        print("[END] Tasks executadas nos workers:")

        for letra, worker in zip("ABCD", workers, strict=True):
            print(f"  task_{letra.lower()} → {worker}")

        unique_workers = set(workers)

        if len(unique_workers) > 1:
            print(
                "[END] Distribuição confirmada: "
                f"{len(unique_workers)} workers distintos usados."
            )
        else:
            print(
                "[END] As 4 tasks rodaram no mesmo worker. "
                "Verifique no Flower se os demais workers estão online "
                "e execute a DAG novamente."
            )

    # -------------------------------------------------------------------------
    # Definição do grafo de dependências.
    # -------------------------------------------------------------------------

    inicio = start()

    task_a_result = task_a()
    task_b_result = task_b()
    task_c_result = task_c()
    task_d_result = task_d()

    # As quatro tarefas começam somente depois da conclusão de start.
    inicio >> [
        task_a_result,
        task_b_result,
        task_c_result,
        task_d_result,
    ]

    # A passagem dos resultados cria as dependências de end automaticamente.
    end(
        [
            task_a_result,
            task_b_result,
            task_c_result,
            task_d_result,
        ]
    )


# Registra a DAG para que o Airflow possa descobri-la.
example_distributed()
