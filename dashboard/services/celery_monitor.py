"""Monitoramento dos workers Celery por meio de inspeÃ§Ã£o remota."""

import os

from celery import Celery


def criar_celery_app() -> Celery:
    """Cria uma conexÃ£o Celery com o broker Redis."""
    host = os.getenv("REDIS_HOST", "airflow-redis")
    port = os.getenv("REDIS_PORT", "6379")
    db = os.getenv("REDIS_BROKER_DB", "0")

    broker_url = f"redis://{host}:{port}/{db}"

    return Celery(
        "calango_dashboard_monitor",
        broker=broker_url,
    )


def carregar_status_workers() -> dict:
    """Consulta workers ativos, tarefas em execuÃ§Ã£o e reservadas."""
    app = criar_celery_app()
    inspector = app.control.inspect(timeout=5)

    try:
        ping = inspector.ping() or {}
        ativos = inspector.active() or {}
        reservados = inspector.reserved() or {}
        registrados = inspector.stats() or {}

        workers = []

        for nome in sorted(ping):
            tarefas_ativas = ativos.get(nome, [])
            tarefas_reservadas = reservados.get(nome, [])
            estatisticas = registrados.get(nome, {})

            workers.append(
                {
                    "worker": nome,
                    "status": "online",
                    "tarefas_ativas": len(tarefas_ativas),
                    "tarefas_reservadas": len(tarefas_reservadas),
                    "concorrencia": estatisticas.get("pool", {}).get("max-concurrency"),
                }
            )

        return {
            "status": "healthy" if workers else "unhealthy",
            "total_workers": len(workers),
            "total_tarefas_ativas": sum(worker["tarefas_ativas"] for worker in workers),
            "total_tarefas_reservadas": sum(
                worker["tarefas_reservadas"] for worker in workers
            ),
            "workers": workers,
            "mensagem": (
                "Workers Celery respondendo."
                if workers
                else "Nenhum worker respondeu Ã  inspeÃ§Ã£o."
            ),
        }

    except Exception as erro:
        return {
            "status": "unhealthy",
            "total_workers": 0,
            "total_tarefas_ativas": 0,
            "total_tarefas_reservadas": 0,
            "workers": [],
            "mensagem": str(erro),
        }
