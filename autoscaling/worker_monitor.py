"""Monitoramento dos workers Celery utilizados pelo autoscaler.

Consulta o estado dos workers por meio da API de controle do Celery,
utilizando o mesmo Redis configurado como broker do Airflow.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any

from autoscaling.config import AutoscalerConfig
from celery import Celery

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class WorkerSnapshot:
    """Representa uma fotografia do estado atual dos workers Celery.

    Attributes:
        workers: Identificadores dos workers que responderam ao ping.
        active: Tarefas que estão em execução em cada worker.
        reserved: Tarefas recebidas, mas ainda não iniciadas.
        stats: Estatísticas operacionais de cada worker.
    """

    workers: tuple[str, ...]
    active: dict[str, list[dict[str, Any]]]
    reserved: dict[str, list[dict[str, Any]]]
    stats: dict[str, dict[str, Any]]

    @property
    def active_count(self) -> int:
        """Retorna a quantidade total de tarefas em execução."""
        return sum(len(tasks) for tasks in self.active.values())

    @property
    def reserved_count(self) -> int:
        """Retorna a quantidade total de tarefas reservadas."""
        return sum(len(tasks) for tasks in self.reserved.values())


class WorkerMonitor:
    """Consulta o estado operacional dos workers Celery.

    A conexão é realizada diretamente com o broker Redis. O monitor
    utiliza os comandos remotos de controle disponibilizados pelo Celery.
    """

    def __init__(self, config: AutoscalerConfig) -> None:
        """Inicializa o monitor e configura a conexão com o broker.

        Args:
            config: Configurações utilizadas pelo autoscaler.
        """
        self.config = config

        broker_url = (
            f"redis://{config.redis_host}:{config.redis_port}/{config.redis_db}"
        )

        self.app = Celery(
            "calango_autoscaler",
            broker=broker_url,
        )

    def get_snapshot(self) -> WorkerSnapshot:
        """Consulta os workers e retorna uma fotografia operacional.

        Returns:
            Estado dos workers, tarefas ativas, reservadas e estatísticas.

        Raises:
            Exception: Se ocorrer uma falha inesperada durante a consulta.
        """
        try:
            inspector = self.app.control.inspect(timeout=5)

            ping_result = inspector.ping() or {}
            active_result = inspector.active() or {}
            reserved_result = inspector.reserved() or {}
            stats_result = inspector.stats() or {}

            snapshot = WorkerSnapshot(
                workers=tuple(sorted(ping_result.keys())),
                active=active_result,
                reserved=reserved_result,
                stats=stats_result,
            )

            logger.info(
                "Workers online: %d | Tarefas ativas: %d | Tarefas reservadas: %d",
                len(snapshot.workers),
                snapshot.active_count,
                snapshot.reserved_count,
            )

            return snapshot

        except Exception:
            logger.exception("Falha ao consultar o estado dos workers Celery.")
            raise

    def close(self) -> None:
        """Fecha os recursos associados à aplicação Celery."""
        self.app.close()


if __name__ == "__main__":  # pragma: no cover
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )

    settings = AutoscalerConfig.from_env()
    monitor = WorkerMonitor(settings)

    try:
        snapshot = monitor.get_snapshot()

        print("\n=== Estado dos workers Celery ===")

        for worker in snapshot.workers:
            print(f"Worker: {worker}")
            print(f"  Tarefas ativas: {len(snapshot.active.get(worker, []))}")
            print(f"  Tarefas reservadas: {len(snapshot.reserved.get(worker, []))}")

        print("\n=== Resumo ===")
        print(f"Workers online: {len(snapshot.workers)}")
        print(f"Tarefas ativas: {snapshot.active_count}")
        print(f"Tarefas reservadas: {snapshot.reserved_count}")

    finally:
        monitor.close()
