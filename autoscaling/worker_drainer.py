"""Drenagem segura de workers Celery antes da redução de escala."""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass

from autoscaling.config import AutoscalerConfig
from celery import Celery

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class DrainResult:
    """Representa o resultado da tentativa de drenagem.

    Attributes:
        worker: Nome do worker submetido à drenagem.
        drained: Indica se o worker ficou completamente ocioso.
        elapsed_seconds: Tempo total gasto na operação.
        reason: Descrição do resultado da operação.
    """

    worker: str
    drained: bool
    elapsed_seconds: float
    reason: str


class WorkerDrainer:
    """Interrompe o consumo de novas tarefas e aguarda ociosidade.

    O worker permanece ativo durante a drenagem. Tarefas em execução
    e tarefas já reservadas continuam seu processamento normalmente.
    """

    def __init__(self, config: AutoscalerConfig) -> None:
        """Inicializa o controle remoto dos workers Celery.

        Args:
            config: Configurações utilizadas pelo autoscaler.
        """
        self.config = config

        broker_url = (
            f"redis://{config.redis_host}:{config.redis_port}/{config.redis_db}"
        )

        self.app = Celery(
            "calango_worker_drainer",
            broker=broker_url,
        )

    def _get_worker_tasks(
        self,
        worker: str,
    ) -> tuple[int, int] | None:
        """Consulta tarefas ativas e reservadas de um worker.

        Args:
            worker: Nome completo do worker Celery.

        Returns:
            Quantidades de tarefas ativas e reservadas.
            Retorna None quando o worker não responde à inspeção.
        """
        inspector = self.app.control.inspect(
            destination=[worker],
            timeout=5,
        )

        active_result = inspector.active()
        reserved_result = inspector.reserved()

        if active_result is None or reserved_result is None:
            return None

        if worker not in active_result or worker not in reserved_result:
            return None

        active_count = len(active_result[worker])
        reserved_count = len(reserved_result[worker])

        return active_count, reserved_count

    def _resume_consumer(self, worker: str) -> None:
        """Reativa o consumo da fila após uma drenagem não concluída.

        Args:
            worker: Nome completo do worker Celery.
        """
        try:
            self.app.control.enable_consumer(
                self.config.queue_name,
                destination=[worker],
                reply=True,
            )
            logger.warning(
                "Consumo da fila '%s' reativado no worker %s.",
                self.config.queue_name,
                worker,
            )
        except Exception:
            logger.exception(
                "Não foi possível reativar o consumo do worker %s.",
                worker,
            )

    def drain_worker(
        self,
        worker: str,
        timeout: int = 300,
        poll_interval: int = 5,
    ) -> DrainResult:
        """Prepara um worker para desligamento seguro.

        Primeiro interrompe o consumo de novas mensagens da fila.
        Depois aguarda a conclusão das tarefas ativas e reservadas.

        Se o prazo terminar sem atingir a ociosidade, tenta reativar
        o consumo da fila para preservar a capacidade de processamento.

        Args:
            worker: Nome completo do worker Celery.
            timeout: Tempo máximo de espera, em segundos.
            poll_interval: Intervalo entre consultas, em segundos.

        Returns:
            Resultado indicando se a drenagem foi concluída.

        Raises:
            ValueError: Se o nome ou os tempos informados forem inválidos.
            RuntimeError: Se o worker não responder ao comando de drenagem.
        """
        if not worker.strip():
            raise ValueError("O nome do worker não pode ser vazio.")

        if timeout <= 0:
            raise ValueError("O timeout precisa ser maior que zero.")

        if poll_interval <= 0:
            raise ValueError("O intervalo de consulta precisa ser maior que zero.")

        started_at = time.monotonic()
        consumer_cancelled = False

        logger.info(
            "Iniciando drenagem do worker %s. Prazo máximo: %ds.",
            worker,
            timeout,
        )

        try:
            # Confirma que o worker está disponível antes de alterá-lo.
            inspector = self.app.control.inspect(
                destination=[worker],
                timeout=5,
            )
            ping_result = inspector.ping() or {}

            if worker not in ping_result:
                raise RuntimeError(f"Worker {worker} não respondeu ao comando ping.")

            # Interrompe somente o consumo de novas mensagens da fila.
            cancel_result = self.app.control.cancel_consumer(
                self.config.queue_name,
                destination=[worker],
                reply=True,
            )

            if not cancel_result:
                raise RuntimeError(
                    f"Worker {worker} não confirmou o cancelamento do consumo da fila."
                )

            consumer_cancelled = True

            logger.info(
                "Worker %s parou de consumir a fila '%s'.",
                worker,
                self.config.queue_name,
            )

            while True:
                task_counts = self._get_worker_tasks(worker)

                if task_counts is None:
                    raise RuntimeError(
                        f"Worker {worker} deixou de responder durante a drenagem."
                    )

                active_count, reserved_count = task_counts

                logger.info(
                    "Drenagem de %s | Ativas: %d | Reservadas: %d",
                    worker,
                    active_count,
                    reserved_count,
                )

                if active_count == 0 and reserved_count == 0:
                    elapsed = time.monotonic() - started_at

                    logger.info(
                        "Worker %s drenado com sucesso em %.1fs.",
                        worker,
                        elapsed,
                    )

                    return DrainResult(
                        worker=worker,
                        drained=True,
                        elapsed_seconds=elapsed,
                        reason="Worker sem tarefas ativas ou reservadas.",
                    )

                elapsed = time.monotonic() - started_at

                if elapsed >= timeout:
                    self._resume_consumer(worker)
                    consumer_cancelled = False

                    return DrainResult(
                        worker=worker,
                        drained=False,
                        elapsed_seconds=elapsed,
                        reason=(
                            "Prazo de drenagem atingido. "
                            "O consumo da fila foi reativado."
                        ),
                    )

                time.sleep(min(poll_interval, timeout - elapsed))

        except Exception:
            if consumer_cancelled:
                self._resume_consumer(worker)

            logger.exception(
                "Falha durante a drenagem do worker %s.",
                worker,
            )
            raise

    def close(self) -> None:
        """Fecha os recursos da aplicação Celery."""
        self.app.close()


if __name__ == "__main__":  # pragma: no cover
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )

    settings = AutoscalerConfig.from_env()
    drainer = WorkerDrainer(settings)

    try:
        print("WorkerDrainer inicializado. Nenhum worker será drenado automaticamente.")
        print(f"Fila monitorada: {settings.queue_name}")
    finally:
        drainer.close()
