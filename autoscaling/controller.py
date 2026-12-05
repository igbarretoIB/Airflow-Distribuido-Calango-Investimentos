"""Orquestra o monitoramento e a escalabilidade dos workers Celery."""

from __future__ import annotations

import logging
import threading
import time
from typing import Any

from autoscaling.config import AutoscalerConfig
from autoscaling.docker_monitor import DockerMonitor
from autoscaling.docker_scaler import DockerScaler
from autoscaling.redis_monitor import RedisMonitor
from autoscaling.scaling_policy import evaluate_scaling
from autoscaling.worker_drainer import WorkerDrainer
from autoscaling.worker_monitor import WorkerMonitor

logger = logging.getLogger(__name__)


class AutoscalerController:
    """Coordena os componentes responsáveis pelo autoscaling dos workers.

    Attributes:
        config: Configuração operacional do autoscaler.
    """

    def __init__(
        self,
        config: AutoscalerConfig,
        redis_monitor: RedisMonitor | None = None,
        worker_monitor: WorkerMonitor | None = None,
        docker_monitor: DockerMonitor | None = None,
        docker_scaler: DockerScaler | None = None,
        worker_drainer: WorkerDrainer | None = None,
    ) -> None:
        """Inicializa o controlador e seus componentes.

        Args:
            config: Configuração validada do autoscaler.
            redis_monitor: Monitor Redis opcional.
            worker_monitor: Monitor Celery opcional.
            docker_monitor: Monitor Docker opcional.
            docker_scaler: Executor de operações Docker opcional.
            worker_drainer: Executor de drenagem opcional.
        """
        self.config = config

        self.redis_monitor = (
            redis_monitor if redis_monitor is not None else RedisMonitor(config)
        )
        self.worker_monitor = (
            worker_monitor if worker_monitor is not None else WorkerMonitor(config)
        )
        self.docker_monitor = (
            docker_monitor if docker_monitor is not None else DockerMonitor(config)
        )
        self.docker_scaler = (
            docker_scaler if docker_scaler is not None else DockerScaler(config)
        )
        self.worker_drainer = (
            worker_drainer if worker_drainer is not None else WorkerDrainer(config)
        )

        # Quantidade de ciclos consecutivos sem tarefas para redução.
        self._idle_observations = 0

        # Instante da última operação de escala concluída com sucesso.
        self._last_scaling_time = 0.0

        # Quantidade de workers que o autoscaler espera atingir.
        self._desired_workers: int | None = None

        # Instante em que a última solicitação de escala foi aceita.
        self._scaling_requested_at: float | None = None

        self._stop_event = threading.Event()
        self._closed = False

    def run_once(self) -> dict[str, Any]:
        """Executa um ciclo completo de monitoramento e decisão.

        Returns:
            Dicionário com métricas, decisão e resultado da operação.
        """
        logger.info("Iniciando ciclo de monitoramento do autoscaler.")

        # Coleta das métricas dos componentes.
        pending_tasks = self.redis_monitor.get_queue_length()
        snapshot = self.worker_monitor.get_snapshot()
        containers = self.docker_monitor.get_workers()

        # Reutiliza a mesma coleta, evitando uma segunda consulta ao Docker.
        running_containers = [
            container for container in containers if container.running
        ]

        current_workers = len(running_containers)

        # Não contabiliza tarefas ativas ou reservadas como tarefas pendentes.
        active_tasks = snapshot.active_count
        reserved_tasks = snapshot.reserved_count

        # Verifica se todos os workers Docker possuem informações Celery.
        snapshot_complete = bool(running_containers) and all(
            container.celery_node in snapshot.workers
            and container.celery_node in snapshot.active
            and container.celery_node in snapshot.reserved
            for container in running_containers
        )

        # Verifica se uma operação anterior convergiu ou expirou.
        convergence_timed_out = False

        if self._desired_workers is not None:
            if current_workers == self._desired_workers:
                logger.info(
                    "Quantidade desejada de workers confirmada: %s.",
                    current_workers,
                )

                self._desired_workers = None
                self._scaling_requested_at = None

            elif self._scaling_requested_at is not None:
                elapsed = time.monotonic() - self._scaling_requested_at

                if elapsed >= self.config.scale_operation_timeout:
                    logger.warning(
                        "Timeout de convergência: quantidade desejada de "
                        "workers não foi atingida. Desejado=%s, atual=%s, "
                        "tempo_decorrido=%.1fs, timeout=%ss.",
                        self._desired_workers,
                        current_workers,
                        elapsed,
                        self.config.scale_operation_timeout,
                    )

                    self._desired_workers = None
                    self._scaling_requested_at = None
                    convergence_timed_out = True

        # Atualiza a quantidade de observações consecutivas de ociosidade.
        if (
            snapshot_complete
            and pending_tasks <= self.config.scale_down_threshold
            and active_tasks == 0
            and reserved_tasks == 0
        ):
            self._idle_observations += 1
        else:
            self._idle_observations = 0

        # Avalia a política de escala com as métricas atualizadas.
        decision = evaluate_scaling(
            config=self.config,
            current_workers=current_workers,
            pending_tasks=pending_tasks,
            active_tasks=active_tasks,
            reserved_tasks=reserved_tasks,
            idle_observations=self._idle_observations,
        )

        result: dict[str, Any] = {
            "pending_tasks": pending_tasks,
            "active_tasks": active_tasks,
            "reserved_tasks": reserved_tasks,
            "current_workers": current_workers,
            "containers": containers,
            "decision": decision,
            "operation": None,
            "scaling_convergence_timed_out": convergence_timed_out,
        }

        logger.info(
            "Métricas: pendentes=%s, ativas=%s, reservadas=%s, workers=%s.",
            pending_tasks,
            active_tasks,
            reserved_tasks,
            current_workers,
        )
        logger.info("Decisão: %s — %s", decision.action, decision.reason)

        # Evita iniciar outra operação no mesmo ciclo em que
        # o timeout de convergência foi identificado.
        if convergence_timed_out:
            return result

        if decision.action == "hold":
            return result

        # Aguarda a confirmação da operação de escala anterior.
        if self._desired_workers is not None:
            logger.info(
                "Operação anterior ainda não foi confirmada. "
                "Aguardando workers desejados: %s.",
                self._desired_workers,
            )
            return result

        # Respeita o intervalo mínimo entre operações de escala.
        if not self._cooldown_elapsed():
            logger.info("Cooldown ativo. Nenhuma operação será executada.")
            return result

        # Executa a operação indicada pela política.
        if decision.action == "scale_up":
            operation = self._scale_up(decision.target_workers)

        elif decision.action == "scale_down":
            operation = self._scale_down(
                decision.target_workers,
                running_containers,
                snapshot,
            )

        else:
            operation = None

        result["operation"] = operation

        # Registra o estado da operação quando ela é concluída com sucesso.
        if operation and operation.get("success"):
            scaling_time = time.monotonic()

            self._last_scaling_time = scaling_time
            self._desired_workers = decision.target_workers
            self._scaling_requested_at = scaling_time

        return result

    def _cooldown_elapsed(self) -> bool:
        """Verifica se o intervalo mínimo entre escalas foi respeitado.

        Returns:
            True quando o cooldown terminou.
        """
        elapsed = time.monotonic() - self._last_scaling_time
        return elapsed >= self.config.cooldown

    def _scale_up(self, target_workers: int) -> dict[str, Any]:
        """Solicita o aumento da quantidade de workers.

        Args:
            target_workers: Quantidade desejada de workers.

        Returns:
            Resultado da operação.
        """
        logger.info("Solicitando escala para %s workers.", target_workers)

        scaling_result = self.docker_scaler.scale_up(target_workers)

        return {
            "success": scaling_result.success,
            "operation": scaling_result.operation,
            "target_workers": scaling_result.target_workers,
            "message": scaling_result.message,
        }

    def _scale_down(
        self,
        target_workers: int,
        running_containers: list[Any],
        snapshot: Any,
    ) -> dict[str, Any]:
        """Drena e remove um worker antes de reduzir a escala do Compose.

        Args:
            target_workers: Quantidade desejada de workers.
            running_containers: Containers em execução.
            snapshot: Estado atual dos workers Celery.

        Returns:
            Resultado da operação de redução.
        """
        if len(running_containers) <= self.config.min_workers:
            return {
                "success": False,
                "message": "O limite mínimo de workers já foi atingido.",
            }

        # Procura containers associados a workers Celery conhecidos.
        candidates = [
            container
            for container in running_containers
            if container.celery_node in snapshot.workers
            and container.celery_node in snapshot.active
            and container.celery_node in snapshot.reserved
        ]

        if not candidates:
            return {
                "success": False,
                "message": "Nenhum worker elegível para drenagem foi encontrado.",
            }

        # Mantém apenas workers sem tarefas ativas ou reservadas.
        idle_candidates = [
            container
            for container in candidates
            if not snapshot.active[container.celery_node]
            and not snapshot.reserved[container.celery_node]
        ]

        if not idle_candidates:
            return {
                "success": False,
                "message": "Nenhum worker está ocioso para drenagem segura.",
            }

        # Prioriza o worker ocioso com o maior número de réplica.
        selected = max(
            idle_candidates,
            key=lambda container: container.replica_number,
        )
        worker_name = selected.celery_node

        logger.info(
            "Iniciando drenagem do worker %s (container %s).",
            worker_name,
            selected.name,
        )

        drain_result = self.worker_drainer.drain_worker(worker_name)

        if not drain_result.drained:
            return {
                "success": False,
                "message": (
                    f"Drenagem não concluída para {worker_name}: {drain_result.reason}"
                ),
            }

        logger.info("Worker %s drenado com sucesso.", worker_name)

        self.docker_scaler.remove_drained_container(selected.container_id)

        scaling_result = self.docker_scaler.scale_down(target_workers)

        return {
            "success": scaling_result.success,
            "operation": scaling_result.operation,
            "target_workers": scaling_result.target_workers,
            "message": scaling_result.message,
            "drained_worker": worker_name,
        }

    def run_forever(self) -> None:
        """Executa ciclos de monitoramento até receber solicitação de parada."""
        logger.info(
            "Autoscaler iniciado. Intervalo de monitoramento: %ss.",
            self.config.check_interval,
        )

        while not self._stop_event.is_set():
            try:
                self.run_once()
            except Exception:
                logger.exception(
                    "Falha durante o ciclo do autoscaler. "
                    "Nenhuma decisão adicional será tomada neste ciclo."
                )

            self._stop_event.wait(self.config.check_interval)

        logger.info("Loop do autoscaler encerrado.")

    def stop(self) -> None:
        """Solicita o encerramento controlado do loop de monitoramento."""
        logger.info("Solicitação de encerramento recebida.")
        self._stop_event.set()

    def close(self) -> None:
        """Fecha os recursos dos componentes do autoscaler."""
        if self._closed:
            return

        components = (
            self.worker_drainer,
            self.docker_scaler,
            self.docker_monitor,
            self.worker_monitor,
            self.redis_monitor,
        )

        for component in components:
            try:
                component.close()
            except Exception:
                logger.exception(
                    "Erro ao fechar o componente %s.",
                    type(component).__name__,
                )

        self._closed = True
        logger.info("Recursos do autoscaler encerrados.")

    def __enter__(self) -> AutoscalerController:
        """Permite utilizar o controlador como gerenciador de contexto.

        Returns:
            Instância do controlador.
        """
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: Any,
    ) -> None:
        """Encerra os recursos ao sair do contexto."""
        self.stop()
        self.close()


def main() -> None:
    """Inicializa e executa o autoscaler."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )

    config = AutoscalerConfig.from_env()

    with AutoscalerController(config) as controller:
        try:
            controller.run_forever()
        except KeyboardInterrupt:
            logger.info("Interrupção pelo usuário.")
            controller.stop()


if __name__ == "__main__":  # pragma: no cover
    main()
