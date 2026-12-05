"""Monitoramento dos containers Docker utilizados pelos workers Celery."""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass

import docker
from autoscaling.config import AutoscalerConfig
from docker.errors import DockerException

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class WorkerContainer:
    """Representa um container associado ao serviço de workers.

    Attributes:
        container_id: Identificador completo do container Docker.
        name: Nome do container Docker.
        status: Estado atual do container.
        running: Indica se o container está em execução.
        health: Estado do healthcheck, quando disponível.
        replica_number: Número da réplica atribuído pelo Docker Compose.
        celery_node: Nome do nó correspondente no Celery.
    """

    container_id: str
    name: str
    status: str
    running: bool
    health: str
    replica_number: int
    celery_node: str


class DockerMonitor:
    """Consulta e identifica os containers Docker dos workers Celery."""

    def __init__(self, config: AutoscalerConfig) -> None:
        """Inicializa a conexão com o Docker Engine.

        Args:
            config: Configurações do autoscaler.
        """
        self.config = config
        self.client = docker.from_env()

    @staticmethod
    def _get_replica_number(container: object) -> int:
        """Obtém o número da réplica a partir das labels do Compose.

        Args:
            container: Objeto de container do Docker SDK.

        Returns:
            Número da réplica.

        Raises:
            ValueError: Se não for possível identificar a réplica.
        """
        attrs = container.attrs
        labels = attrs.get("Config", {}).get("Labels", {})

        replica_label = labels.get("com.docker.compose.container-number")

        if replica_label and replica_label.isdigit():
            return int(replica_label)

        container_name = attrs.get("Name", "").lstrip("/")
        match = re.search(r"-(\d+)$", container_name)

        if match:
            return int(match.group(1))

        raise ValueError(f"Não foi possível identificar a réplica: {container_name}")

    def check_connection(self) -> bool:
        """Verifica a comunicação com o Docker Engine.

        Returns:
            True quando o Docker Engine responde.

        Raises:
            DockerException: Se não for possível acessar o Docker.
        """
        try:
            return bool(self.client.ping())
        except DockerException:
            logger.exception("Não foi possível conectar ao Docker Engine.")
            raise

    def get_workers(self) -> list[WorkerContainer]:
        """Lista os containers do serviço configurado de workers.

        Returns:
            Lista de containers associados ao serviço de workers.

        Raises:
            DockerException: Se ocorrer uma falha na consulta ao Docker.
            ValueError: Se uma réplica não puder ser identificada.
        """
        try:
            containers = self.client.containers.list(
                all=True,
                filters={
                    "label": [
                        (f"com.docker.compose.project={self.config.compose_project}"),
                        (f"com.docker.compose.service={self.config.compose_service}"),
                    ]
                },
            )

            workers: list[WorkerContainer] = []

            for container in containers:
                state = container.attrs.get("State", {})
                status = state.get("Status", "unknown")
                health = state.get("Health", {}).get("Status", "unknown")

                replica_number = self._get_replica_number(container)

                workers.append(
                    WorkerContainer(
                        container_id=container.id,
                        name=container.name,
                        status=status,
                        running=status == "running",
                        health=health,
                        replica_number=replica_number,
                        celery_node=f"celery@{container.short_id}",
                    )
                )

            workers.sort(key=lambda worker: worker.replica_number)

            logger.info(
                "Containers encontrados: %d | Em execução: %d",
                len(workers),
                sum(worker.running for worker in workers),
            )

            return workers

        except DockerException:
            logger.exception("Falha ao consultar os containers Docker.")
            raise

    def get_running_workers(self) -> list[WorkerContainer]:
        """Retorna somente os workers em execução.

        Returns:
            Lista de workers com estado running.
        """
        return [worker for worker in self.get_workers() if worker.running]

    def close(self) -> None:
        """Encerra a conexão com o Docker Engine."""
        self.client.close()


if __name__ == "__main__":  # pragma: no cover
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )

    settings = AutoscalerConfig.from_env()
    monitor = DockerMonitor(settings)

    try:
        if monitor.check_connection():
            print("Conexão com Docker Engine estabelecida.")

        workers = monitor.get_workers()

        print("\n=== Containers dos workers ===")

        for worker in workers:
            print(f"Container: {worker.name}")
            print(f"  ID completo: {worker.container_id}")
            print(f"  Réplica: {worker.replica_number}")
            print(f"  Nó Celery: {worker.celery_node}")
            print(f"  Estado: {worker.status}")
            print(f"  Healthcheck: {worker.health}")

        running_count = sum(worker.running for worker in workers)

        print("\n=== Resumo ===")
        print(f"Containers encontrados: {len(workers)}")
        print(f"Containers em execução: {running_count}")

    finally:
        monitor.close()
