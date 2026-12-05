"""Execução de operações de escalabilidade no Docker Compose."""

from __future__ import annotations

import logging
import subprocess
from dataclasses import dataclass

import docker
from autoscaling.config import AutoscalerConfig
from docker.errors import DockerException, NotFound

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class ScalingResult:
    """Representa o resultado de uma operação de escalabilidade.

    Attributes:
        success: Indica se a operação foi concluída.
        operation: Tipo de operação executada.
        target_workers: Quantidade desejada de workers.
        message: Descrição do resultado.
    """

    success: bool
    operation: str
    target_workers: int
    message: str


class DockerScaler:
    """Executa operações controladas sobre os containers de workers."""

    def __init__(self, config: AutoscalerConfig) -> None:
        """Inicializa o cliente Docker e as configurações.

        Args:
            config: Configurações do autoscaler.
        """
        self.config = config
        self.client = docker.from_env()

    def _run_compose_scale(self, replicas: int) -> None:
        """Atualiza a quantidade desejada de réplicas no Compose.

        Args:
            replicas: Quantidade desejada de workers.

        Raises:
            RuntimeError: Se o comando Docker Compose falhar.
        """
        command = [
            "docker",
            "compose",
            "--env-file",
            str(self.config.compose_file.parent.parent / ".env"),
            "-f",
            str(self.config.compose_file),
            "up",
            "-d",
            "--scale",
            f"{self.config.compose_service}={replicas}",
            "--no-recreate",
        ]

        logger.info("Executando Docker Compose: %s", " ".join(command))

        try:
            result = subprocess.run(
                command,
                cwd=self.config.compose_file.parent.parent,
                capture_output=True,
                text=True,
                check=False,
                timeout=300,
            )
        except subprocess.TimeoutExpired as exc:
            raise RuntimeError(
                "Tempo limite excedido ao executar Docker Compose."
            ) from exc

        if result.returncode != 0:
            logger.error("Falha no Docker Compose: %s", result.stderr)
            raise RuntimeError(
                f"Docker Compose retornou código {result.returncode}: "
                f"{result.stderr.strip()}"
            )

        logger.info("Docker Compose: %s", result.stdout.strip())

    def scale_up(self, target_workers: int) -> ScalingResult:
        """Adiciona workers sem recriar os containers existentes.

        Args:
            target_workers: Quantidade desejada de workers.

        Returns:
            Resultado da operação.

        Raises:
            ValueError: Se a quantidade estiver fora dos limites.
            RuntimeError: Se o Docker Compose falhar.
        """
        self._validate_target(target_workers)

        self._run_compose_scale(target_workers)

        return ScalingResult(
            success=True,
            operation="scale_up",
            target_workers=target_workers,
            message=f"Escala solicitada para {target_workers} workers.",
        )

    def remove_drained_container(
        self,
        container_id: str,
    ) -> None:
        """Remove somente um container previamente drenado.

        Esta operação não deve ser chamada antes da confirmação de
        drenagem pelo WorkerDrainer.

        Args:
            container_id: ID completo do container Docker.

        Raises:
            ValueError: Se o ID estiver vazio ou for curto demais.
            RuntimeError: Se o container estiver ativo ou houver falha.
        """
        if not container_id or len(container_id) != 64:
            raise ValueError("Informe o ID completo do container Docker.")

        try:
            container = self.client.containers.get(container_id)
            container.reload()

            if container.status != "running":
                raise RuntimeError(
                    f"O container {container.name} não está em execução."
                )

            labels = container.attrs.get("Config", {}).get("Labels", {})

            if (
                labels.get("com.docker.compose.project") != self.config.compose_project
                or labels.get("com.docker.compose.service")
                != self.config.compose_service
            ):
                raise RuntimeError(
                    "O container informado não pertence ao serviço "
                    "de workers configurado."
                )

            # Não usar force=True: o container deve estar previamente
            # drenado e encerrar normalmente.
            container.stop(timeout=300)
            container.remove(force=False)

            logger.info(
                "Container %s removido após solicitação de parada.",
                container.name,
            )

        except NotFound as exc:
            raise RuntimeError(f"Container {container_id} não encontrado.") from exc
        except DockerException:
            logger.exception(
                "Falha ao remover o container %s.",
                container_id,
            )
            raise

    def scale_down(self, target_workers: int) -> ScalingResult:
        """Atualiza a quantidade de réplicas após remoção controlada.

        IMPORTANTE:
            O controlador deverá remover previamente o container drenado.
            O comando Compose será executado com --no-recreate.

        Args:
            target_workers: Quantidade desejada de workers.

        Returns:
            Resultado da operação.
        """
        self._validate_target(target_workers)

        self._run_compose_scale(target_workers)

        return ScalingResult(
            success=True,
            operation="scale_down",
            target_workers=target_workers,
            message=f"Escala solicitada para {target_workers} workers.",
        )

    def _validate_target(self, target_workers: int) -> None:
        """Valida a quantidade desejada de workers.

        Args:
            target_workers: Quantidade desejada.

        Raises:
            ValueError: Se estiver fora dos limites configurados.
        """
        if not self.config.min_workers <= target_workers <= self.config.max_workers:
            raise ValueError(
                "Quantidade desejada fora dos limites configurados: "
                f"{self.config.min_workers} a {self.config.max_workers}."
            )

    def close(self) -> None:
        """Fecha a conexão com o Docker Engine."""
        self.client.close()


if __name__ == "__main__":  # pragma: no cover
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )

    settings = AutoscalerConfig.from_env()
    scaler = DockerScaler(settings)

    try:
        print("DockerScaler inicializado.")
        print(f"Projeto Compose: {settings.compose_project}")
        print(f"Serviço: {settings.compose_service}")
        print(f"Limites: {settings.min_workers} a {settings.max_workers} workers")
        print("Nenhuma operação de escala foi executada.")
    finally:
        scaler.close()
