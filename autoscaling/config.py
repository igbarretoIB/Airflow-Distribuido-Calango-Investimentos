"""Configurações do autoscaler de workers Celery.

Este módulo centraliza a leitura e validação das variáveis de ambiente
utilizadas pelo processo de escalabilidade automática.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

# Diretório raiz do projeto.
PROJECT_ROOT = Path(__file__).resolve().parents[1]

# Arquivo de ambiente compartilhado pelo projeto.
ENV_FILE = PROJECT_ROOT / ".env"

# Carrega as variáveis sem sobrescrever variáveis já exportadas no sistema.
load_dotenv(dotenv_path=ENV_FILE, override=False)


def _get_int(name: str, default: int) -> int:
    """Obtém uma variável de ambiente e converte seu valor para inteiro.

    Args:
        name: Nome da variável de ambiente.
        default: Valor utilizado quando a variável não está definida.

    Returns:
        Valor convertido para inteiro.

    Raises:
        ValueError: Se o conteúdo da variável não for um número inteiro.
    """
    raw_value = os.getenv(name)

    if raw_value is None or not raw_value.strip():
        return default

    try:
        return int(raw_value)
    except ValueError as exc:
        raise ValueError(
            f"A variável {name} precisa conter um número inteiro."
        ) from exc


@dataclass(frozen=True, slots=True)
class AutoscalerConfig:
    """Representa as configurações validadas do autoscaler."""

    # Conexão com Redis a partir do Windows.
    redis_host: str
    redis_port: int
    redis_db: int

    # Configuração dos workers.
    worker_concurrency: int
    queue_name: str

    # Limites de escalabilidade.
    min_workers: int
    max_workers: int
    initial_workers: int

    # Política de escalabilidade.
    check_interval: int
    scale_up_threshold: int
    scale_down_threshold: int
    cooldown: int
    scale_down_stabilization: int

    # Identificação do Docker Compose.
    compose_project: str
    compose_file: Path
    compose_service: str

    scale_operation_timeout: int = 360

    @classmethod
    def from_env(cls) -> AutoscalerConfig:
        """Cria a configuração a partir das variáveis de ambiente.

        Returns:
            Instância de AutoscalerConfig validada.

        Raises:
            ValueError: Se algum parâmetro estiver inválido.
        """
        config = cls(
            redis_host=os.getenv("AUTOSCALER_REDIS_HOST", "localhost"),
            redis_port=_get_int("REDIS_PORT", 6379),
            redis_db=_get_int("REDIS_BROKER_DB", 0),
            worker_concurrency=_get_int("CELERY_WORKER_CONCURRENCY", 2),
            queue_name=os.getenv("AUTOSCALER_QUEUE", "default"),
            min_workers=_get_int("AUTOSCALER_MIN_WORKERS", 1),
            max_workers=_get_int("AUTOSCALER_MAX_WORKERS", 5),
            initial_workers=_get_int("AUTOSCALER_INITIAL_WORKERS", 3),
            check_interval=_get_int("AUTOSCALER_CHECK_INTERVAL", 10),
            scale_up_threshold=_get_int("AUTOSCALER_SCALE_UP_THRESHOLD", 2),
            scale_down_threshold=_get_int("AUTOSCALER_SCALE_DOWN_THRESHOLD", 0),
            cooldown=_get_int("AUTOSCALER_COOLDOWN", 30),
            scale_down_stabilization=_get_int("AUTOSCALER_SCALE_DOWN_STABILIZATION", 3),
            compose_project="airflow-workers",
            compose_file=(
                PROJECT_ROOT / "airflow-workers" / "docker-compose-workers-dynamic.yaml"
            ),
            compose_service="airflow-worker",
            scale_operation_timeout=_get_int(
                "AUTOSCALER_SCALE_OPERATION_TIMEOUT",
                360,
            ),
        )

        config.validate()
        return config

    def validate(self) -> None:
        """Valida os limites e parâmetros operacionais.

        Raises:
            ValueError: Se algum parâmetro estiver fora dos limites aceitos.
        """
        if not self.redis_host.strip():
            raise ValueError("O endereço do Redis não pode ser vazio.")

        if not 1 <= self.redis_port <= 65535:
            raise ValueError("REDIS_PORT precisa estar entre 1 e 65535.")

        if self.redis_db < 0:
            raise ValueError("REDIS_BROKER_DB não pode ser negativo.")

        if self.worker_concurrency < 1:
            raise ValueError("A concorrência dos workers precisa ser positiva.")

        if not self.queue_name.strip():
            raise ValueError("O nome da fila Celery não pode ser vazio.")

        if self.min_workers < 1:
            raise ValueError("O mínimo de workers precisa ser pelo menos 1.")

        if self.max_workers < self.min_workers:
            raise ValueError("O máximo de workers não pode ser menor que o mínimo.")

        if not self.min_workers <= self.initial_workers <= self.max_workers:
            raise ValueError(
                "A quantidade inicial precisa estar entre o mínimo e o máximo."
            )

        if self.check_interval < 1:
            raise ValueError("O intervalo de monitoramento precisa ser positivo.")

        if self.scale_up_threshold < 1:
            raise ValueError("O limite de escala para cima precisa ser positivo.")

        if self.scale_down_threshold < 0:
            raise ValueError("O limite de escala para baixo não pode ser negativo.")

        if self.cooldown < 0:
            raise ValueError("O cooldown não pode ser negativo.")

        if self.scale_down_stabilization < 1:
            raise ValueError("A estabilização de redução precisa ser pelo menos 1.")

        if self.scale_operation_timeout < 1:
            raise ValueError("O timeout da operação de escala precisa ser positivo.")
        if not self.compose_file.is_file():
            raise FileNotFoundError(
                f"Arquivo Compose não encontrado: {self.compose_file}"
            )


if __name__ == "__main__":  # pragma: no cover
    settings = AutoscalerConfig.from_env()

    print("Configuração do autoscaler validada:")
    print(f"Redis: {settings.redis_host}:{settings.redis_port}")
    print(f"Banco Redis: {settings.redis_db}")
    print(f"Fila Celery: {settings.queue_name}")
    print(f"Concorrência por worker: {settings.worker_concurrency}")
    print(
        "Workers: "
        f"mínimo={settings.min_workers}, "
        f"inicial={settings.initial_workers}, "
        f"máximo={settings.max_workers}"
    )
    print(f"Intervalo de monitoramento: {settings.check_interval}s")
    print(f"Cooldown: {settings.cooldown}s")
    print(f"Compose: {settings.compose_file}")
    print(f"Serviço: {settings.compose_service}")
