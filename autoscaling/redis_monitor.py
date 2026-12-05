"""Monitoramento da fila Celery por meio do Redis."""

from __future__ import annotations

import logging

import redis
from autoscaling.config import AutoscalerConfig
from redis.exceptions import RedisError

logger = logging.getLogger(__name__)


class RedisMonitor:
    """Consulta o Redis utilizado como broker do Celery.

    Esta classe monitora a disponibilidade do Redis e a quantidade
    de mensagens pendentes na fila configurada.
    """

    def __init__(self, config: AutoscalerConfig) -> None:
        """Inicializa o cliente Redis.

        Args:
            config: Configurações validadas do autoscaler.
        """
        self.config = config

        self.client = redis.Redis(
            host=config.redis_host,
            port=config.redis_port,
            db=config.redis_db,
            socket_connect_timeout=5,
            socket_timeout=5,
            decode_responses=True,
        )

    def check_connection(self) -> bool:
        """Verifica se o Redis está acessível.

        Returns:
            True quando o Redis responde ao comando PING.

        Raises:
            RedisError: Se houver falha de comunicação com o Redis.
        """
        try:
            return bool(self.client.ping())
        except RedisError:
            logger.exception("Não foi possível conectar ao Redis.")
            raise

    def get_queue_length(self) -> int:
        """Obtém a quantidade de mensagens pendentes na fila Celery.

        Returns:
            Número de mensagens atualmente aguardando na fila.

        Raises:
            RedisError: Se houver falha ao consultar a fila.
        """
        try:
            queue_length = self.client.llen(self.config.queue_name)

            logger.info(
                "Fila '%s': %d mensagem(ns) pendente(s).",
                self.config.queue_name,
                queue_length,
            )

            return queue_length

        except RedisError:
            logger.exception(
                "Falha ao consultar a fila '%s'.",
                self.config.queue_name,
            )
            raise

    def close(self) -> None:
        """Encerra a conexão com o Redis."""
        self.client.close()


if __name__ == "__main__":  # pragma: no cover
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )

    settings = AutoscalerConfig.from_env()
    monitor = RedisMonitor(settings)

    try:
        if monitor.check_connection():
            print("Conexão com Redis estabelecida.")

        pending_tasks = monitor.get_queue_length()
        print(f"Tarefas pendentes: {pending_tasks}")

    finally:
        monitor.close()
