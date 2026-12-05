"""Testes unitários do monitoramento Redis."""

from unittest.mock import MagicMock, patch

import pytest
from autoscaling.redis_monitor import RedisMonitor
from redis.exceptions import RedisError


@pytest.fixture
def config():
    """Fornece configurações simuladas para o Redis."""
    settings = MagicMock()
    settings.redis_host = "localhost"
    settings.redis_port = 6379
    settings.redis_db = 0
    settings.queue_name = "default"

    return settings


@pytest.fixture
def redis_client():
    """Cria um cliente Redis simulado."""
    with patch("autoscaling.redis_monitor.redis.Redis") as redis_mock:
        client = MagicMock()
        redis_mock.return_value = client

        yield redis_mock, client


def test_initialization_uses_config(config, redis_client):
    """Inicializa o cliente Redis com as configurações esperadas."""
    redis_mock, _ = redis_client

    RedisMonitor(config)

    redis_mock.assert_called_once_with(
        host="localhost",
        port=6379,
        db=0,
        socket_connect_timeout=5,
        socket_timeout=5,
        decode_responses=True,
    )


def test_check_connection_success(config, redis_client):
    """Retorna True quando o Redis responde ao PING."""
    _, client = redis_client
    client.ping.return_value = True

    monitor = RedisMonitor(config)

    assert monitor.check_connection() is True
    client.ping.assert_called_once_with()


def test_check_connection_returns_false(config, redis_client):
    """Retorna False quando o PING não confirma a conexão."""
    _, client = redis_client
    client.ping.return_value = False

    monitor = RedisMonitor(config)

    assert monitor.check_connection() is False
    client.ping.assert_called_once_with()


def test_check_connection_raises_redis_error(config, redis_client):
    """Propaga erros de comunicação durante o PING."""
    _, client = redis_client
    client.ping.side_effect = RedisError("Redis indisponível")

    monitor = RedisMonitor(config)

    with pytest.raises(RedisError, match="Redis indisponível"):
        monitor.check_connection()

    client.ping.assert_called_once_with()


def test_get_queue_length_returns_length(config, redis_client):
    """Retorna a quantidade de mensagens pendentes na fila."""
    _, client = redis_client
    client.llen.return_value = 5

    monitor = RedisMonitor(config)

    assert monitor.get_queue_length() == 5
    client.llen.assert_called_once_with("default")


def test_get_queue_length_returns_zero(config, redis_client):
    """Retorna zero quando a fila está vazia."""
    _, client = redis_client
    client.llen.return_value = 0

    monitor = RedisMonitor(config)

    assert monitor.get_queue_length() == 0
    client.llen.assert_called_once_with("default")


def test_get_queue_length_raises_redis_error(config, redis_client):
    """Propaga erros de comunicação durante a consulta da fila."""
    _, client = redis_client
    client.llen.side_effect = RedisError("Falha ao consultar fila")

    monitor = RedisMonitor(config)

    with pytest.raises(RedisError, match="Falha ao consultar fila"):
        monitor.get_queue_length()

    client.llen.assert_called_once_with("default")


def test_close_closes_redis_client(config, redis_client):
    """Encerra a conexão com o Redis."""
    _, client = redis_client

    monitor = RedisMonitor(config)
    monitor.close()

    client.close.assert_called_once_with()
