"""Testes unitários das configurações do autoscaler."""

from dataclasses import replace

import autoscaling.config as config_module
import pytest
from autoscaling.config import AutoscalerConfig


@pytest.fixture
def compose_file(tmp_path):
    """Cria um arquivo Compose temporário para os testes."""
    file_path = tmp_path / "docker-compose.yaml"
    file_path.write_text("services: {}", encoding="utf-8")
    return file_path


@pytest.fixture
def valid_config(compose_file):
    """Fornece uma configuração válida do autoscaler."""
    return AutoscalerConfig(
        redis_host="localhost",
        redis_port=6379,
        redis_db=0,
        worker_concurrency=2,
        queue_name="default",
        min_workers=1,
        max_workers=5,
        initial_workers=3,
        check_interval=10,
        scale_up_threshold=2,
        scale_down_threshold=0,
        cooldown=30,
        scale_down_stabilization=3,
        compose_project="airflow-workers",
        compose_file=compose_file,
        compose_service="airflow-worker",
    )


def test_from_env_uses_default_values(monkeypatch, tmp_path):
    """Carrega os valores padrão quando variáveis não estão definidas."""
    monkeypatch.setattr(config_module, "PROJECT_ROOT", tmp_path)

    env_variables = [
        "AUTOSCALER_REDIS_HOST",
        "REDIS_PORT",
        "REDIS_BROKER_DB",
        "CELERY_WORKER_CONCURRENCY",
        "AUTOSCALER_QUEUE",
        "AUTOSCALER_MIN_WORKERS",
        "AUTOSCALER_MAX_WORKERS",
        "AUTOSCALER_INITIAL_WORKERS",
        "AUTOSCALER_CHECK_INTERVAL",
        "AUTOSCALER_SCALE_UP_THRESHOLD",
        "AUTOSCALER_SCALE_DOWN_THRESHOLD",
        "AUTOSCALER_COOLDOWN",
        "AUTOSCALER_SCALE_DOWN_STABILIZATION",
        "AUTOSCALER_SCALE_OPERATION_TIMEOUT",
    ]

    for variable in env_variables:
        monkeypatch.delenv(variable, raising=False)

    compose_dir = tmp_path / "airflow-workers"
    compose_dir.mkdir()
    (compose_dir / "docker-compose-workers-dynamic.yaml").write_text(
        "services: {}",
        encoding="utf-8",
    )

    config = AutoscalerConfig.from_env()

    assert config.redis_host == "localhost"
    assert config.redis_port == 6379
    assert config.redis_db == 0
    assert config.worker_concurrency == 2
    assert config.queue_name == "default"
    assert config.min_workers == 1
    assert config.max_workers == 5
    assert config.initial_workers == 3
    assert config.check_interval == 10
    assert config.scale_up_threshold == 2
    assert config.scale_down_threshold == 0
    assert config.cooldown == 30
    assert config.scale_down_stabilization == 3
    assert config.compose_project == "airflow-workers"
    assert config.compose_service == "airflow-worker"
    assert config.scale_operation_timeout == 360


def test_from_env_reads_custom_values(monkeypatch, tmp_path):
    """Carrega os valores personalizados das variáveis de ambiente."""
    monkeypatch.setattr(config_module, "PROJECT_ROOT", tmp_path)

    compose_dir = tmp_path / "airflow-workers"
    compose_dir.mkdir()
    (compose_dir / "docker-compose-workers-dynamic.yaml").write_text(
        "services: {}",
        encoding="utf-8",
    )

    values = {
        "AUTOSCALER_REDIS_HOST": "127.0.0.1",
        "REDIS_PORT": "6380",
        "REDIS_BROKER_DB": "2",
        "CELERY_WORKER_CONCURRENCY": "4",
        "AUTOSCALER_QUEUE": "calango",
        "AUTOSCALER_MIN_WORKERS": "2",
        "AUTOSCALER_MAX_WORKERS": "8",
        "AUTOSCALER_INITIAL_WORKERS": "4",
        "AUTOSCALER_CHECK_INTERVAL": "15",
        "AUTOSCALER_SCALE_UP_THRESHOLD": "5",
        "AUTOSCALER_SCALE_DOWN_THRESHOLD": "1",
        "AUTOSCALER_COOLDOWN": "60",
        "AUTOSCALER_SCALE_DOWN_STABILIZATION": "4",
        "AUTOSCALER_SCALE_OPERATION_TIMEOUT": "480",
    }

    for name, value in values.items():
        monkeypatch.setenv(name, value)

    config = AutoscalerConfig.from_env()

    assert config.redis_host == "127.0.0.1"
    assert config.redis_port == 6380
    assert config.redis_db == 2
    assert config.worker_concurrency == 4
    assert config.queue_name == "calango"
    assert config.min_workers == 2
    assert config.max_workers == 8
    assert config.initial_workers == 4
    assert config.check_interval == 15
    assert config.scale_up_threshold == 5
    assert config.scale_down_threshold == 1
    assert config.cooldown == 60
    assert config.scale_down_stabilization == 4
    assert config.scale_operation_timeout == 480


def test_from_env_rejects_invalid_integer(monkeypatch):
    """Rejeita variáveis que não podem ser convertidas para inteiro."""
    monkeypatch.setenv("REDIS_PORT", "abc")

    with pytest.raises(ValueError, match="REDIS_PORT"):
        config_module._get_int("REDIS_PORT", 6379)


def test_get_int_uses_default_when_variable_is_missing(monkeypatch):
    """Retorna o valor padrão quando a variável não existe."""
    monkeypatch.delenv("VARIABLE_NOT_DEFINED", raising=False)

    assert config_module._get_int("VARIABLE_NOT_DEFINED", 10) == 10


def test_get_int_uses_default_when_variable_is_empty(monkeypatch):
    """Retorna o valor padrão quando a variável está vazia."""
    monkeypatch.setenv("VARIABLE_EMPTY", "   ")

    assert config_module._get_int("VARIABLE_EMPTY", 10) == 10


def test_validate_accepts_valid_configuration(valid_config):
    """Aceita uma configuração que respeita todos os limites."""
    valid_config.validate()


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("redis_host", "   ", "Redis"),
        ("redis_port", 0, "REDIS_PORT"),
        ("redis_port", 65536, "REDIS_PORT"),
        ("redis_db", -1, "REDIS_BROKER_DB"),
        ("worker_concurrency", 0, "workers"),
        ("queue_name", " ", "nome da fila"),
        ("min_workers", 0, "workers"),
        ("initial_workers", 0, "quantidade inicial"),
        ("initial_workers", 6, "quantidade inicial"),
        ("check_interval", 0, "intervalo de monitoramento"),
        ("scale_up_threshold", 0, "limite de escala"),
        ("scale_down_threshold", -1, "escala para baixo"),
        ("cooldown", -1, "cooldown"),
        ("scale_down_stabilization", 0, "redução"),
        ("scale_operation_timeout", 0, "timeout"),
        ("scale_operation_timeout", -1, "timeout"),
    ],
)
def test_validate_rejects_invalid_values(valid_config, field, value, message):
    """Rejeita valores inválidos para os parâmetros operacionais."""
    invalid_config = replace(valid_config, **{field: value})

    with pytest.raises(ValueError, match=message):
        invalid_config.validate()


def test_validate_rejects_max_workers_below_minimum(valid_config):
    """Rejeita limite máximo inferior ao mínimo de workers."""
    invalid_config = replace(
        valid_config,
        min_workers=3,
        max_workers=2,
        initial_workers=2,
    )

    with pytest.raises(ValueError, match="workers"):
        invalid_config.validate()


def test_validate_rejects_missing_compose_file(valid_config, tmp_path):
    """Rejeita caminho para arquivo Compose inexistente."""
    invalid_config = replace(
        valid_config,
        compose_file=tmp_path / "missing.yaml",
    )

    with pytest.raises(FileNotFoundError, match="Arquivo Compose"):
        invalid_config.validate()
