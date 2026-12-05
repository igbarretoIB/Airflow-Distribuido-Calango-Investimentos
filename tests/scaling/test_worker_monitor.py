"""Testes unitÃ¡rios do monitoramento dos workers Celery."""

from dataclasses import FrozenInstanceError
from unittest.mock import MagicMock, patch

import pytest
from autoscaling.worker_monitor import WorkerMonitor, WorkerSnapshot


@pytest.fixture
def config():
    """Fornece configuraÃ§Ãµes simuladas para o monitor."""
    settings = MagicMock()
    settings.redis_host = "localhost"
    settings.redis_port = 6379
    settings.redis_db = 0
    return settings


@pytest.fixture
def celery_app():
    """Cria uma aplicaÃ§Ã£o Celery simulada."""
    with patch("autoscaling.worker_monitor.Celery") as celery_mock:
        app = MagicMock()
        celery_mock.return_value = app
        yield celery_mock, app


@pytest.fixture
def monitor(config, celery_app):
    """Inicializa um monitor com aplicaÃ§Ã£o Celery simulada."""
    _, app = celery_app
    return WorkerMonitor(config), app


def test_initialization_uses_redis_broker(config, celery_app):
    """Inicializa o Celery com a URL correta do Redis."""
    celery_mock, _ = celery_app
    WorkerMonitor(config)
    celery_mock.assert_called_once_with(
        "calango_autoscaler",
        broker="redis://localhost:6379/0",
    )


def test_get_snapshot_returns_workers_and_task_counts(monitor):
    """Retorna workers, tarefas ativas, reservadas e estatÃ­sticas."""
    instance, app = monitor
    inspector = MagicMock()
    inspector.ping.return_value = {
        "celery@worker-2": {"ok": "pong"},
        "celery@worker-1": {"ok": "pong"},
    }
    inspector.active.return_value = {
        "celery@worker-1": [{"id": "task-1"}, {"id": "task-2"}],
        "celery@worker-2": [{"id": "task-3"}],
    }
    inspector.reserved.return_value = {
        "celery@worker-1": [{"id": "task-4"}],
        "celery@worker-2": [],
    }
    inspector.stats.return_value = {
        "celery@worker-1": {"pool": {"max-concurrency": 2}},
        "celery@worker-2": {"pool": {"max-concurrency": 2}},
    }
    app.control.inspect.return_value = inspector

    snapshot = instance.get_snapshot()

    assert snapshot.workers == ("celery@worker-1", "celery@worker-2")
    assert snapshot.active_count == 3
    assert snapshot.reserved_count == 1
    assert len(snapshot.stats) == 2
    app.control.inspect.assert_called_once_with(timeout=5)
    inspector.ping.assert_called_once_with()
    inspector.active.assert_called_once_with()
    inspector.reserved.assert_called_once_with()
    inspector.stats.assert_called_once_with()


def test_get_snapshot_handles_empty_responses(monitor):
    """Trata respostas vazias quando nÃ£o hÃ¡ workers disponÃ­veis."""
    instance, app = monitor
    inspector = MagicMock()
    inspector.ping.return_value = None
    inspector.active.return_value = None
    inspector.reserved.return_value = None
    inspector.stats.return_value = None
    app.control.inspect.return_value = inspector

    snapshot = instance.get_snapshot()

    assert snapshot.workers == ()
    assert snapshot.active == {}
    assert snapshot.reserved == {}
    assert snapshot.stats == {}
    assert snapshot.active_count == 0
    assert snapshot.reserved_count == 0


def test_get_snapshot_handles_workers_without_tasks(monitor):
    """Identifica workers online sem tarefas ativas ou reservadas."""
    instance, app = monitor
    inspector = MagicMock()
    inspector.ping.return_value = {"celery@worker-1": {"ok": "pong"}}
    inspector.active.return_value = {}
    inspector.reserved.return_value = {}
    inspector.stats.return_value = {}
    app.control.inspect.return_value = inspector

    snapshot = instance.get_snapshot()

    assert snapshot.workers == ("celery@worker-1",)
    assert snapshot.active_count == 0
    assert snapshot.reserved_count == 0


def test_get_snapshot_propagates_inspection_error(monitor):
    """Propaga falhas durante a consulta remota dos workers."""
    instance, app = monitor
    app.control.inspect.side_effect = RuntimeError("Falha de comunicaÃ§Ã£o")

    with pytest.raises(RuntimeError, match="Falha de comunicaÃ§Ã£o"):
        instance.get_snapshot()


def test_close_closes_celery_application(monitor):
    """Encerra os recursos da aplicaÃ§Ã£o Celery."""
    instance, app = monitor
    instance.close()
    app.close.assert_called_once_with()


def test_snapshot_counts_tasks_across_workers():
    """Soma tarefas ativas e reservadas de todos os workers."""
    snapshot = WorkerSnapshot(
        workers=("celery@worker-1", "celery@worker-2"),
        active={
            "celery@worker-1": [{"id": "1"}, {"id": "2"}],
            "celery@worker-2": [{"id": "3"}],
        },
        reserved={
            "celery@worker-1": [{"id": "4"}],
            "celery@worker-2": [{"id": "5"}, {"id": "6"}],
        },
        stats={},
    )
    assert snapshot.active_count == 3
    assert snapshot.reserved_count == 3


def test_snapshot_is_immutable():
    """Impede a alteraÃ§Ã£o dos atributos do snapshot."""
    snapshot = WorkerSnapshot(
        workers=("celery@worker-1",),
        active={},
        reserved={},
        stats={},
    )
    with pytest.raises(FrozenInstanceError):
        snapshot.workers = ("celery@worker-2",)


@pytest.mark.parametrize(
    "failed_method",
    ["ping", "active", "reserved", "stats"],
)
def test_get_snapshot_propagates_errors_from_inspection_methods(
    monitor,
    failed_method,
):
    """Propaga falhas de qualquer consulta remota do Celery."""
    instance, app = monitor
    inspector = MagicMock()

    getattr(inspector, failed_method).side_effect = RuntimeError(
        f"Falha em {failed_method}"
    )

    app.control.inspect.return_value = inspector

    with pytest.raises(
        RuntimeError,
        match=f"Falha em {failed_method}",
    ):
        instance.get_snapshot()
