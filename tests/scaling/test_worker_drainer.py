"""Testes unitários para a drenagem segura de workers Celery."""

from unittest.mock import MagicMock, patch

import pytest
from autoscaling.config import AutoscalerConfig
from autoscaling.worker_drainer import WorkerDrainer


@pytest.fixture
def drainer() -> WorkerDrainer:
    """Cria uma instância do WorkerDrainer para os testes."""
    return WorkerDrainer(AutoscalerConfig.from_env())


def configurar_inspecao(
    drainer: WorkerDrainer,
    worker: str,
    snapshots: list[tuple[dict | None, dict | None]],
) -> None:
    """Configura respostas simuladas do mecanismo de inspeção Celery.

    Args:
        drainer: Instância do WorkerDrainer.
        worker: Nome do worker simulado.
        snapshots: Respostas de tarefas ativas e reservadas.
    """
    ping_inspector = MagicMock()
    ping_inspector.ping.return_value = {
        worker: {"ok": "pong"},
    }

    inspectors = [ping_inspector]

    for active, reserved in snapshots:
        inspector = MagicMock()
        inspector.active.return_value = {worker: active} if active is not None else None
        inspector.reserved.return_value = (
            {worker: reserved} if reserved is not None else None
        )
        inspectors.append(inspector)

    drainer.app.control.inspect = MagicMock(side_effect=inspectors)


@pytest.fixture
def worker() -> str:
    """Retorna um nome fictício de worker Celery."""
    return "celery@worker-test"


def preparar_comandos_remotos(drainer: WorkerDrainer) -> None:
    """Simula os comandos remotos de controle do Celery.

    Args:
        drainer: Instância do WorkerDrainer.
    """
    drainer.app.control.cancel_consumer = MagicMock(
        return_value=[{"celery@worker-test": {"ok": "cancelled"}}]
    )
    drainer.app.control.enable_consumer = MagicMock(
        return_value=[{"celery@worker-test": {"ok": "enabled"}}]
    )


def test_drenagem_imediata(
    drainer: WorkerDrainer,
    worker: str,
) -> None:
    """Confirma drenagem quando não existem tarefas no worker."""
    configurar_inspecao(drainer, worker, [([], [])])
    preparar_comandos_remotos(drainer)

    result = drainer.drain_worker(worker)

    assert result.drained is True
    assert result.worker == worker
    assert result.elapsed_seconds >= 0

    drainer.app.control.cancel_consumer.assert_called_once()
    drainer.app.control.enable_consumer.assert_not_called()


def test_drenagem_aguarda_conclusao_das_tarefas(
    drainer: WorkerDrainer,
    worker: str,
) -> None:
    """Confirma que a drenagem aguarda tarefas ativas e reservadas."""
    configurar_inspecao(
        drainer,
        worker,
        [
            ([{"id": "task-1"}], [{"id": "task-2"}]),
            ([], []),
        ],
    )
    preparar_comandos_remotos(drainer)

    with patch("autoscaling.worker_drainer.time.sleep"):
        result = drainer.drain_worker(worker)

    assert result.drained is True
    assert drainer.app.control.inspect.call_count == 3
    drainer.app.control.enable_consumer.assert_not_called()


def test_timeout_reativa_consumo(
    drainer: WorkerDrainer,
    worker: str,
) -> None:
    """Confirma que o consumo é reativado quando o prazo termina."""
    configurar_inspecao(
        drainer,
        worker,
        [
            ([{"id": "task-1"}], []),
        ],
    )
    preparar_comandos_remotos(drainer)

    with (
        patch(
            "autoscaling.worker_drainer.time.monotonic",
            side_effect=[100.0, 102.0],
        ),
        patch("autoscaling.worker_drainer.time.sleep"),
    ):
        result = drainer.drain_worker(
            worker,
            timeout=1,
            poll_interval=1,
        )

    assert result.drained is False
    assert "Prazo de drenagem atingido" in result.reason

    drainer.app.control.cancel_consumer.assert_called_once()
    drainer.app.control.enable_consumer.assert_called_once()


def test_falha_de_inspecao_reativa_consumo(
    drainer: WorkerDrainer,
    worker: str,
) -> None:
    """Confirma proteção quando o worker deixa de responder."""
    configurar_inspecao(
        drainer,
        worker,
        [(None, [])],
    )
    preparar_comandos_remotos(drainer)

    with pytest.raises(RuntimeError, match="deixou de responder"):
        drainer.drain_worker(worker)

    drainer.app.control.cancel_consumer.assert_called_once()
    drainer.app.control.enable_consumer.assert_called_once()


@pytest.mark.parametrize(
    ("worker_name", "timeout", "poll_interval"),
    [
        ("", 300, 5),
        ("celery@worker-test", 0, 5),
        ("celery@worker-test", 300, 0),
    ],
)
def test_validacao_dos_parametros(
    drainer: WorkerDrainer,
    worker_name: str,
    timeout: int,
    poll_interval: int,
) -> None:
    """Rejeita parâmetros inválidos antes de enviar comandos ao Celery."""
    with pytest.raises(ValueError):
        drainer.drain_worker(
            worker_name,
            timeout=timeout,
            poll_interval=poll_interval,
        )


@pytest.mark.parametrize(
    ("active_result", "reserved_result"),
    [
        (None, {"celery@worker-test": []}),
        ({"celery@worker-test": []}, None),
        ({}, {"celery@worker-test": []}),
        ({"celery@worker-test": []}, {}),
    ],
)
def test_inspecao_incompleta_retorna_none(
    drainer: WorkerDrainer,
    worker: str,
    active_result: dict | None,
    reserved_result: dict | None,
) -> None:
    """Retorna None quando a inspeção não fornece dados completos."""
    inspector = MagicMock()
    inspector.active.return_value = active_result
    inspector.reserved.return_value = reserved_result

    drainer.app.control.inspect = MagicMock(return_value=inspector)

    result = drainer._get_worker_tasks(worker)

    assert result is None
    inspector.active.assert_called_once()
    inspector.reserved.assert_called_once()


def test_worker_sem_resposta_ao_ping(
    drainer: WorkerDrainer,
    worker: str,
) -> None:
    """Interrompe a drenagem quando o worker não responde ao ping."""
    inspector = MagicMock()
    inspector.ping.return_value = {}

    drainer.app.control.inspect = MagicMock(return_value=inspector)
    preparar_comandos_remotos(drainer)

    with pytest.raises(RuntimeError, match="não respondeu ao comando ping"):
        drainer.drain_worker(worker)

    drainer.app.control.cancel_consumer.assert_not_called()
    drainer.app.control.enable_consumer.assert_not_called()


def test_cancelamento_do_consumo_sem_confirmacao(
    drainer: WorkerDrainer,
    worker: str,
) -> None:
    """Interrompe a drenagem quando o cancelamento não é confirmado."""
    inspector = MagicMock()
    inspector.ping.return_value = {worker: {"ok": "pong"}}

    drainer.app.control.inspect = MagicMock(return_value=inspector)
    preparar_comandos_remotos(drainer)
    drainer.app.control.cancel_consumer.return_value = None

    with pytest.raises(
        RuntimeError,
        match="não confirmou o cancelamento do consumo",
    ):
        drainer.drain_worker(worker)

    drainer.app.control.cancel_consumer.assert_called_once()
    drainer.app.control.enable_consumer.assert_not_called()


def test_falha_ao_reativar_consumo_nao_oculta_erro_original(
    drainer: WorkerDrainer,
    worker: str,
) -> None:
    """Preserva a falha original quando a reativação também falha."""
    configurar_inspecao(drainer, worker, [(None, [])])
    preparar_comandos_remotos(drainer)

    drainer.app.control.enable_consumer.side_effect = RuntimeError(
        "Falha simulada ao reativar consumo."
    )

    with pytest.raises(RuntimeError, match="deixou de responder"):
        drainer.drain_worker(worker)

    drainer.app.control.enable_consumer.assert_called_once()


def test_close_fecha_aplicacao_celery(drainer: WorkerDrainer) -> None:
    """Confirma que close libera os recursos da aplicação Celery."""
    drainer.app.close = MagicMock()

    drainer.close()

    drainer.app.close.assert_called_once()
