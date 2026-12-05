"""Testes unitários do controlador de autoscaling."""

import time
from types import SimpleNamespace
from unittest.mock import MagicMock, call

import autoscaling.controller as controller_module
import pytest
from autoscaling.controller import AutoscalerController
from autoscaling.docker_monitor import WorkerContainer
from autoscaling.docker_scaler import ScalingResult
from autoscaling.worker_drainer import DrainResult
from autoscaling.worker_monitor import WorkerSnapshot


@pytest.fixture
def config() -> SimpleNamespace:
    """Cria uma configuração isolada para os testes."""
    return SimpleNamespace(
        min_workers=1,
        max_workers=5,
        check_interval=10,
        scale_up_threshold=2,
        scale_down_threshold=0,
        scale_down_stabilization=2,
        cooldown=30,
        scale_operation_timeout=360,
    )


@pytest.fixture
def dependencies() -> dict[str, MagicMock]:
    """Cria mocks para os componentes externos do controlador."""
    return {
        "redis_monitor": MagicMock(),
        "worker_monitor": MagicMock(),
        "docker_monitor": MagicMock(),
        "docker_scaler": MagicMock(),
        "worker_drainer": MagicMock(),
    }


@pytest.fixture
def controller(
    config: SimpleNamespace,
    dependencies: dict[str, MagicMock],
) -> AutoscalerController:
    """Inicializa o controlador com dependências simuladas."""
    return AutoscalerController(config=config, **dependencies)


@pytest.fixture
def workers() -> list[WorkerContainer]:
    """Cria dois containers de workers em execução."""
    return [
        WorkerContainer(
            container_id="a" * 64,
            name="airflow-worker-1",
            status="running",
            running=True,
            health="healthy",
            replica_number=1,
            celery_node="celery@worker-1",
        ),
        WorkerContainer(
            container_id="b" * 64,
            name="airflow-worker-2",
            status="running",
            running=True,
            health="healthy",
            replica_number=2,
            celery_node="celery@worker-2",
        ),
    ]


@pytest.fixture
def idle_snapshot() -> WorkerSnapshot:
    """Cria um snapshot de dois workers sem tarefas."""
    return WorkerSnapshot(
        workers=("celery@worker-1", "celery@worker-2"),
        active={
            "celery@worker-1": [],
            "celery@worker-2": [],
        },
        reserved={
            "celery@worker-1": [],
            "celery@worker-2": [],
        },
        stats={},
    )


def configure_cycle(
    dependencies: dict[str, MagicMock],
    workers: list[WorkerContainer],
    snapshot: WorkerSnapshot,
    pending_tasks: int = 0,
) -> None:
    """Configura os retornos dos monitores para um ciclo."""
    dependencies["redis_monitor"].get_queue_length.return_value = pending_tasks
    dependencies["worker_monitor"].get_snapshot.return_value = snapshot
    dependencies["docker_monitor"].get_workers.return_value = workers
    dependencies["docker_monitor"].get_running_workers.return_value = workers


def test_initialization_uses_injected_dependencies(
    config: SimpleNamespace,
    dependencies: dict[str, MagicMock],
) -> None:
    """Verifica se o controlador utiliza as dependências injetadas."""
    controller = AutoscalerController(config=config, **dependencies)

    assert controller.config is config
    assert controller.redis_monitor is dependencies["redis_monitor"]
    assert controller.worker_monitor is dependencies["worker_monitor"]
    assert controller.docker_monitor is dependencies["docker_monitor"]
    assert controller.docker_scaler is dependencies["docker_scaler"]
    assert controller.worker_drainer is dependencies["worker_drainer"]


def test_scale_up_when_queue_reaches_threshold(
    controller: AutoscalerController,
    dependencies: dict[str, MagicMock],
    workers: list[WorkerContainer],
    idle_snapshot: WorkerSnapshot,
) -> None:
    """Solicita um worker adicional quando a fila atinge o limite."""
    configure_cycle(
        dependencies,
        workers,
        idle_snapshot,
        pending_tasks=2,
    )
    dependencies["docker_scaler"].scale_up.return_value = ScalingResult(
        success=True,
        operation="scale_up",
        target_workers=3,
        message="Escala executada.",
    )

    result = controller.run_once()

    dependencies["docker_scaler"].scale_up.assert_called_once_with(3)
    assert result["decision"].action == "scale_up"
    assert result["operation"]["success"] is True
    assert controller._desired_workers == 3


def test_convergence_clears_desired_workers(
    controller: AutoscalerController,
    dependencies: dict[str, MagicMock],
    workers: list[WorkerContainer],
    idle_snapshot: WorkerSnapshot,
) -> None:
    """Limpa o estado de convergência quando a escala desejada é atingida."""
    configure_cycle(
        dependencies,
        workers,
        idle_snapshot,
        pending_tasks=2,
    )
    dependencies["docker_scaler"].scale_up.return_value = ScalingResult(
        success=True,
        operation="scale_up",
        target_workers=3,
        message="Escala executada.",
    )

    # Solicita a criação do terceiro worker.
    controller.run_once()

    assert controller._desired_workers == 3
    assert controller._scaling_requested_at is not None

    # Simula a chegada do terceiro worker no Docker.
    third_worker = WorkerContainer(
        container_id="c" * 64,
        name="airflow-worker-3",
        status="running",
        running=True,
        health="healthy",
        replica_number=3,
        celery_node="celery@worker-3",
    )
    workers.append(third_worker)

    # Simula o reconhecimento do terceiro worker pelo Celery.
    updated_snapshot = WorkerSnapshot(
        workers=(
            "celery@worker-1",
            "celery@worker-2",
            "celery@worker-3",
        ),
        active={
            "celery@worker-1": [],
            "celery@worker-2": [],
            "celery@worker-3": [],
        },
        reserved={
            "celery@worker-1": [],
            "celery@worker-2": [],
            "celery@worker-3": [],
        },
        stats={},
    )

    configure_cycle(
        dependencies,
        workers,
        updated_snapshot,
        pending_tasks=0,
    )

    controller.run_once()

    assert controller._desired_workers is None
    assert controller._scaling_requested_at is None


def test_convergence_timeout_clears_desired_workers_and_holds_cycle(
    controller: AutoscalerController,
    dependencies: dict[str, MagicMock],
    workers: list[WorkerContainer],
    idle_snapshot: WorkerSnapshot,
) -> None:
    """Abandona a convergência quando o tempo limite é excedido."""
    configure_cycle(
        dependencies,
        workers,
        idle_snapshot,
        pending_tasks=2,
    )

    controller._desired_workers = 3
    controller._scaling_requested_at = (
        time.monotonic() - controller.config.scale_operation_timeout - 1
    )

    result = controller.run_once()

    assert result["scaling_convergence_timed_out"] is True
    assert controller._desired_workers is None
    assert controller._scaling_requested_at is None

    dependencies["docker_scaler"].scale_up.assert_not_called()
    dependencies["docker_scaler"].scale_down.assert_not_called()


def test_pending_convergence_blocks_new_scaling(
    controller: AutoscalerController,
    dependencies: dict[str, MagicMock],
    workers: list[WorkerContainer],
    idle_snapshot: WorkerSnapshot,
) -> None:
    """Impede novas operações enquanto aguarda a convergência."""
    configure_cycle(
        dependencies,
        workers,
        idle_snapshot,
        pending_tasks=2,
    )

    controller._desired_workers = 3
    controller._scaling_requested_at = time.monotonic()

    result = controller.run_once()

    assert result["operation"] is None
    assert controller._desired_workers == 3

    dependencies["docker_scaler"].scale_up.assert_not_called()
    dependencies["docker_scaler"].scale_down.assert_not_called()


def test_scale_down_drains_worker_before_removing_container(
    controller: AutoscalerController,
    dependencies: dict[str, MagicMock],
    workers: list[WorkerContainer],
    idle_snapshot: WorkerSnapshot,
) -> None:
    """Drena o worker antes de remover seu container e reduzir a escala."""
    configure_cycle(
        dependencies,
        workers,
        idle_snapshot,
    )

    dependencies["worker_drainer"].drain_worker.return_value = DrainResult(
        worker="celery@worker-2",
        drained=True,
        elapsed_seconds=2.0,
        reason="Worker drenado.",
    )
    dependencies["docker_scaler"].scale_down.return_value = ScalingResult(
        success=True,
        operation="scale_down",
        target_workers=1,
        message="Escala reduzida.",
    )

    # A primeira observação não é suficiente para autorizar a redução.
    controller.run_once()

    # A segunda observação consecutiva autoriza a redução.
    result = controller.run_once()

    dependencies["worker_drainer"].drain_worker.assert_called_once_with(
        "celery@worker-2"
    )
    dependencies["docker_scaler"].remove_drained_container.assert_called_once_with(
        workers[1].container_id
    )
    dependencies["docker_scaler"].scale_down.assert_called_once_with(1)

    assert result["decision"].action == "scale_down"
    assert result["operation"]["success"] is True

    assert dependencies["worker_drainer"].mock_calls == [
        call.drain_worker("celery@worker-2")
    ]
    assert dependencies["docker_scaler"].mock_calls == [
        call.remove_drained_container(workers[1].container_id),
        call.scale_down(1),
    ]


def test_scale_down_is_blocked_when_drain_fails(
    controller: AutoscalerController,
    dependencies: dict[str, MagicMock],
    workers: list[WorkerContainer],
    idle_snapshot: WorkerSnapshot,
) -> None:
    """Impede a remoção do container quando a drenagem falha."""
    configure_cycle(dependencies, workers, idle_snapshot)

    dependencies["worker_drainer"].drain_worker.return_value = DrainResult(
        worker="celery@worker-1",
        drained=False,
        elapsed_seconds=300.0,
        reason="Tempo limite de drenagem excedido.",
    )

    controller.run_once()
    result = controller.run_once()

    dependencies["worker_drainer"].drain_worker.assert_called_once()
    dependencies["docker_scaler"].remove_drained_container.assert_not_called()
    dependencies["docker_scaler"].scale_down.assert_not_called()

    assert result["operation"]["success"] is False


def test_scale_up_is_blocked_during_cooldown(
    controller: AutoscalerController,
    dependencies: dict[str, MagicMock],
    workers: list[WorkerContainer],
    idle_snapshot: WorkerSnapshot,
) -> None:
    """Impede uma nova escala enquanto o cooldown está ativo."""
    import time

    configure_cycle(
        dependencies,
        workers,
        idle_snapshot,
        pending_tasks=2,
    )

    controller._last_scaling_time = time.monotonic()

    result = controller.run_once()

    dependencies["docker_scaler"].scale_up.assert_not_called()
    assert result["decision"].action == "scale_up"
    assert result["operation"] is None


def test_idle_stabilization_requires_consecutive_observations(
    controller: AutoscalerController,
    dependencies: dict[str, MagicMock],
    workers: list[WorkerContainer],
    idle_snapshot: WorkerSnapshot,
) -> None:
    """Exige observações consecutivas de ociosidade antes de reduzir."""
    configure_cycle(dependencies, workers, idle_snapshot)

    first_result = controller.run_once()

    assert first_result["decision"].action == "hold"
    assert controller._idle_observations == 1
    dependencies["docker_scaler"].scale_down.assert_not_called()

    second_result = controller.run_once()

    assert second_result["decision"].action == "scale_down"
    assert controller._idle_observations == 2


def test_idle_observations_reset_when_tasks_are_pending(
    controller: AutoscalerController,
    dependencies: dict[str, MagicMock],
    workers: list[WorkerContainer],
    idle_snapshot: WorkerSnapshot,
) -> None:
    """Reinicia a estabilização quando a fila recebe novas tarefas."""
    configure_cycle(dependencies, workers, idle_snapshot)

    controller.run_once()
    assert controller._idle_observations == 1

    dependencies["redis_monitor"].get_queue_length.return_value = 1

    controller.run_once()

    assert controller._idle_observations == 0


def test_incomplete_snapshot_blocks_scale_down(
    controller: AutoscalerController,
    dependencies: dict[str, MagicMock],
    workers: list[WorkerContainer],
    idle_snapshot: WorkerSnapshot,
) -> None:
    """Impede a redução quando faltam informações de algum worker."""
    configure_cycle(dependencies, workers, idle_snapshot)

    # Primeira observação válida de ociosidade.
    controller.run_once()
    assert controller._idle_observations == 1

    # Simula a ausência de informações de tarefas reservadas do worker 2.
    incomplete_snapshot = WorkerSnapshot(
        workers=("celery@worker-1", "celery@worker-2"),
        active={
            "celery@worker-1": [],
            "celery@worker-2": [],
        },
        reserved={
            "celery@worker-1": [],
        },
        stats={},
    )

    dependencies["worker_monitor"].get_snapshot.return_value = incomplete_snapshot

    result = controller.run_once()

    assert controller._idle_observations == 0
    assert result["decision"].action == "hold"
    dependencies["docker_scaler"].scale_down.assert_not_called()


def test_no_running_workers_is_not_considered_idle(
    controller: AutoscalerController,
    dependencies: dict[str, MagicMock],
) -> None:
    """Não considera completo um snapshot sem containers em execução."""
    empty_snapshot = WorkerSnapshot(
        workers=(),
        active={},
        reserved={},
        stats={},
    )

    configure_cycle(
        dependencies,
        workers=[],
        snapshot=empty_snapshot,
    )

    # Simula uma observação anterior de ociosidade.
    controller._idle_observations = 1

    controller.run_once()

    assert controller._idle_observations == 0
    dependencies["docker_scaler"].scale_down.assert_not_called()


def test_monitor_failure_does_not_trigger_scaling(
    controller: AutoscalerController,
    dependencies: dict[str, MagicMock],
) -> None:
    """Não executa decisões de escala quando um monitor falha."""
    dependencies["redis_monitor"].get_queue_length.side_effect = ConnectionError(
        "Redis indisponível."
    )

    with pytest.raises(ConnectionError):
        controller.run_once()

    dependencies["worker_monitor"].get_snapshot.assert_not_called()
    dependencies["docker_scaler"].scale_up.assert_not_called()
    dependencies["docker_scaler"].scale_down.assert_not_called()


def test_close_releases_all_dependencies(
    controller: AutoscalerController,
    dependencies: dict[str, MagicMock],
) -> None:
    """Fecha todos os componentes do controlador."""
    controller.close()

    for component in dependencies.values():
        component.close.assert_called_once()


def test_close_is_idempotent(
    controller: AutoscalerController,
    dependencies: dict[str, MagicMock],
) -> None:
    """Evita fechar os componentes mais de uma vez."""
    controller.close()
    controller.close()

    for component in dependencies.values():
        component.close.assert_called_once()


def test_close_continues_when_component_close_fails(
    controller: AutoscalerController,
    dependencies: dict[str, MagicMock],
) -> None:
    """Continua fechando os componentes mesmo quando um deles falha."""
    dependencies["worker_drainer"].close.side_effect = RuntimeError(
        "Falha ao fechar drainer."
    )

    controller.close()

    for component in dependencies.values():
        component.close.assert_called_once()

    assert controller._closed is True


def test_scale_down_is_blocked_at_minimum_workers(
    controller: AutoscalerController,
    dependencies: dict[str, MagicMock],
    workers: list[WorkerContainer],
    idle_snapshot: WorkerSnapshot,
) -> None:
    """Impede a redução quando o mínimo de workers já foi atingido."""
    result = controller._scale_down(
        target_workers=1,
        running_containers=workers[:1],
        snapshot=idle_snapshot,
    )

    assert result["success"] is False
    assert "limite mínimo" in result["message"]

    dependencies["worker_drainer"].drain_worker.assert_not_called()
    dependencies["docker_scaler"].remove_drained_container.assert_not_called()
    dependencies["docker_scaler"].scale_down.assert_not_called()


def test_scale_down_is_blocked_without_eligible_workers(
    controller: AutoscalerController,
    dependencies: dict[str, MagicMock],
    workers: list[WorkerContainer],
) -> None:
    """Impede a redução quando não existem workers elegíveis."""
    empty_snapshot = WorkerSnapshot(
        workers=(),
        active={},
        reserved={},
        stats={},
    )

    result = controller._scale_down(
        target_workers=1,
        running_containers=workers,
        snapshot=empty_snapshot,
    )

    assert result["success"] is False
    assert "Nenhum worker elegível" in result["message"]

    dependencies["worker_drainer"].drain_worker.assert_not_called()
    dependencies["docker_scaler"].remove_drained_container.assert_not_called()
    dependencies["docker_scaler"].scale_down.assert_not_called()


def test_scale_down_is_blocked_when_all_workers_have_active_tasks(
    controller: AutoscalerController,
    dependencies: dict[str, MagicMock],
    workers: list[WorkerContainer],
) -> None:
    """Impede a drenagem quando todos os workers possuem tarefas ativas."""
    busy_snapshot = WorkerSnapshot(
        workers=(
            "celery@worker-1",
            "celery@worker-2",
        ),
        active={
            "celery@worker-1": ["task-1"],
            "celery@worker-2": ["task-2"],
        },
        reserved={
            "celery@worker-1": [],
            "celery@worker-2": [],
        },
        stats={},
    )

    result = controller._scale_down(
        target_workers=1,
        running_containers=workers,
        snapshot=busy_snapshot,
    )

    assert result["success"] is False
    assert "Nenhum worker está ocioso" in result["message"]

    dependencies["worker_drainer"].drain_worker.assert_not_called()
    dependencies["docker_scaler"].remove_drained_container.assert_not_called()
    dependencies["docker_scaler"].scale_down.assert_not_called()


def test_run_forever_executes_cycles_until_stop_event(
    controller: AutoscalerController,
    config: SimpleNamespace,
) -> None:
    """Executa ciclos até que o evento de parada seja sinalizado."""
    stop_event = MagicMock()
    stop_event.is_set.side_effect = [False, True]

    controller._stop_event = stop_event
    controller.run_once = MagicMock()

    controller.run_forever()

    controller.run_once.assert_called_once_with()
    stop_event.wait.assert_called_once_with(config.check_interval)


def test_run_forever_continues_after_cycle_exception(
    controller: AutoscalerController,
    config: SimpleNamespace,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Registra falhas de um ciclo sem interromper o loop."""
    stop_event = MagicMock()
    stop_event.is_set.side_effect = [False, True]

    controller._stop_event = stop_event
    controller.run_once = MagicMock(
        side_effect=RuntimeError("Falha simulada no ciclo.")
    )

    with caplog.at_level("ERROR"):
        controller.run_forever()

    controller.run_once.assert_called_once_with()
    stop_event.wait.assert_called_once_with(config.check_interval)
    assert "Falha durante o ciclo do autoscaler" in caplog.text
    assert "Falha simulada no ciclo." in caplog.text


def test_stop_sets_stop_event(
    controller: AutoscalerController,
) -> None:
    """Sinaliza o evento responsável por encerrar o loop."""
    controller.stop()

    assert controller._stop_event.is_set()


def test_context_manager_stops_and_closes_controller(
    controller: AutoscalerController,
    dependencies: dict[str, MagicMock],
) -> None:
    """Encerra o controlador e libera recursos ao sair do contexto."""
    with controller as context_controller:
        assert context_controller is controller
        assert controller._stop_event.is_set() is False

    assert controller._stop_event.is_set() is True
    assert controller._closed is True

    for component in dependencies.values():
        component.close.assert_called_once()


def test_main_runs_autoscaler(
    config: SimpleNamespace,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Inicializa e executa o autoscaler normalmente."""
    config_loader = MagicMock(return_value=config)
    controller_instance = MagicMock()
    controller_instance.__enter__.return_value = controller_instance

    controller_factory = MagicMock(return_value=controller_instance)

    monkeypatch.setattr(
        controller_module.AutoscalerConfig,
        "from_env",
        config_loader,
    )
    monkeypatch.setattr(
        controller_module,
        "AutoscalerController",
        controller_factory,
    )

    controller_module.main()

    config_loader.assert_called_once_with()
    controller_factory.assert_called_once_with(config)
    controller_instance.run_forever.assert_called_once_with()
    controller_instance.stop.assert_not_called()
    controller_instance.__exit__.assert_called_once()


def test_main_stops_autoscaler_on_keyboard_interrupt(
    config: SimpleNamespace,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Solicita parada controlada quando ocorre uma interrupção."""
    config_loader = MagicMock(return_value=config)
    controller_instance = MagicMock()
    controller_instance.__enter__.return_value = controller_instance
    controller_instance.run_forever.side_effect = KeyboardInterrupt

    controller_factory = MagicMock(return_value=controller_instance)

    monkeypatch.setattr(
        controller_module.AutoscalerConfig,
        "from_env",
        config_loader,
    )
    monkeypatch.setattr(
        controller_module,
        "AutoscalerController",
        controller_factory,
    )

    controller_module.main()

    config_loader.assert_called_once_with()
    controller_factory.assert_called_once_with(config)
    controller_instance.run_forever.assert_called_once_with()
    controller_instance.stop.assert_called_once_with()
    controller_instance.__exit__.assert_called_once()


def test_pending_convergence_without_request_timestamp(
    controller: AutoscalerController,
    dependencies: dict[str, MagicMock],
    workers: list[WorkerContainer],
    idle_snapshot: WorkerSnapshot,
) -> None:
    """Aguarda a convergência quando não existe instante de solicitação."""
    configure_cycle(
        dependencies,
        workers,
        idle_snapshot,
        pending_tasks=2,
    )

    controller._desired_workers = 3
    controller._scaling_requested_at = None

    result = controller.run_once()

    assert result["operation"] is None
    assert controller._desired_workers == 3
    assert controller._scaling_requested_at is None

    dependencies["docker_scaler"].scale_up.assert_not_called()
    dependencies["docker_scaler"].scale_down.assert_not_called()


def test_unknown_scaling_action_does_not_execute_operation(
    controller: AutoscalerController,
    dependencies: dict[str, MagicMock],
    workers: list[WorkerContainer],
    idle_snapshot: WorkerSnapshot,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Não executa operações quando a política retorna ação desconhecida."""
    configure_cycle(
        dependencies,
        workers,
        idle_snapshot,
    )

    unknown_decision = SimpleNamespace(
        action="unknown",
        target_workers=2,
        reason="Ação não reconhecida.",
    )

    monkeypatch.setattr(
        controller_module,
        "evaluate_scaling",
        lambda **kwargs: unknown_decision,
    )

    result = controller.run_once()

    assert result["decision"] is unknown_decision
    assert result["operation"] is None

    dependencies["docker_scaler"].scale_up.assert_not_called()
    dependencies["docker_scaler"].scale_down.assert_not_called()
