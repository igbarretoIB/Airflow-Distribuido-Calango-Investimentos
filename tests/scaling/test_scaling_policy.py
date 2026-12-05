"""Testes unitários da política de escalabilidade."""

import pytest
from autoscaling.config import AutoscalerConfig
from autoscaling.scaling_policy import evaluate_scaling


@pytest.fixture
def config() -> AutoscalerConfig:
    """Fornece a configuração real validada do autoscaler."""
    return AutoscalerConfig.from_env()


def test_scale_up_when_queue_reaches_threshold(
    config: AutoscalerConfig,
) -> None:
    """Deve adicionar um worker quando a fila atingir o limite."""
    decision = evaluate_scaling(
        config=config,
        current_workers=2,
        pending_tasks=5,
        active_tasks=4,
        reserved_tasks=0,
        idle_observations=0,
    )

    assert decision.action == "scale_up"
    assert decision.target_workers == 3


def test_hold_when_tasks_are_active(
    config: AutoscalerConfig,
) -> None:
    """Não deve reduzir workers enquanto houver tarefas ativas."""
    decision = evaluate_scaling(
        config=config,
        current_workers=2,
        pending_tasks=0,
        active_tasks=2,
        reserved_tasks=0,
        idle_observations=0,
    )

    assert decision.action == "hold"
    assert decision.target_workers == 2


def test_hold_before_idle_stabilization(
    config: AutoscalerConfig,
) -> None:
    """Deve aguardar o período mínimo de estabilização."""
    decision = evaluate_scaling(
        config=config,
        current_workers=2,
        pending_tasks=0,
        active_tasks=0,
        reserved_tasks=0,
        idle_observations=2,
    )

    assert decision.action == "hold"


def test_scale_down_after_idle_stabilization(
    config: AutoscalerConfig,
) -> None:
    """Deve remover apenas um worker após estabilização."""
    decision = evaluate_scaling(
        config=config,
        current_workers=2,
        pending_tasks=0,
        active_tasks=0,
        reserved_tasks=0,
        idle_observations=3,
    )

    assert decision.action == "scale_down"
    assert decision.target_workers == 1


def test_hold_at_maximum_workers(
    config: AutoscalerConfig,
) -> None:
    """Não deve ultrapassar o limite máximo de workers."""
    decision = evaluate_scaling(
        config=config,
        current_workers=5,
        pending_tasks=5,
        active_tasks=0,
        reserved_tasks=0,
        idle_observations=0,
    )

    assert decision.action == "hold"
    assert decision.target_workers == 5


def test_hold_at_minimum_workers(
    config: AutoscalerConfig,
) -> None:
    """Não deve reduzir a quantidade abaixo do mínimo."""
    decision = evaluate_scaling(
        config=config,
        current_workers=1,
        pending_tasks=0,
        active_tasks=0,
        reserved_tasks=0,
        idle_observations=5,
    )

    assert decision.action == "hold"
    assert decision.target_workers == 1


@pytest.mark.parametrize(
    "field",
    [
        "current_workers",
        "pending_tasks",
        "active_tasks",
        "reserved_tasks",
        "idle_observations",
    ],
)
def test_reject_negative_indicators(
    config: AutoscalerConfig,
    field: str,
) -> None:
    """Deve rejeitar indicadores negativos."""
    indicators = {
        "current_workers": 2,
        "pending_tasks": 0,
        "active_tasks": 0,
        "reserved_tasks": 0,
        "idle_observations": 0,
    }
    indicators[field] = -1

    with pytest.raises(ValueError):
        evaluate_scaling(config=config, **indicators)
