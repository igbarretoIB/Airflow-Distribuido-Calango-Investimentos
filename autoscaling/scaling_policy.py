"""Política de decisão para escalabilidade dos workers Celery."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from autoscaling.config import AutoscalerConfig

ScalingAction = Literal["scale_up", "scale_down", "hold"]


@dataclass(frozen=True, slots=True)
class ScalingDecision:
    """Representa uma decisão de escalabilidade.

    Attributes:
        action: Ação recomendada pelo mecanismo de decisão.
        current_workers: Quantidade atual de workers.
        target_workers: Quantidade desejada de workers.
        reason: Justificativa da decisão.
    """

    action: ScalingAction
    current_workers: int
    target_workers: int
    reason: str


def evaluate_scaling(
    config: AutoscalerConfig,
    current_workers: int,
    pending_tasks: int,
    active_tasks: int,
    reserved_tasks: int,
    idle_observations: int,
) -> ScalingDecision:
    """Avalia o estado atual e determina a quantidade desejada de workers.

    Args:
        config: Configurações e limites do autoscaler.
        current_workers: Quantidade atual de workers.
        pending_tasks: Mensagens aguardando na fila Redis.
        active_tasks: Tarefas em execução.
        reserved_tasks: Tarefas recebidas e ainda não iniciadas.
        idle_observations: Verificações consecutivas sem tarefas.

    Returns:
        Decisão contendo a ação e a quantidade desejada de workers.

    Raises:
        ValueError: Se algum indicador informado for negativo.
    """
    indicators = {
        "current_workers": current_workers,
        "pending_tasks": pending_tasks,
        "active_tasks": active_tasks,
        "reserved_tasks": reserved_tasks,
        "idle_observations": idle_observations,
    }

    for name, value in indicators.items():
        if value < 0:
            raise ValueError(f"{name} não pode ser negativo.")

    if current_workers < config.min_workers:
        return ScalingDecision(
            action="scale_up",
            current_workers=current_workers,
            target_workers=config.min_workers,
            reason="Quantidade de workers abaixo do mínimo configurado.",
        )

    if (
        pending_tasks >= config.scale_up_threshold
        and current_workers < config.max_workers
    ):
        return ScalingDecision(
            action="scale_up",
            current_workers=current_workers,
            target_workers=current_workers + 1,
            reason=(
                f"Fila com {pending_tasks} mensagens pendentes. Adicionando um worker."
            ),
        )

    is_idle = (
        pending_tasks <= config.scale_down_threshold
        and active_tasks == 0
        and reserved_tasks == 0
    )

    if (
        is_idle
        and idle_observations >= config.scale_down_stabilization
        and current_workers > config.min_workers
    ):
        return ScalingDecision(
            action="scale_down",
            current_workers=current_workers,
            target_workers=current_workers - 1,
            reason=(
                "Sistema ocioso pelo período de estabilização. Removendo um worker."
            ),
        )

    if (
        current_workers >= config.max_workers
        and pending_tasks >= config.scale_up_threshold
    ):
        reason = "Limite máximo de workers atingido."
    elif current_workers <= config.min_workers and is_idle:
        reason = "Limite mínimo de workers atingido."
    elif not is_idle:
        reason = (
            "Existem tarefas pendentes, ativas ou reservadas. Redução não permitida."
        )
    else:
        reason = "Período de estabilização para redução ainda não atingido."

    return ScalingDecision(
        action="hold",
        current_workers=current_workers,
        target_workers=current_workers,
        reason=reason,
    )
