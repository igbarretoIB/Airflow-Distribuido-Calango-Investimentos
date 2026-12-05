"""Testes unitários para as operações de escalabilidade Docker."""

import subprocess
from unittest.mock import MagicMock, patch

import pytest
from autoscaling.config import AutoscalerConfig
from autoscaling.docker_scaler import DockerScaler
from docker.errors import DockerException, NotFound


@pytest.fixture
def docker_scaler() -> DockerScaler:
    """Cria um DockerScaler com cliente Docker simulado."""
    with patch("autoscaling.docker_scaler.docker.from_env"):
        scaler = DockerScaler(AutoscalerConfig.from_env())

    return scaler


@pytest.fixture
def mock_container() -> MagicMock:
    """Cria um container Docker simulado pertencente ao projeto."""
    container = MagicMock()
    container.id = "a" * 64
    container.name = "airflow-workers-airflow-worker-2"
    container.status = "running"
    container.attrs = {
        "Config": {
            "Labels": {
                "com.docker.compose.project": "airflow-workers",
                "com.docker.compose.service": "airflow-worker",
            }
        }
    }
    return container


def test_scale_up_executa_compose(
    docker_scaler: DockerScaler,
) -> None:
    """Confirma que a escala para cima executa o Compose."""
    mock_result = MagicMock(
        returncode=0,
        stdout="Containers started",
        stderr="",
    )

    with patch(
        "autoscaling.docker_scaler.subprocess.run",
        return_value=mock_result,
    ) as run_mock:
        result = docker_scaler.scale_up(3)

    assert result.success is True
    assert result.operation == "scale_up"
    assert result.target_workers == 3

    command = run_mock.call_args.args[0]

    assert "--scale" in command
    assert "airflow-worker=3" in command
    assert "--no-recreate" in command


def test_scale_down_executa_compose(
    docker_scaler: DockerScaler,
) -> None:
    """Confirma que a atualização da escala executa o Compose."""
    mock_result = MagicMock(
        returncode=0,
        stdout="Scale updated",
        stderr="",
    )

    with patch(
        "autoscaling.docker_scaler.subprocess.run",
        return_value=mock_result,
    ) as run_mock:
        result = docker_scaler.scale_down(2)

    assert result.success is True
    assert result.operation == "scale_down"
    assert result.target_workers == 2

    command = run_mock.call_args.args[0]

    assert "--scale" in command
    assert "airflow-worker=2" in command


@pytest.mark.parametrize("target", [0, 6, -1])
def test_rejeita_quantidade_fora_dos_limites(
    docker_scaler: DockerScaler,
    target: int,
) -> None:
    """Impede escalas abaixo do mínimo ou acima do máximo."""
    with patch("autoscaling.docker_scaler.subprocess.run") as run_mock:
        with pytest.raises(ValueError):
            docker_scaler.scale_up(target)

    run_mock.assert_not_called()


def test_remove_container_com_id_completo(
    docker_scaler: DockerScaler,
    mock_container: MagicMock,
) -> None:
    """Confirma a parada e remoção de um container identificado."""
    docker_scaler.client.containers.get.return_value = mock_container

    docker_scaler.remove_drained_container("a" * 64)

    docker_scaler.client.containers.get.assert_called_once_with("a" * 64)
    mock_container.reload.assert_called_once()
    mock_container.stop.assert_called_once_with(timeout=300)
    mock_container.remove.assert_called_once_with(force=False)


def test_rejeita_id_curto(
    docker_scaler: DockerScaler,
) -> None:
    """Impede a remoção utilizando identificador incompleto."""
    with pytest.raises(ValueError, match="ID completo"):
        docker_scaler.remove_drained_container("abc")

    docker_scaler.client.containers.get.assert_not_called()


def test_rejeita_container_que_nao_esta_em_execucao(
    docker_scaler: DockerScaler,
    mock_container: MagicMock,
) -> None:
    """Impede a remoção de um container que não está em execução."""
    mock_container.status = "exited"
    docker_scaler.client.containers.get.return_value = mock_container

    with pytest.raises(RuntimeError, match="não está em execução"):
        docker_scaler.remove_drained_container("a" * 64)

    mock_container.stop.assert_not_called()
    mock_container.remove.assert_not_called()


def test_rejeita_container_de_outro_servico(
    docker_scaler: DockerScaler,
    mock_container: MagicMock,
) -> None:
    """Impede a remoção de containers que não pertencem aos workers."""
    mock_container.attrs["Config"]["Labels"]["com.docker.compose.service"] = (
        "airflow-scheduler"
    )

    docker_scaler.client.containers.get.return_value = mock_container

    with pytest.raises(RuntimeError, match="não pertence ao serviço"):
        docker_scaler.remove_drained_container("a" * 64)

    mock_container.stop.assert_not_called()
    mock_container.remove.assert_not_called()


def test_compose_scale_raises_runtime_error_on_timeout(
    docker_scaler: DockerScaler,
) -> None:
    """Converte timeout do Docker Compose em RuntimeError."""
    with patch(
        "autoscaling.docker_scaler.subprocess.run",
        side_effect=subprocess.TimeoutExpired(
            cmd="docker compose",
            timeout=300,
        ),
    ):
        with pytest.raises(RuntimeError, match="Tempo limite excedido"):
            docker_scaler.scale_up(3)


def test_compose_scale_raises_runtime_error_on_nonzero_exit(
    docker_scaler: DockerScaler,
) -> None:
    """Rejeita execução do Docker Compose com código de erro."""
    mock_result = MagicMock(
        returncode=1,
        stdout="",
        stderr="Erro ao escalar workers",
    )

    with patch(
        "autoscaling.docker_scaler.subprocess.run",
        return_value=mock_result,
    ):
        with pytest.raises(RuntimeError, match="código 1"):
            docker_scaler.scale_up(3)


def test_rejeita_container_nao_encontrado(
    docker_scaler: DockerScaler,
) -> None:
    """Converte a ausência do container em RuntimeError."""
    docker_scaler.client.containers.get.side_effect = NotFound(
        "Container não encontrado"
    )

    with pytest.raises(RuntimeError, match="Container .* não encontrado"):
        docker_scaler.remove_drained_container("a" * 64)


def test_propaga_erro_docker_ao_parar_container(
    docker_scaler: DockerScaler,
    mock_container: MagicMock,
) -> None:
    """Propaga falhas do Docker durante a parada do container."""
    docker_scaler.client.containers.get.return_value = mock_container
    mock_container.stop.side_effect = DockerException("Falha ao parar")

    with pytest.raises(DockerException, match="Falha ao parar"):
        docker_scaler.remove_drained_container("a" * 64)

    mock_container.stop.assert_called_once_with(timeout=300)
    mock_container.remove.assert_not_called()


def test_close_fecha_cliente_docker(
    docker_scaler: DockerScaler,
) -> None:
    """Confirma o fechamento da conexão com o Docker Engine."""
    docker_scaler.close()

    docker_scaler.client.close.assert_called_once()
