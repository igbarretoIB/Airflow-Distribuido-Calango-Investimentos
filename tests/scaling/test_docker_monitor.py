"""Testes unitários do monitoramento dos containers Docker."""

from unittest.mock import MagicMock, patch

import pytest
from autoscaling.docker_monitor import DockerMonitor, WorkerContainer
from docker.errors import DockerException


@pytest.fixture
def config():
    """Fornece configurações simuladas para o monitor."""
    settings = MagicMock()
    settings.compose_project = "airflow-workers"
    settings.compose_service = "airflow-worker"
    return settings


@pytest.fixture
def docker_client():
    """Cria um cliente Docker simulado."""
    with patch("autoscaling.docker_monitor.docker.from_env") as docker_mock:
        client = MagicMock()
        docker_mock.return_value = client
        yield docker_mock, client


@pytest.fixture
def monitor(config, docker_client):
    """Inicializa o monitor com um cliente Docker simulado."""
    _, client = docker_client
    return DockerMonitor(config), client


def create_container(
    container_id="abcdef1234567890",
    name="airflow-workers-airflow-worker-1",
    status="running",
    health="healthy",
    replica="1",
):
    """Cria um container Docker simulado com labels do Compose."""
    container = MagicMock()
    container.id = container_id
    container.short_id = container_id[:12]
    container.name = name
    container.attrs = {
        "Config": {
            "Labels": {
                "com.docker.compose.container-number": replica,
            }
        },
        "Name": f"/{name}",
        "State": {
            "Status": status,
            "Health": {"Status": health},
        },
    }
    return container


def test_initialization_uses_docker_from_env(config, docker_client):
    """Inicializa o cliente utilizando as configurações do ambiente Docker."""
    docker_mock, _ = docker_client

    DockerMonitor(config)

    docker_mock.assert_called_once_with()


def test_check_connection_returns_true_when_docker_is_available(monitor):
    """Retorna True quando o Docker Engine responde ao ping."""
    instance, client = monitor
    client.ping.return_value = True

    assert instance.check_connection() is True
    client.ping.assert_called_once_with()


def test_check_connection_returns_false_when_docker_is_unavailable(monitor):
    """Retorna False quando o Docker Engine não confirma a conexão."""
    instance, client = monitor
    client.ping.return_value = False

    assert instance.check_connection() is False


def test_check_connection_propagates_docker_error(monitor):
    """Registra e propaga erros de comunicação com o Docker."""
    instance, client = monitor
    client.ping.side_effect = DockerException("Falha de conexão")

    with pytest.raises(DockerException, match="Falha de conexão"):
        instance.check_connection()


def test_get_replica_number_uses_compose_label():
    """Obtém o número da réplica pela label do Docker Compose."""
    container = create_container(replica="3")

    assert DockerMonitor._get_replica_number(container) == 3


def test_get_replica_number_uses_container_name_fallback():
    """Obtém a réplica pelo nome quando a label não está disponível."""
    container = create_container(
        name="airflow-workers-airflow-worker-4",
        replica="",
    )
    container.attrs["Config"]["Labels"] = {}

    assert DockerMonitor._get_replica_number(container) == 4


def test_get_replica_number_raises_error_without_replica():
    """Rejeita containers sem número de réplica identificável."""
    container = create_container(name="airflow-worker")
    container.attrs["Config"]["Labels"] = {}

    with pytest.raises(ValueError, match="Não foi possível identificar"):
        DockerMonitor._get_replica_number(container)


def test_get_workers_filters_by_compose_project_and_service(monitor):
    """Consulta containers utilizando as labels do projeto e serviço."""
    instance, client = monitor
    client.containers.list.return_value = []

    assert instance.get_workers() == []

    client.containers.list.assert_called_once_with(
        all=True,
        filters={
            "label": [
                "com.docker.compose.project=airflow-workers",
                "com.docker.compose.service=airflow-worker",
            ]
        },
    )


def test_get_workers_returns_sorted_container_information(monitor):
    """Retorna os workers ordenados pelo número da réplica."""
    instance, client = monitor

    worker_2 = create_container(
        container_id="bbbbbbbbbbbb2222",
        name="airflow-worker-2",
        replica="2",
    )
    worker_1 = create_container(
        container_id="aaaaaaaaaaaa1111",
        name="airflow-worker-1",
        replica="1",
    )
    client.containers.list.return_value = [worker_2, worker_1]

    workers = instance.get_workers()

    assert len(workers) == 2
    assert workers[0].replica_number == 1
    assert workers[1].replica_number == 2
    assert workers[0].celery_node == "celery@aaaaaaaaaaaa"
    assert workers[0].running is True
    assert workers[0].health == "healthy"


def test_get_workers_handles_stopped_containers(monitor):
    """Identifica corretamente containers que não estão em execução."""
    instance, client = monitor
    container = create_container(status="exited", health="unhealthy")
    client.containers.list.return_value = [container]

    workers = instance.get_workers()

    assert len(workers) == 1
    assert workers[0].running is False
    assert workers[0].status == "exited"
    assert workers[0].health == "unhealthy"


def test_get_workers_uses_unknown_health_when_missing(monitor):
    """Utiliza estado desconhecido quando o healthcheck não existe."""
    instance, client = monitor
    container = create_container()
    container.attrs["State"].pop("Health")
    client.containers.list.return_value = [container]

    workers = instance.get_workers()

    assert workers[0].health == "unknown"


def test_get_workers_propagates_docker_error(monitor):
    """Registra e propaga falhas ao listar containers."""
    instance, client = monitor
    client.containers.list.side_effect = DockerException("Falha ao listar")

    with pytest.raises(DockerException, match="Falha ao listar"):
        instance.get_workers()


def test_get_running_workers_returns_only_running_containers(monitor):
    """Filtra a lista e retorna somente workers em execução."""
    instance, client = monitor

    running = create_container(
        container_id="aaaaaaaaaaaa1111",
        name="airflow-worker-1",
        status="running",
        replica="1",
    )
    stopped = create_container(
        container_id="bbbbbbbbbbbb2222",
        name="airflow-worker-2",
        status="exited",
        replica="2",
    )
    client.containers.list.return_value = [running, stopped]

    workers = instance.get_running_workers()

    assert len(workers) == 1
    assert workers[0].running is True
    assert workers[0].replica_number == 1


def test_close_closes_docker_client(monitor):
    """Encerra os recursos do cliente Docker."""
    instance, client = monitor

    instance.close()

    client.close.assert_called_once_with()


def test_worker_container_is_immutable():
    """Impede a alteração dos atributos do container representado."""
    from dataclasses import FrozenInstanceError

    worker = WorkerContainer(
        container_id="abcdef123456",
        name="airflow-worker-1",
        status="running",
        running=True,
        health="healthy",
        replica_number=1,
        celery_node="celery@abcdef123456",
    )

    with pytest.raises(FrozenInstanceError):
        worker.running = False
