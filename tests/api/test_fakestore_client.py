"""Testes unitários do cliente HTTP da FakeStore API."""

from unittest.mock import MagicMock

import pytest
import requests
from src.api.fakestore_client import FakeStoreAPIError, FakeStoreClient


@pytest.fixture
def session_mock() -> MagicMock:
    """Cria uma sessão HTTP simulada para os testes."""
    session = MagicMock(spec=requests.Session)

    # Simula o dicionário de headers existente em requests.Session.
    session.headers = requests.structures.CaseInsensitiveDict()

    return session


@pytest.fixture
def client(session_mock: MagicMock) -> FakeStoreClient:
    """Cria um cliente FakeStore utilizando uma sessão simulada."""
    return FakeStoreClient(
        base_url="https://fakestoreapi.com",
        timeout=10,
        session=session_mock,
    )


@pytest.mark.unit
@pytest.mark.parametrize(
    ("method", "resource"),
    [
        ("get_users", "users"),
        ("get_products", "products"),
        ("get_carts", "carts"),
    ],
)
def test_get_resource_success(
    client: FakeStoreClient,
    session_mock: MagicMock,
    method: str,
    resource: str,
) -> None:
    """Verifica a extração bem-sucedida dos três recursos."""
    expected_data = [{"id": 1, "name": "Test"}]

    response = MagicMock()
    response.json.return_value = expected_data
    session_mock.get.return_value = response

    result = getattr(client, method)()

    assert result == expected_data

    session_mock.get.assert_called_once_with(
        f"https://fakestoreapi.com/{resource}",
        timeout=10,
    )


@pytest.mark.unit
def test_get_resource_invalid_json(
    client: FakeStoreClient,
    session_mock: MagicMock,
) -> None:
    """Verifica o tratamento de uma resposta JSON inválida."""
    response = MagicMock()
    response.json.side_effect = ValueError("JSON inválido")
    session_mock.get.return_value = response

    with pytest.raises(FakeStoreAPIError, match="JSON inválido"):
        client.get_products()


@pytest.mark.unit
def test_get_resource_invalid_structure(
    client: FakeStoreClient,
    session_mock: MagicMock,
) -> None:
    """Verifica se uma resposta que não é uma lista é rejeitada."""
    response = MagicMock()
    response.json.return_value = {"id": 1}
    session_mock.get.return_value = response

    with pytest.raises(FakeStoreAPIError, match="não contém uma lista"):
        client.get_products()


@pytest.mark.unit
def test_get_resource_invalid_records(
    client: FakeStoreClient,
    session_mock: MagicMock,
) -> None:
    """Verifica se registros que não são dicionários são rejeitados."""
    response = MagicMock()
    response.json.return_value = [{"id": 1}, "registro inválido"]
    session_mock.get.return_value = response

    with pytest.raises(FakeStoreAPIError, match="registros inválidos"):
        client.get_products()


@pytest.mark.unit
def test_get_resource_timeout(
    client: FakeStoreClient,
    session_mock: MagicMock,
) -> None:
    """Verifica o tratamento de timeout na comunicação HTTP."""
    session_mock.get.side_effect = requests.Timeout("Tempo excedido")

    with pytest.raises(FakeStoreAPIError, match="Tempo limite excedido"):
        client.get_products()


@pytest.mark.unit
def test_get_resource_connection_error(
    client: FakeStoreClient,
    session_mock: MagicMock,
) -> None:
    """Verifica o tratamento de falha de conexão."""
    session_mock.get.side_effect = requests.ConnectionError("Falha de conexão")

    with pytest.raises(FakeStoreAPIError, match="Não foi possível conectar"):
        client.get_products()


@pytest.mark.unit
def test_get_resource_http_error(
    client: FakeStoreClient,
    session_mock: MagicMock,
) -> None:
    """Verifica o tratamento de erros de resposta HTTP."""
    response = MagicMock()
    response.status_code = 500

    http_error = requests.HTTPError(
        "Erro interno",
        response=response,
    )

    response.raise_for_status.side_effect = http_error
    session_mock.get.return_value = response

    with pytest.raises(FakeStoreAPIError, match="Status: 500"):
        client.get_products()


@pytest.mark.unit
def test_client_rejects_empty_base_url(
    session_mock: MagicMock,
) -> None:
    """Verifica se o cliente rejeita uma URL vazia."""
    with pytest.raises(ValueError, match="URL-base"):
        FakeStoreClient(base_url=" ", session=session_mock)


@pytest.mark.unit
def test_client_rejects_invalid_timeout(
    session_mock: MagicMock,
) -> None:
    """Verifica se o cliente rejeita um timeout não positivo."""
    with pytest.raises(ValueError, match="timeout"):
        FakeStoreClient(timeout=0, session=session_mock)


@pytest.mark.unit
def test_client_closes_owned_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verifica se o cliente fecha a sessão que ele próprio criou."""
    session = MagicMock(spec=requests.Session)
    session.headers = requests.structures.CaseInsensitiveDict()

    monkeypatch.setattr(
        requests,
        "Session",
        lambda: session,
    )

    with FakeStoreClient() as client:
        assert client.session is session

    session.close.assert_called_once()
