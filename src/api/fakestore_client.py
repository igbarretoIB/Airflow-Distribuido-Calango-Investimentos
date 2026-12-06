"""Cliente HTTP para integração com a FakeStore API.

Este módulo centraliza as requisições HTTP aos recursos de usuários,
produtos e carrinhos da FakeStore API.
"""

from __future__ import annotations

import logging
import os
from types import TracebackType
from typing import Any

import requests

logger = logging.getLogger(__name__)

# Representa um registro JSON retornado pela API.
JSONRecord = dict[str, Any]


class FakeStoreAPIError(Exception):
    """Representa erros durante a comunicação com a FakeStore API."""


class FakeStoreClient:
    """Cliente HTTP responsável pelo acesso à FakeStore API.

    Utiliza requests.Session para reutilizar conexões HTTP e centralizar
    as configurações de comunicação.

    Attributes:
        base_url: Endereço-base da FakeStore API.
        timeout: Tempo máximo de espera por requisição, em segundos.
        session: Sessão HTTP utilizada nas requisições.
    """

    DEFAULT_BASE_URL = "https://fakestoreapi.com"
    DEFAULT_TIMEOUT = 30.0

    def __init__(
        self,
        base_url: str | None = None,
        timeout: float | None = None,
        session: requests.Session | None = None,
    ) -> None:
        """Inicializa o cliente HTTP.

        Args:
            base_url: URL-base da API. Se omitida, utiliza
                FAKESTORE_API_URL ou a URL padrão.
            timeout: Timeout em segundos. Se omitido, utiliza
                FAKESTORE_TIMEOUT ou 30 segundos.
            session: Sessão HTTP opcional, útil também para testes.

        Raises:
            ValueError: Se a URL ou o timeout forem inválidos.
        """
        configured_url = base_url or os.getenv(
            "FAKESTORE_API_URL",
            self.DEFAULT_BASE_URL,
        )

        configured_timeout = (
            timeout if timeout is not None else self._get_timeout_from_environment()
        )

        if not configured_url.strip():
            raise ValueError("A URL-base da FakeStore API não pode ser vazia.")

        if configured_timeout <= 0:
            raise ValueError("O timeout deve ser maior que zero.")

        self.base_url = configured_url.rstrip("/")
        self.timeout = configured_timeout

        # Quando uma sessão não é fornecida, o próprio cliente a cria.
        self._owns_session = session is None
        self.session = session if session is not None else requests.Session()

        # Configurações HTTP compartilhadas pelas requisições.
        self.session.headers.update(
            {
                "Accept": "application/json",
                "User-Agent": "Calango-Airflow-Investimentos/1.0",
            }
        )

        logger.info(
            "Cliente FakeStore inicializado. URL: %s | Timeout: %s segundos",
            self.base_url,
            self.timeout,
        )

    @staticmethod
    def _get_timeout_from_environment() -> float:
        """Obtém o timeout configurado por variável de ambiente.

        Returns:
            Timeout em segundos.

        Raises:
            ValueError: Se o valor configurado não for numérico.
        """
        raw_timeout = os.getenv(
            "FAKESTORE_TIMEOUT",
            str(FakeStoreClient.DEFAULT_TIMEOUT),
        )

        try:
            return float(raw_timeout)
        except ValueError as exc:
            raise ValueError("FAKESTORE_TIMEOUT deve conter um número válido.") from exc

    def _get_resource(self, resource: str) -> list[JSONRecord]:
        """Consulta um recurso da FakeStore API e valida sua resposta.

        Args:
            resource: Nome do recurso, como users, products ou carts.

        Returns:
            Lista de registros retornados pela API.

        Raises:
            FakeStoreAPIError: Se ocorrer erro HTTP, de conexão, timeout
                ou se a resposta apresentar formato inválido.
        """
        url = f"{self.base_url}/{resource}"

        logger.info("Consultando recurso da FakeStore API: %s", resource)

        try:
            response = self.session.get(
                url,
                timeout=self.timeout,
            )

            # Converte respostas HTTP de erro em exceções.
            response.raise_for_status()

            # Converte o conteúdo JSON em objetos Python.
            payload = response.json()

        except requests.Timeout as exc:
            logger.exception(
                "Timeout ao consultar o recurso '%s'.",
                resource,
            )
            raise FakeStoreAPIError(
                f"Tempo limite excedido ao consultar '{resource}'."
            ) from exc

        except requests.ConnectionError as exc:
            logger.exception(
                "Falha de conexão ao consultar o recurso '%s'.",
                resource,
            )
            raise FakeStoreAPIError(
                f"Não foi possível conectar à FakeStore API: '{resource}'."
            ) from exc

        except requests.HTTPError as exc:
            status_code = (
                exc.response.status_code if exc.response is not None else "desconhecido"
            )

            logger.exception(
                "Erro HTTP ao consultar '%s'. Status: %s",
                resource,
                status_code,
            )
            raise FakeStoreAPIError(
                f"Erro HTTP ao consultar '{resource}'. Status: {status_code}."
            ) from exc

        except requests.RequestException as exc:
            logger.exception(
                "Erro na requisição do recurso '%s'.",
                resource,
            )
            raise FakeStoreAPIError(
                f"Falha na requisição do recurso '{resource}'."
            ) from exc

        except ValueError as exc:
            logger.exception(
                "Resposta JSON inválida para o recurso '%s'.",
                resource,
            )
            raise FakeStoreAPIError(
                f"A API retornou um JSON inválido para '{resource}'."
            ) from exc

        # Valida a estrutura da resposta após a conversão do JSON.
        if not isinstance(payload, list):
            logger.error(
                "Formato inesperado no recurso '%s': era esperada uma lista.",
                resource,
            )
            raise FakeStoreAPIError(f"A resposta de '{resource}' não contém uma lista.")

        if not all(isinstance(item, dict) for item in payload):
            logger.error(
                "O recurso '%s' contém registros em formato inválido.",
                resource,
            )
            raise FakeStoreAPIError(
                f"A resposta de '{resource}' contém registros inválidos."
            )

        logger.info(
            "Recurso '%s' obtido com sucesso. Registros: %d",
            resource,
            len(payload),
        )

        return payload

    def get_users(self) -> list[JSONRecord]:
        """Obtém os usuários cadastrados na FakeStore API.

        Returns:
            Lista de usuários.
        """
        return self._get_resource("users")

    def get_products(self) -> list[JSONRecord]:
        """Obtém os produtos cadastrados na FakeStore API.

        Returns:
            Lista de produtos.
        """
        return self._get_resource("products")

    def get_carts(self) -> list[JSONRecord]:
        """Obtém os carrinhos cadastrados na FakeStore API.

        Returns:
            Lista de carrinhos.
        """
        return self._get_resource("carts")

    def close(self) -> None:
        """Fecha a sessão HTTP quando ela pertence ao cliente."""
        if self._owns_session:
            self.session.close()
            logger.debug("Sessão HTTP da FakeStore encerrada.")

    def __enter__(self) -> FakeStoreClient:
        """Permite utilizar o cliente com o gerenciador de contexto."""
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Encerra a sessão ao sair do gerenciador de contexto."""
        self.close()
