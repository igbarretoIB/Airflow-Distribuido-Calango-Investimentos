"""API instável local para simulação de falhas na integração com a FakeStore.

API local baseada na FakeStore API, utilizada para testar a integração HTTP
do Airflow e o comportamento de retries, exponential backoff e tratamento
de falhas.

Funcionalidades:
    GET /products:
        Consulta os produtos reais da FakeStore API.

    GET /data:
        Simula duas falhas HTTP 500 antes de liberar a consulta dos produtos.

    GET /data/always-fail:
        Sempre retorna HTTP 500.

    GET /reset:
        Reinicia os contadores de chamadas dos endpoints de teste.

    GET /status:
        Retorna o estado da API e os contadores de chamadas.

Objetivo:
    Permitir testar a integração HTTP do Airflow, incluindo retries,
    exponential backoff e tratamento de falhas.
"""

import logging
from typing import Any

import requests
from fastapi import FastAPI, HTTPException

# =============================================================================
# CONFIGURAÇÕES
# =============================================================================

app = FastAPI(
    title="ShopBrasil Fake Unstable API",
    description="API de testes baseada na FakeStore API.",
    version="1.0.0",
)

# Endpoint externo que fornece os dados reais dos produtos.
FAKESTORE_URL = "https://fakestoreapi.com/products"

# Contadores utilizados para simular e acompanhar as chamadas.
call_count = 0
always_fail_call_count = 0

# Quantidade de chamadas que devem falhar antes da consulta real.
FAIL_UNTIL = 2

# Tempo máximo de espera pela resposta da API externa.
REQUEST_TIMEOUT = 30

# Configuração do sistema de logging.
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


# =============================================================================
# FUNÇÃO AUXILIAR — CONSULTAR FAKESTORE API
# =============================================================================


def buscar_produtos_fakestore() -> list[Any]:
    """Consulta os produtos disponibilizados pela FakeStore API.

    Returns:
        list[Any]: Lista de produtos retornados pela API externa.

    Raises:
        HTTPException: Se ocorrer uma falha de comunicação ou se a resposta
            apresentar uma estrutura diferente de uma lista.
    """
    try:
        logger.info("Consultando FakeStore API: %s", FAKESTORE_URL)

        response = requests.get(
            FAKESTORE_URL,
            timeout=REQUEST_TIMEOUT,
        )
        response.raise_for_status()

        produtos = response.json()

        if not isinstance(produtos, list):
            raise ValueError("A FakeStore API não retornou uma lista.")

        logger.info(
            "FakeStore API retornou %s produtos.",
            len(produtos),
        )

        return produtos

    except requests.RequestException as exc:
        logger.exception("Erro na comunicação com a FakeStore API.")

        raise HTTPException(
            status_code=502,
            detail=f"Erro ao consultar FakeStore API: {exc}",
        ) from exc

    except (ValueError, TypeError) as exc:
        logger.exception("Resposta inválida da FakeStore API.")

        raise HTTPException(
            status_code=502,
            detail=f"Resposta inválida da FakeStore API: {exc}",
        ) from exc


# =============================================================================
# ROTA 1 — CONSULTA NORMAL DOS PRODUTOS
# =============================================================================


@app.get("/products")
def products() -> list[Any]:
    """Consulta os produtos da FakeStore API sem simular falhas.

    Returns:
        list[Any]: Produtos retornados pela FakeStore API.

    Raises:
        HTTPException: Se a API externa estiver indisponível ou retornar
            dados inválidos.
    """
    logger.info("Recebida solicitação em /products.")

    return buscar_produtos_fakestore()


# =============================================================================
# ROTA 2 — CONSULTA COM FALHAS SIMULADAS
# =============================================================================


@app.get("/data")
def data() -> list[Any]:
    """Simula instabilidade temporária antes de consultar os produtos.

    As primeiras chamadas, até o limite definido em FAIL_UNTIL, retornam
    HTTP 500. Após esse limite, a rota consulta a FakeStore API normalmente.

    Returns:
        list[Any]: Produtos retornados pela FakeStore API após as falhas
            simuladas.

    Raises:
        HTTPException: HTTP 500 durante a simulação de falhas ou HTTP 502
            quando a consulta à API externa falhar.
    """
    global call_count

    call_count += 1

    logger.info(
        "Requisição /data recebida. Chamada número %s.",
        call_count,
    )

    # Simula indisponibilidade temporária para testar retries do Airflow.
    if call_count <= FAIL_UNTIL:
        logger.warning(
            "Simulando falha na chamada %s de %s.",
            call_count,
            FAIL_UNTIL,
        )

        raise HTTPException(
            status_code=500,
            detail=f"API indisponível (chamada {call_count})",
        )

    logger.info("Falhas simuladas concluídas. Consultando FakeStore API.")

    return buscar_produtos_fakestore()


# =============================================================================
# ROTA 3 — FALHA PERMANENTE
# =============================================================================


@app.get("/data/always-fail")
def data_always_fail() -> None:
    """Simula uma API permanentemente indisponível.

    Incrementa o contador de chamadas e retorna HTTP 500 em todas as
    requisições, permitindo testar o esgotamento dos retries do Airflow.

    Raises:
        HTTPException: Sempre retorna HTTP 500.
    """
    global always_fail_call_count

    always_fail_call_count += 1

    logger.error(
        "Simulando falha permanente da API. Chamada número %s.",
        always_fail_call_count,
    )

    raise HTTPException(
        status_code=500,
        detail="API sempre indisponível",
    )


# =============================================================================
# ROTA 4 — RESET DOS CONTADORES
# =============================================================================


@app.get("/reset")
def reset() -> dict[str, str | int]:
    """Reinicia os contadores de chamadas dos endpoints de teste.

    Returns:
        dict[str, str | int]: Mensagem de confirmação e valores reiniciados
            dos contadores.
    """
    global call_count, always_fail_call_count

    call_count = 0
    always_fail_call_count = 0

    logger.info("Contadores de chamadas reiniciados.")

    return {
        "status": "contador resetado",
        "call_count": call_count,
        "always_fail_call_count": always_fail_call_count,
    }


# =============================================================================
# ROTA 5 — STATUS DA API
# =============================================================================


@app.get("/status")
def status() -> dict[str, str | int]:
    """Retorna informações operacionais e contadores da API.

    Returns:
        dict[str, str | int]: Estado da aplicação, contadores de chamadas,
            limite de falhas, falhas restantes e endereço da API externa.
    """
    return {
        "status": "online",
        "call_count": call_count,
        "always_fail_call_count": always_fail_call_count,
        "total_test_calls": call_count + always_fail_call_count,
        "fail_until": FAIL_UNTIL,
        "remaining_failures": max(FAIL_UNTIL - call_count, 0),
        "fakestore_url": FAKESTORE_URL,
    }
