"""Monitoramento de saÃºde dos serviÃ§os da arquitetura distribuÃ­da."""

import os

import requests


def carregar_saude_airflow() -> dict:
    """Consulta o endpoint oficial de saÃºde da API do Airflow."""
    base_url = os.getenv(
        "AIRFLOW_API_URL",
        "http://airflow-webserver:8080",
    ).rstrip("/")

    url = f"{base_url}/api/v1/health"

    try:
        response = requests.get(url, timeout=5)
        response.raise_for_status()
        dados = response.json()

        metadatabase = dados.get("metadatabase", {})
        scheduler = dados.get("scheduler", {})
        triggerer = dados.get("triggerer", {})
        dag_processor = dados.get("dag_processor", {})

        return {
            "servico": "Airflow API",
            "status": "healthy",
            "http_status": response.status_code,
            "metadatabase": metadatabase.get("status", "unknown"),
            "scheduler": scheduler.get("status", "unknown"),
            "triggerer": triggerer.get("status", "unknown"),
            "dag_processor": dag_processor.get("status", "unknown"),
            "mensagem": "API do Airflow respondeu corretamente.",
        }

    except requests.RequestException as erro:
        return {
            "servico": "Airflow API",
            "status": "unhealthy",
            "http_status": None,
            "metadatabase": "unknown",
            "scheduler": "unknown",
            "triggerer": "unknown",
            "dag_processor": "unknown",
            "mensagem": str(erro),
        }

    except (ValueError, AttributeError) as erro:
        return {
            "servico": "Airflow API",
            "status": "unhealthy",
            "http_status": None,
            "metadatabase": "unknown",
            "scheduler": "unknown",
            "triggerer": "unknown",
            "dag_processor": "unknown",
            "mensagem": f"Resposta invÃ¡lida da API: {erro}",
        }


def carregar_saude_redis() -> dict:
    """Verifica a conexÃ£o Redis e o tamanho da fila Celery."""
    import redis

    host = os.getenv("REDIS_HOST", "airflow-redis")
    port = int(os.getenv("REDIS_PORT", "6379"))
    db = int(os.getenv("REDIS_BROKER_DB", "0"))
    fila = os.getenv("CELERY_DEFAULT_QUEUE", "default")

    try:
        cliente = redis.Redis(
            host=host,
            port=port,
            db=db,
            socket_connect_timeout=5,
            socket_timeout=5,
            decode_responses=True,
        )

        conectado = cliente.ping()
        tamanho_fila = cliente.llen(fila)

        return {
            "servico": "Redis",
            "status": "healthy" if conectado else "unhealthy",
            "conectado": conectado,
            "fila": fila,
            "mensagens_na_fila": tamanho_fila,
            "mensagem": "Redis respondeu corretamente.",
        }

    except redis.RedisError as erro:
        return {
            "servico": "Redis",
            "status": "unhealthy",
            "conectado": False,
            "fila": fila,
            "mensagens_na_fila": None,
            "mensagem": str(erro),
        }


def carregar_saude_postgres() -> dict:
    """Verifica a conexÃ£o e as permissÃµes da conta de monitoramento."""
    from dashboard.services.database import test_connection

    try:
        dados = test_connection()

        somente_leitura = dados["read_only"] == "on"
        nao_superusuario = dados["is_superuser"] == "off"

        saudavel = somente_leitura and nao_superusuario

        return {
            "servico": "PostgreSQL",
            "status": "healthy" if saudavel else "warning",
            "usuario": dados["database_user"],
            "banco": dados["database_name"],
            "somente_leitura": somente_leitura,
            "superusuario": dados["is_superuser"],
            "mensagem": (
                "ConexÃ£o estabelecida com permissÃµes restritas."
                if saudavel
                else "ConexÃ£o estabelecida, mas as permissÃµes devem ser verificadas."
            ),
        }

    except Exception as erro:
        return {
            "servico": "PostgreSQL",
            "status": "unhealthy",
            "usuario": None,
            "banco": None,
            "somente_leitura": None,
            "superusuario": None,
            "mensagem": str(erro),
        }
