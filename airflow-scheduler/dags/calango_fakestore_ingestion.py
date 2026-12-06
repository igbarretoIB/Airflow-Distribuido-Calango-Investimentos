"""Ingestão horária de usuários, produtos e carrinhos da FakeStore API."""

from __future__ import annotations

import logging
import os
from datetime import datetime
from typing import Any

import pendulum
import psycopg2
import requests
from airflow.decorators import dag, task
from psycopg2.extras import Json, execute_values

logger = logging.getLogger(__name__)

API_BASE_URL = "https://fakestoreapi.com"
REQUEST_TIMEOUT = 30

UPSERTS: dict[str, str] = {
    "users": """
        INSERT INTO fakestore_users (
            id, email, username, first_name, last_name,
            phone, city, zipcode, payload
        ) VALUES %s
        ON CONFLICT (id) DO UPDATE SET
            email = EXCLUDED.email,
            username = EXCLUDED.username,
            first_name = EXCLUDED.first_name,
            last_name = EXCLUDED.last_name,
            phone = EXCLUDED.phone,
            city = EXCLUDED.city,
            zipcode = EXCLUDED.zipcode,
            payload = EXCLUDED.payload,
            ingested_at = CURRENT_TIMESTAMP
    """,
    "products": """
        INSERT INTO fakestore_products (
            id, title, price, category, description, image_url,
            rating_rate, rating_count, payload
        ) VALUES %s
        ON CONFLICT (id) DO UPDATE SET
            title = EXCLUDED.title,
            price = EXCLUDED.price,
            category = EXCLUDED.category,
            description = EXCLUDED.description,
            image_url = EXCLUDED.image_url,
            rating_rate = EXCLUDED.rating_rate,
            rating_count = EXCLUDED.rating_count,
            payload = EXCLUDED.payload,
            ingested_at = CURRENT_TIMESTAMP
    """,
    "carts": """
        INSERT INTO fakestore_carts (
            id, user_id, cart_date, products, payload
        ) VALUES %s
        ON CONFLICT (id) DO UPDATE SET
            user_id = EXCLUDED.user_id,
            cart_date = EXCLUDED.cart_date,
            products = EXCLUDED.products,
            payload = EXCLUDED.payload,
            ingested_at = CURRENT_TIMESTAMP
    """,
}


def _parse_datetime(value: str | None) -> datetime | None:
    """Converte a data ISO retornada pela API em datetime com fuso."""
    if not value:
        return None
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _connection_parameters() -> dict[str, Any]:
    """Obtém os parâmetros do PostgreSQL Calango pelas variáveis de ambiente.

    A conexão é independente do PostgreSQL de metadados do Airflow. As mesmas
    variáveis são disponibilizadas ao scheduler e aos workers pelo Compose.
    """
    password = os.getenv("CALANGO_POSTGRES_PASSWORD")
    user = os.getenv("CALANGO_POSTGRES_USER")

    if not password or not user:
        raise RuntimeError(
            "Defina CALANGO_POSTGRES_USER e CALANGO_POSTGRES_PASSWORD "
            "no ambiente do scheduler e dos workers."
        )

    return {
        "host": os.getenv("CALANGO_POSTGRES_HOST", "calango-postgres"),
        "port": int(os.getenv("CALANGO_POSTGRES_PORT", "5432")),
        "dbname": os.getenv("CALANGO_POSTGRES_DB", "calango_api"),
        "user": user,
        "password": password,
        "connect_timeout": 10,
    }


def _normalize(resource: str, record: dict[str, Any]) -> tuple[Any, ...]:
    """Normaliza os campos principais e preserva o JSON original."""
    if resource == "users":
        address = record.get("address") or {}
        name = record.get("name") or {}
        return (
            record["id"],
            record.get("email") or "",
            record.get("username") or "",
            name.get("firstname"),
            name.get("lastname"),
            record.get("phone"),
            address.get("city"),
            address.get("zipcode"),
            Json(record),
        )

    if resource == "products":
        rating = record.get("rating") or {}
        return (
            record["id"],
            record.get("title") or f"Produto {record['id']}",
            record.get("price") or 0,
            record.get("category"),
            record.get("description"),
            record.get("image"),
            rating.get("rate"),
            rating.get("count"),
            Json(record),
        )

    products = record.get("products") or []
    return (
        record["id"],
        record["userId"],
        _parse_datetime(record.get("date")),
        Json(products),
        Json(record),
    )


def _fetch_and_persist(resource: str) -> dict[str, Any]:
    """Consulta um endpoint e faz upsert dos registros no PostgreSQL Calango."""
    if resource not in UPSERTS:
        raise ValueError(f"Recurso não suportado: {resource}")

    url = f"{API_BASE_URL}/{resource}"
    logger.info("Consultando FakeStore API: %s", url)

    response = requests.get(url, timeout=REQUEST_TIMEOUT)
    response.raise_for_status()
    records = response.json()

    if not isinstance(records, list) or not all(
        isinstance(record, dict) for record in records
    ):
        raise ValueError(
            f"A resposta do endpoint '{resource}' não é uma lista de objetos."
        )

    rows = [_normalize(resource, record) for record in records]

    if rows:
        connection = psycopg2.connect(**_connection_parameters())
        try:
            with connection:
                with connection.cursor() as cursor:
                    execute_values(cursor, UPSERTS[resource], rows, page_size=500)
        finally:
            connection.close()

    logger.info(
        "Recurso '%s': %d registros persistidos em calango_api.",
        resource,
        len(rows),
    )

    # XCom contém somente metadados pequenos, nunca o payload completo.
    return {"resource": resource, "records": len(rows)}


@dag(
    dag_id="calango_fakestore_ingestion",
    description=(
        "Coleta usuários, produtos e carrinhos em paralelo e persiste "
        "os dados no PostgreSQL do Calango."
    ),
    schedule="@hourly",
    start_date=pendulum.datetime(2025, 1, 1, tz="America/Sao_Paulo"),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=3,
    tags=["calango", "fakestore", "ingestao", "marketplace"],
)
def calango_fakestore_ingestion() -> None:
    """Executa as três capturas independentes em paralelo."""

    @task(retries=2)
    def capturar_usuarios() -> dict[str, Any]:
        """Coleta e persiste os usuários."""
        return _fetch_and_persist("users")

    @task(retries=2)
    def capturar_produtos() -> dict[str, Any]:
        """Coleta e persiste os produtos."""
        return _fetch_and_persist("products")

    @task(retries=2)
    def capturar_carrinhos() -> dict[str, Any]:
        """Coleta e persiste os carrinhos."""
        return _fetch_and_persist("carts")

    # Chamadas independentes: o Airflow agenda as três tasks em paralelo.
    capturar_usuarios()
    capturar_produtos()
    capturar_carrinhos()

    # Os retornos pequenos ficam disponíveis automaticamente via XCom.
    # Não há dependências entre as três chamadas: elas executam em paralelo.


calango_fakestore_ingestion()
