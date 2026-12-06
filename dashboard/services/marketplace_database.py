"""Acesso somente leitura ao PostgreSQL de dados do marketplace."""

import os
from functools import lru_cache

from sqlalchemy import URL, create_engine, text
from sqlalchemy.engine import Engine


@lru_cache(maxsize=1)
def get_marketplace_engine() -> Engine:
    """Cria o mecanismo de conexão com o banco calango_api."""
    password = os.getenv("MARKETPLACE_DB_PASSWORD")

    if not password:
        raise RuntimeError(
            "A variável MARKETPLACE_DB_PASSWORD não foi configurada."
        )

    database_url = URL.create(
        drivername="postgresql+psycopg2",
        username=os.getenv("MARKETPLACE_DB_USER", "calango_admin"),
        password=password,
        host=os.getenv("MARKETPLACE_DB_HOST", "calango-postgres"),
        port=int(os.getenv("MARKETPLACE_DB_PORT", "5432")),
        database=os.getenv("MARKETPLACE_DB_NAME", "calango_api"),
    )

    return create_engine(
        database_url,
        pool_pre_ping=True,
        pool_recycle=1800,
        pool_size=3,
        max_overflow=2,
        connect_args={
            "options": "-c default_transaction_read_only=on",
            "connect_timeout": 5,
        },
    )


def fetch_marketplace_all(
    query: str,
    params: dict | None = None,
) -> list[dict]:
    """Executa uma consulta somente leitura e retorna todas as linhas."""
    with get_marketplace_engine().connect() as connection:
        result = connection.execute(text(query), params or {})
        return [dict(row) for row in result.mappings().all()]


def fetch_marketplace_one(
    query: str,
    params: dict | None = None,
) -> dict | None:
    """Executa uma consulta somente leitura e retorna uma linha."""
    with get_marketplace_engine().connect() as connection:
        result = connection.execute(text(query), params or {})
        row = result.mappings().first()
        return dict(row) if row else None


def test_marketplace_connection() -> dict:
    """Retorna informações não sensíveis da conexão do marketplace."""
    query = text(
        """
        SELECT
            current_database() AS database_name,
            current_user AS database_user,
            current_setting('transaction_read_only') AS read_only
        """
    )

    with get_marketplace_engine().connect() as connection:
        return dict(connection.execute(query).mappings().one())
