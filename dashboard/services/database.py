"""ConexÃ£o somente leitura com o banco de metadados do Airflow."""

import os
from functools import lru_cache

from sqlalchemy import URL, create_engine, text
from sqlalchemy.engine import Engine


@lru_cache(maxsize=1)
def get_engine() -> Engine:
    """Cria e reutiliza o mecanismo de conexÃ£o com PostgreSQL."""
    password = os.getenv("DASH_DB_PASSWORD")

    if not password:
        raise RuntimeError("A variÃ¡vel DASH_DB_PASSWORD nÃ£o foi configurada.")

    database_url = URL.create(
        drivername="postgresql+psycopg2",
        username=os.getenv("DASH_DB_USER", "airflow_monitor"),
        password=password,
        host=os.getenv("DASH_DB_HOST", "airflow-postgres"),
        port=int(os.getenv("DASH_DB_PORT", "5432")),
        database=os.getenv("DASH_DB_NAME", "airflow"),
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


def fetch_all(query: str, params: dict | None = None) -> list[dict]:
    """Executa uma consulta e retorna todas as linhas como dicionÃ¡rios."""
    with get_engine().connect() as connection:
        result = connection.execute(text(query), params or {})
        return [dict(row) for row in result.mappings().all()]


def fetch_one(query: str, params: dict | None = None) -> dict | None:
    """Executa uma consulta e retorna uma linha ou None."""
    with get_engine().connect() as connection:
        result = connection.execute(text(query), params or {})
        row = result.mappings().first()
        return dict(row) if row else None


def test_connection() -> dict:
    """Verifica a conexÃ£o e confirma as restriÃ§Ãµes de leitura."""
    query = text(
        """
        SELECT
            current_user AS database_user,
            current_database() AS database_name,
            current_setting('transaction_read_only') AS read_only,
            current_setting('is_superuser') AS is_superuser
        """
    )

    with get_engine().connect() as connection:
        return dict(connection.execute(query).mappings().one())
