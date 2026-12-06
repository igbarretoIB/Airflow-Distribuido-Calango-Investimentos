"""Verifica as tabelas e contagens persistidas no PostgreSQL Calango."""

from __future__ import annotations

import os
from pathlib import Path

import psycopg2
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_ROOT / ".env", override=False)


def main() -> int:
    """Conecta ao banco calango_api e apresenta contagens sem exibir segredos."""
    connection = psycopg2.connect(
        host=os.getenv("CALANGO_DB_HOST", "localhost"),
        port=int(os.getenv("CALANGO_DB_PORT", "5433")),
        dbname=os.getenv("CALANGO_POSTGRES_DB", "calango_api"),
        user=os.getenv("CALANGO_POSTGRES_USER", "calango_admin"),
        password=os.getenv("CALANGO_POSTGRES_PASSWORD"),
        connect_timeout=10,
    )

    try:
        with connection.cursor() as cursor:
            for table in (
                "fakestore_users",
                "fakestore_products",
                "fakestore_carts",
            ):
                cursor.execute(f"SELECT COUNT(*) FROM {table}")
                count = cursor.fetchone()[0]
                print(f"{table}: {count} registros")

            cursor.execute(
                """
                SELECT
                    current_database(),
                    current_user,
                    current_setting('transaction_read_only')
                """
            )
            database, user, read_only = cursor.fetchone()
            print(f"Banco: {database}")
            print(f"Usuário: {user}")
            print(f"Transação somente leitura: {read_only}")
    finally:
        connection.close()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
