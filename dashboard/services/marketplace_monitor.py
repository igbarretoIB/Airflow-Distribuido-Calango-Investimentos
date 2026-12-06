"""Consultas do marketplace armazenado no PostgreSQL Calango."""

import pandas as pd

from dashboard.services.marketplace_database import (
    fetch_marketplace_all,
    fetch_marketplace_one,
)


def carregar_marketplace_resumo() -> dict:
    """Retorna os principais indicadores dos dados coletados."""
    query = """
        SELECT
            (SELECT COUNT(*) FROM fakestore_users) AS total_usuarios,
            (SELECT COUNT(*) FROM fakestore_products) AS total_produtos,
            (SELECT COUNT(*) FROM fakestore_carts) AS total_carrinhos,
            (
                SELECT COALESCE(
                    SUM((item->>'quantity')::integer),
                    0
                )
                FROM fakestore_carts AS cart
                CROSS JOIN LATERAL jsonb_array_elements(cart.products) AS elements(item)
            ) AS unidades_em_carrinhos,
            GREATEST(
                (SELECT MAX(ingested_at) FROM fakestore_users),
                (SELECT MAX(ingested_at) FROM fakestore_products),
                (SELECT MAX(ingested_at) FROM fakestore_carts)
            ) AS ultima_ingestao
    """
    return fetch_marketplace_one(query) or {}


def carregar_marketplace_usuarios(limite: int = 50) -> pd.DataFrame:
    """Lista os usuários mais recentes."""
    query = """
        SELECT
            id,
            username,
            email,
            first_name,
            last_name,
            city,
            zipcode
        FROM fakestore_users
        ORDER BY id
        LIMIT :limite
    """
    return pd.DataFrame(fetch_marketplace_all(query, {"limite": limite}))


def carregar_marketplace_produtos(limite: int = 50) -> pd.DataFrame:
    """Lista os produtos e seus indicadores de avaliação."""
    query = """
        SELECT
            id,
            title,
            category,
            price,
            rating_rate,
            rating_count,
            ingested_at
        FROM fakestore_products
        ORDER BY id
        LIMIT :limite
    """
    return pd.DataFrame(fetch_marketplace_all(query, {"limite": limite}))


def carregar_marketplace_carrinhos(limite: int = 50) -> pd.DataFrame:
    """Lista carrinhos e calcula a quantidade total de unidades."""
    query = """
        SELECT
            cart.id,
            cart.user_id,
            cart.cart_date,
            jsonb_array_length(cart.products) AS tipos_produtos,
            COALESCE(
                (
                    SELECT SUM((item->>'quantity')::integer)
                    FROM jsonb_array_elements(cart.products) AS elements(item)
                ),
                0
            ) AS total_unidades,
            cart.ingested_at
        FROM fakestore_carts AS cart
        ORDER BY cart.cart_date DESC NULLS LAST, cart.id
        LIMIT :limite
    """
    return pd.DataFrame(fetch_marketplace_all(query, {"limite": limite}))


def carregar_marketplace_categorias() -> pd.DataFrame:
    """Agrupa produtos por categoria para visualização."""
    query = """
        SELECT
            COALESCE(category, 'Sem categoria') AS categoria,
            COUNT(*) AS quantidade,
            ROUND(AVG(price), 2) AS preco_medio
        FROM fakestore_products
        GROUP BY COALESCE(category, 'Sem categoria')
        ORDER BY quantidade DESC, categoria
    """
    return pd.DataFrame(fetch_marketplace_all(query))
