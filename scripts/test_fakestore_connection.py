"""Valida a comunicação real com os recursos da FakeStore API."""

import logging
import sys
from pathlib import Path

# Identifica a raiz do projeto.
PROJECT_ROOT = Path(__file__).resolve().parents[1]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

logger = logging.getLogger(__name__)


def configurar_caminho_projeto() -> None:
    """Adiciona a raiz do projeto ao caminho de importação do Python."""
    project_root = str(PROJECT_ROOT)

    if project_root not in sys.path:
        sys.path.insert(0, project_root)


def test_fakestore_connection() -> int:
    """Consulta os três recursos da FakeStore API.

    Returns:
        0 se todas as consultas forem bem-sucedidas; 1 em caso de erro.
    """
    configurar_caminho_projeto()

    from src.api.fakestore_client import (
        FakeStoreAPIError,
        FakeStoreClient,
    )

    try:
        with FakeStoreClient() as client:
            resources = {
                "Usuários": client.get_users(),
                "Produtos": client.get_products(),
                "Carrinhos": client.get_carts(),
            }

            logger.info("Conexão com a FakeStore API validada.")

            for resource, records in resources.items():
                logger.info(
                    "%s: %d registros recebidos.",
                    resource,
                    len(records),
                )

                if not records:
                    logger.warning(
                        "O recurso '%s' retornou uma lista vazia.",
                        resource,
                    )

        return 0

    except FakeStoreAPIError:
        logger.exception("Falha durante a integração com a FakeStore API.")
        return 1


if __name__ == "__main__":
    sys.exit(test_fakestore_connection())
