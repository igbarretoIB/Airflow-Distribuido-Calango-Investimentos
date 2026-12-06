"""Gera o relatório de cobertura de testes e abre o HTML no navegador."""

import logging
import subprocess
import sys
import webbrowser
from pathlib import Path

# Diretório raiz do projeto.
PROJECT_ROOT = Path(__file__).resolve().parents[1]

# Caminho do relatório HTML.
REPORT_PATH = PROJECT_ROOT / "htmlcov" / "index.html"

# Configuração do logger.
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

logger = logging.getLogger(__name__)


def generate_coverage() -> int:
    """Executa os testes e gera os relatórios de cobertura.

    Returns:
        Código de saída do pytest. Zero indica sucesso.
    """
    command = [
        sys.executable,
        "-m",
        "pytest",
        "tests",
        "--cov",
        "--cov-report=term-missing",
        "--cov-report=html:htmlcov",
    ]

    logger.info("Iniciando testes e geração do relatório de cobertura...")

    result = subprocess.run(
        command,
        cwd=PROJECT_ROOT,
        check=False,
    )

    if not REPORT_PATH.exists():
        logger.error("Relatório HTML não encontrado: %s", REPORT_PATH)
        return result.returncode or 1

    logger.info("Relatório HTML gerado: %s", REPORT_PATH)

    # Abre o relatório no navegador padrão.
    opened = webbrowser.open_new_tab(REPORT_PATH.as_uri())

    if opened:
        logger.info("Relatório aberto no navegador padrão.")
    else:
        logger.warning(
            "Não foi possível abrir o navegador automaticamente. Acesse: %s",
            REPORT_PATH,
        )

    return result.returncode


if __name__ == "__main__":
    sys.exit(generate_coverage())
