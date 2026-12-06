"""Serve MkDocs and open the Guess Game documentation in a browser.

The module starts MkDocs, waits for the local HTTP server to become
available and opens the site with Playwright.
"""

# ============================================================
# 1. IMPORTAÇÕES
# ============================================================

# Habilita recursos de anotação de tipos com comportamento compatível
# com versões mais recentes do Python.
from __future__ import annotations

# Biblioteca utilizada para construir interfaces de linha de comando.
# Permite definir argumentos, parâmetros, valores padrão e descrições.
import argparse

# Permite localizar executáveis disponíveis no PATH do sistema.
# Será utilizada para encontrar o comando mkdocs instalado no ambiente.
import shutil

# Permite executar processos externos a partir do Python.
# Neste código, será utilizada para iniciar e encerrar o servidor MkDocs.
import subprocess

# Disponibiliza funcionalidades relacionadas ao interpretador Python.
# sys.stderr será utilizado para apresentar mensagens de erro.
# sys.exit será utilizado indiretamente por meio de SystemExit.
import sys
import tempfile

# Permite controlar intervalos de tempo e medir o tempo decorrido.
# É utilizado para aguardar o servidor e controlar o timeout.
import time

# Disponibiliza classes e exceções relacionadas a requisições HTTP.
# URLError permite capturar falhas de conexão durante a verificação do servidor.
import urllib.error

# Permite realizar requisições HTTP utilizando os recursos da biblioteca padrão.
# Será utilizado para verificar se o servidor MkDocs está respondendo.
import urllib.request

# Disponibiliza recursos para trabalhar com caminhos e arquivos.
# Path será utilizado para localizar o diretório da documentação
# e o arquivo de configuração mkdocs.yml.
from pathlib import Path

# ============================================================
# 2. AGUARDAR O SERVIDOR MKDOCS
# ============================================================


def aguardar_servidor(url: str, timeout: float = 30.0) -> None:
    """Wait until the documentation HTTP server responds.

    Args:
        url: Complete URL to test.
        timeout: Maximum number of seconds to wait.

    Raises:
        TimeoutError: If the server does not respond in time.
    """
    # Calcula o instante limite para aguardar a inicialização do servidor.
    #
    # time.monotonic() retorna um relógio monotônico, adequado para medir
    # intervalos de tempo porque não sofre alterações quando o relógio
    # do sistema é ajustado.
    #
    # O timeout padrão é de 30 segundos.
    deadline = time.monotonic() + timeout

    # Continua tentando acessar o servidor enquanto o tempo atual
    # for inferior ao instante limite definido anteriormente.
    while time.monotonic() < deadline:
        # Tenta realizar uma requisição HTTP para a URL informada.
        try:
            # urlopen() abre a conexão HTTP.
            # timeout=2 define o tempo máximo de espera para essa tentativa.
            #
            # O uso de with garante que a resposta HTTP seja encerrada
            # corretamente após a verificação.
            with urllib.request.urlopen(url, timeout=2) as response:
                # Verifica o código HTTP retornado pelo servidor.
                #
                # Códigos inferiores a 500 indicam que o servidor respondeu
                # sem apresentar um erro interno de servidor.
                #
                # Assim que essa condição é atendida, a função termina.
                if response.status < 500:
                    return

        # Captura erros de conexão e timeout durante a requisição.
        except (urllib.error.URLError, TimeoutError):
            # Aguarda 0,25 segundo antes de realizar uma nova tentativa.
            # Isso evita executar requisições continuamente sem intervalo.
            time.sleep(0.25)

    # Se o tempo limite for atingido sem uma resposta considerada válida,
    # gera uma exceção TimeoutError.
    #
    # Essa exceção será tratada posteriormente pela função main().
    raise TimeoutError(f"O servidor de documentação não iniciou em {timeout} segundos.")


# ============================================================
# 3. ABRIR A DOCUMENTAÇÃO UTILIZANDO PLAYWRIGHT
# ============================================================


def abrir_com_playwright(url: str, headless: bool) -> None:
    """Open the documentation with Playwright.

    Args:
        url: Complete URL of the documentation.
        headless: Whether Chromium should run without a visible window.

    Raises:
        RuntimeError: If Playwright or the Chromium browser is unavailable.
    """
    # Tenta importar os recursos necessários do Playwright.
    #
    # sync_playwright disponibiliza a API síncrona do Playwright.
    # Error representa a exceção utilizada para tratar problemas
    # durante a execução do navegador.
    #
    # A importação é realizada dentro da função, e não no início do módulo.
    # Dessa forma, o Playwright só precisa estar disponível quando
    # essa função realmente for executada.
    try:
        from playwright.sync_api import Error, sync_playwright

    # Caso o pacote Playwright não esteja instalado no ambiente,
    # Python gera ImportError.
    except ImportError as exc:
        # Converte o erro original em uma mensagem mais clara para o usuário.
        #
        # RuntimeError será capturado posteriormente pela função main().
        # O "from exc" preserva a exceção original como causa do erro.
        raise RuntimeError(
            "Playwright não está instalado. Execute: "
            "python -m pip install -r docs/docs-requirements.txt"
        ) from exc

    # Inicia o processo de abertura do navegador.
    try:
        # Inicializa o Playwright utilizando seu gerenciador de contexto.
        # Ao sair do bloco with, os recursos do Playwright são encerrados.
        with sync_playwright() as playwright:
            # Inicializa o navegador Chromium.
            #
            # headless=headless determina o modo de execução:
            # - True: navegador executado sem janela visível.
            # - False: navegador executado com janela visível.
            browser = playwright.chromium.launch(headless=headless)

            # Cria uma nova página dentro do navegador.
            # Uma página representa uma aba do navegador.
            page = browser.new_page()

            # Navega até a URL da documentação.
            #
            # wait_until="domcontentloaded" determina que a navegação
            # pode prosseguir quando o documento HTML principal tiver sido
            # carregado e processado.
            #
            # timeout=30_000 define o limite de 30.000 milissegundos,
            # equivalente a 30 segundos, para a navegação.
            page.goto(url, wait_until="domcontentloaded", timeout=30_000)

            # Informa no terminal que a documentação foi aberta.
            print(f"Documentação aberta no Playwright: {url}")

            # Verifica se o navegador está sendo executado com interface.
            # Quando headless=False, mantém a página aberta.
            if not headless:
                # Orienta o usuário a utilizar Ctrl+C no terminal
                # para encerrar o processo e fechar a documentação.
                print("Pressione Ctrl+C nesta janela para encerrar o servidor.")

                # Mantém a página aberta durante um período prolongado.
                #
                # O valor 86_400_000 representa milissegundos:
                # 86.400.000 ms = 24 horas.
                #
                # Isso impede que o navegador seja encerrado imediatamente
                # após abrir a documentação.
                page.wait_for_timeout(86_400_000)

            # Fecha o navegador Chromium.
            # Essa instrução é alcançada após o término da espera
            # ou quando a execução segue normalmente.
            browser.close()

    # Captura erros específicos do Playwright durante a inicialização
    # do Chromium ou a navegação.
    except Error as exc:
        # Converte o erro do Playwright em uma mensagem mais amigável.
        #
        # O problema pode ocorrer, por exemplo, quando o pacote Playwright
        # está instalado, mas o navegador Chromium ainda não foi baixado.
        #
        # O comando informado instala o navegador necessário.
        raise RuntimeError(
            "Chromium do Playwright não está instalado. "
            "Execute: python -m playwright install chromium"
        ) from exc


# ============================================================
# 4. FUNÇÃO PRINCIPAL DA APLICAÇÃO
# ============================================================


def main() -> int:
    """Start MkDocs and open the documentation with Playwright.

    Returns:
        int: Exit code compatible with ``sys.exit``.
    """
    # Cria o interpretador de argumentos da linha de comando.
    #
    # argparse permite que o usuário configure o comportamento do script
    # sem precisar alterar diretamente o código Python.
    parser = argparse.ArgumentParser(
        description="Inicia a documentação local do Guess Game."
    )

    # --------------------------------------------------------
    # 4.1. CONFIGURAÇÃO DOS ARGUMENTOS
    # --------------------------------------------------------

    # Define o argumento --host.
    #
    # Esse parâmetro determina o endereço de rede no qual o servidor
    # MkDocs será disponibilizado.
    #
    # O valor padrão é 127.0.0.1, que representa o endereço local
    # da própria máquina.
    parser.add_argument("--host", default="127.0.0.1", help="Host do servidor.")

    # Define o argumento --port.
    #
    # type=int determina que o valor recebido será convertido para inteiro.
    # O padrão é 8000.
    #
    # Assim, o endereço padrão da documentação será:
    # http://127.0.0.1:8000/
    parser.add_argument("--port", type=int, default=8000, help="Porta do servidor.")

    # Define o argumento --headless.
    #
    # action="store_true" significa que:
    # - Se o argumento for informado, seu valor será True.
    # - Se não for informado, seu valor será False.
    #
    # Quando utilizado, o Chromium será iniciado sem uma janela visível.
    parser.add_argument(
        "--headless",
        action="store_true",
        help="Abre o Chromium em modo headless.",
    )

    # Interpreta os argumentos recebidos pelo script.
    #
    # Os valores ficam disponíveis como atributos de args.
    # Exemplo:
    # args.host
    # args.port
    # args.headless
    args = parser.parse_args()

    # --------------------------------------------------------
    # 4.2. DEFINIÇÃO DOS CAMINHOS E ENDEREÇOS
    # --------------------------------------------------------

    # docs_dir aponta para a pasta que contém este script e mkdocs.yml.
    docs_dir = Path(__file__).resolve().parent

    # A raiz do projeto contém docker-compose.yml, guess/, repository/
    # e a pasta docs/. O build Docker copia mkdocs.yml para essa raiz
    # antes de executar o MkDocs.
    project_root = docs_dir.parent

    # Monta a URL local da documentação.
    url = f"http://{args.host}:{args.port}/"

    # Localiza o executável MkDocs no PATH.
    mkdocs = shutil.which("mkdocs")

    if mkdocs is None:
        print(
            "Erro: MkDocs não foi encontrado. Instale as dependências com: "
            "python -m pip install -r docs/docs-requirements.txt",
            file=sys.stderr,
        )
        return 1

    # Confirma que o arquivo de configuração esperado existe.
    source_config = docs_dir / "mkdocs.yml"

    if not source_config.is_file():
        print(
            f"Erro: arquivo de configuração não encontrado: {source_config}",
            file=sys.stderr,
        )
        return 1

    # O arquivo original está em docs/mkdocs.yml. Como docs_dir: docs
    # deve apontar para a pasta docs/ da raiz do projeto, criamos uma
    # cópia temporária da configuração na raiz. Assim, os caminhos
    # relativos ficam iguais aos utilizados pelo docs/Dockerfile.
    temporary_config = None
    server = None
    exit_code = 0

    try:
        with tempfile.NamedTemporaryFile(
            mode="wb",
            prefix=".mkdocs-serve-",
            suffix=".yml",
            dir=project_root,
            delete=False,
        ) as config_file:
            config_file.write(source_config.read_bytes())
            temporary_config = Path(config_file.name)

        # O comando é equivalente a:
        #
        # mkdocs serve
        #   --config-file <configuração temporária na raiz>
        #   --dev-addr <host>:<porta>
        command = [
            mkdocs,
            "serve",
            "--config-file",
            str(temporary_config),
            "--dev-addr",
            f"{args.host}:{args.port}",
        ]

        print("Iniciando o servidor local do MkDocs:")
        print(" ".join(command))

        # Executa o MkDocs a partir da raiz, para que docs_dir: docs
        # corresponda ao diretório docs/ do repositório.
        server = subprocess.Popen(
            command,
            cwd=project_root,
        )

        try:
            # Aguarda o servidor HTTP ficar disponível.
            aguardar_servidor(url)

            # Abre a documentação no Chromium.
            abrir_com_playwright(url, args.headless)

        except (TimeoutError, RuntimeError) as exc:
            print(f"Erro: {exc}", file=sys.stderr)
            exit_code = 1

        except KeyboardInterrupt:
            print("\nEncerrando servidor de documentação.")

    finally:
        # Encerra o processo do MkDocs mesmo quando ocorre uma falha.
        if server is not None and server.poll() is None:
            server.terminate()

            try:
                server.wait(timeout=10)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait(timeout=10)

        # Remove a configuração temporária criada para o servidor local.
        if temporary_config is not None:
            temporary_config.unlink(missing_ok=True)

    return exit_code


# ============================================================
# 5. PONTO DE ENTRADA DO SCRIPT
# ============================================================

# Verifica se o arquivo está sendo executado diretamente
# e não importado como módulo por outro código Python.
if __name__ == "__main__":
    # Executa a função principal e encerra o interpretador
    # utilizando o código de retorno produzido por main().
    #
    # SystemExit permite que o código retornado por main()
    # seja interpretado como código de saída do processo:
    # - 0: execução concluída com sucesso.
    # - 1: execução encerrada com erro.
    raise SystemExit(main())
