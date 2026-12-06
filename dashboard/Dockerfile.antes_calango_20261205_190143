# =============================================================================
# CONTAINER: DASHBOARD SHOPBRASIL
# TECNOLOGIAS: Python 3.11 + Plotly Dash + PostgreSQL
# =============================================================================
#
# OBJETIVO:
# Executar um dashboard interativo para visualizar as métricas de preço
# calculadas pela DAG do Apache Airflow.
#
# ACESSO:
#   Navegador: http://localhost:8050
#
# COMUNICAÇÃO:
#   PostgreSQL: postgres-lab:5432
#   O navegador acessa a porta publicada diretamente.
#
# PORTAS:
#   8050 → Porta do servidor Dash publicada no host.
#
# =============================================================================


# -----------------------------------------------------------------------------
# 1. IMAGEM BASE
# -----------------------------------------------------------------------------
# Imagem oficial do Python 3.11 em sua variante Slim.
# A variante reduzida diminui o tamanho da imagem final.
# -----------------------------------------------------------------------------

FROM python:3.11-slim


# -----------------------------------------------------------------------------
# 2. DIRETÓRIO DE TRABALHO
# -----------------------------------------------------------------------------
# Define /app como diretório de trabalho dentro do container.
# Os comandos relativos seguintes serão executados a partir desse diretório.
# -----------------------------------------------------------------------------

WORKDIR /app


# -----------------------------------------------------------------------------
# 3. CÓPIA DAS DEPENDÊNCIAS
# -----------------------------------------------------------------------------
# Copia primeiro o requirements.txt para aproveitar o cache de camadas Docker.
# Se somente app.py mudar, o Docker poderá reutilizar a camada de dependências.
# -----------------------------------------------------------------------------

COPY requirements.txt .


# -----------------------------------------------------------------------------
# 4. INSTALAÇÃO DAS DEPENDÊNCIAS
# -----------------------------------------------------------------------------
# dash: framework para construção da interface web.
# plotly: gráficos interativos.
# pandas: manipulação dos dados consultados.
# sqlalchemy: gerenciamento da conexão SQL.
# psycopg2-binary: driver PostgreSQL usado pelo SQLAlchemy.
#
# --no-cache-dir evita armazenar o cache do pip na imagem.
# -----------------------------------------------------------------------------

RUN pip install --no-cache-dir -r requirements.txt


# -----------------------------------------------------------------------------
# 5. CÓPIA DO CÓDIGO-FONTE
# -----------------------------------------------------------------------------
# Copia o código Python e os estilos globais do Dash para /app.
# A pasta assets/ é publicada automaticamente pelo Dash.
# -----------------------------------------------------------------------------

COPY app.py .
COPY assets ./assets


# -----------------------------------------------------------------------------
# 6. PORTA INTERNA
# -----------------------------------------------------------------------------
# Documenta a porta 8050 usada pelo servidor Dash.
# EXPOSE não publica a porta no host; o mapeamento é definido no Compose.
# -----------------------------------------------------------------------------

EXPOSE 8050


# -----------------------------------------------------------------------------
# 7. COMANDO DE INICIALIZAÇÃO
# -----------------------------------------------------------------------------
# Inicia o dashboard em 0.0.0.0 para aceitar conexões externas ao container.
# debug=False evita o modo de depuração no ambiente dockerizado.
# -----------------------------------------------------------------------------

CMD ["python", "app.py"]


# =============================================================================
# FIM DO DOCKERFILE
# =============================================================================
