# =============================================================================
# DASHBOARD CALANGO - MONITORAMENTO DA ARQUITETURA DISTRIBUIDA
# Python 3.11 + Plotly Dash + PostgreSQL + Redis + Celery
# =============================================================================

FROM python:3.11-slim

WORKDIR /app

# Instala as dependencias antes de copiar o codigo.
COPY requirements.txt ./requirements.txt

RUN pip install --no-cache-dir -r requirements.txt

# Preserva a estrutura do pacote Python dashboard.
COPY __init__.py ./dashboard/__init__.py
COPY app.py ./dashboard/app.py
COPY assets/ ./dashboard/assets/
COPY components/ ./dashboard/components/
COPY services/ ./dashboard/services/

# Porta HTTP do dashboard.
EXPOSE 8050

# Inicia o modulo como pacote Python.
CMD ["python", "-m", "dashboard.app"]
