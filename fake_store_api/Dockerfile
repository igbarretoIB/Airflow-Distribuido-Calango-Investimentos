# Usa a imagem enxuta do Python 3.11 para executar a Fake API.
FROM python:3.11-slim

# Define o diretório de trabalho da aplicação no container.
WORKDIR /app

# Instala o framework da API, o servidor ASGI e a biblioteca HTTP usada
# pela aplicação. --no-cache-dir evita guardar cache do pip na imagem.
RUN pip install --no-cache-dir fastapi uvicorn requests

# Copia o módulo da API para o diretório de trabalho.
COPY app.py .

# Inicia a aplicação FastAPI via Uvicorn, ouvindo dentro do container
# na porta 5000 e em todas as interfaces para permitir acesso pela rede Docker.
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "5000"]
