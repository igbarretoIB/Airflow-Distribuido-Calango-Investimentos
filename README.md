# Calango Investimentos — Airflow Distribuído

Guia do usuário para preparar, iniciar, validar e testar o ambiente Airflow
distribuído com CeleryExecutor. Os comandos deste guia são para **PowerShell** e
devem ser executados na raiz do repositório.

> **Segurança:** não publique nem compartilhe o arquivo `.env`. Ele contém
> senhas e chaves usadas pelos containers.

## 1. O que é o projeto

O projeto implementa um pipeline de dados que consulta a [FakeStore API](https://fakestoreapi.com/docs)
e persiste usuários, produtos e carrinhos no PostgreSQL da aplicação. As três
capturas são tasks independentes da DAG `calango_fakestore_ingestion` e podem
ser executadas em paralelo.

O Apache Airflow usa **CeleryExecutor** para distribuir as tasks. Redis funciona
como broker; o PostgreSQL de metadados guarda estados e execuções do Airflow; um
segundo PostgreSQL guarda os dados coletados. Flower permite observar os
workers Celery.

O autoscaler monitora a fila Redis, as tasks ativas e reservadas no Celery e os
containers Docker. Ele pode ajustar automaticamente a quantidade de workers
entre **1 e 5**. Antes de remover um worker, interrompe o recebimento de novas
tasks e aguarda a drenagem segura das tasks em execução.

### Componentes principais

| Componente | Localização / endereço | Finalidade |
|---|---|---|
| Compose central | `airflow-scheduler/docker-compose-scheduler.yaml` | Airflow, Redis, Flower e bancos PostgreSQL |
| Compose de workers | `airflow-workers/docker-compose-workers-dynamic.yaml` | Réplicas escaláveis do Celery Worker |
| DAG de ingestão | `airflow-scheduler/dags/calango_fakestore_ingestion.py` | Captura e persiste os três recursos |
| DAG de carga | `airflow-scheduler/dags/calango_autoscaling_simulation.py` | Simula concorrência com tasks de 20 segundos |
| Autoscaler | `autoscaling/` | Monitora demanda e escala os workers |
| Testes | `tests/api/`, `tests/scaling/` | Testes automatizados do cliente API e do autoscaler |
| Airflow UI | <http://localhost:8080> | DAGs, execuções, Graph e logs |
| Flower | <http://localhost:5555> | Workers Celery e tasks ativas |

Para a arquitetura, códigos comentados e evidências da atividade, consulte o
[relatório completo](<Relatorio atividade2.md>) e o [PDF](<Relatorio atividade2.pdf>).

## 2. Pré-requisitos

- Docker Desktop em execução (no Windows, com suporte ao WSL 2 habilitado).
- Docker Compose v2.
- Python 3.11 ou superior e `uv`.
- Acesso à internet para baixar imagens/dependências e consultar a FakeStore API.
- PowerShell aberto na pasta raiz do projeto.

Confirme Docker e Compose:

```powershell
docker --version
docker compose version
docker info
```

Confirme o Python e o `uv`:

```powershell
python --version
uv --version
```

## 3. Preparar a configuração local

Copie o exemplo de configuração. O `.env` real é ignorado pelo Git:

```powershell
Copy-Item .env.example .env
```

Edite `.env` e substitua os valores de exemplo, principalmente as senhas e
chaves `CHANGE_ME_*`. Gere chaves para uma instalação nova com:

```powershell
# Gera uma chave Fernet válida e uma chave aleatória para o Webserver.
# Copie os resultados para as variáveis correspondentes no arquivo .env.
uv run python -c "import base64,secrets; print('AIRFLOW__CORE__FERNET_KEY=' + base64.urlsafe_b64encode(secrets.token_bytes(32)).decode()); print('AIRFLOW__WEBSERVER__SECRET_KEY=' + secrets.token_urlsafe(32))"
```

Use a mesma chave Fernet e a mesma chave do Webserver em todos os componentes
Airflow. Depois que o banco de metadados tiver dados, não gere uma nova chave
Fernet: ela é necessária para ler conexões e variáveis criptografadas.

Instale as dependências locais para executar testes e o controlador:

```powershell
# Inclui pytest/Ruff e as dependências do autoscaler.
uv sync --inexact --group dev --group autoscaling --group pdf
```

Valide a interpolação dos dois arquivos Compose antes de iniciar os containers:

```powershell
docker compose --env-file .env -f airflow-scheduler/docker-compose-scheduler.yaml config --quiet
docker compose --env-file .env -f airflow-workers/docker-compose-workers-dynamic.yaml config --quiet
```

Se um comando reportar variável obrigatória ausente, corrija `.env` conforme
`.env.example` e repita a validação. Não inclua senhas reais em comandos
copiados para tickets, capturas de tela ou relatórios.

## 4. Iniciar o ambiente

### 4.1. Serviços centrais

```powershell
# Inicia Airflow, Redis, Flower e os bancos sem bloquear o terminal.
docker compose --env-file .env -f airflow-scheduler/docker-compose-scheduler.yaml up -d

# Confere os serviços definidos no Compose central.
docker compose --env-file .env -f airflow-scheduler/docker-compose-scheduler.yaml ps
```

### 4.2. Três workers iniciais

```powershell
# Cria três réplicas do serviço Celery Worker.
docker compose --env-file .env -f airflow-workers/docker-compose-workers-dynamic.yaml up -d --scale airflow-worker=3

# Confere o estado e os healthchecks das réplicas.
docker compose --env-file .env -f airflow-workers/docker-compose-workers-dynamic.yaml ps
```

Os arquivos Compose são separados para que os workers possam ser escalados sem
reiniciar Scheduler, Webserver, Redis ou bancos.

## 5. Verificar a saúde do ambiente

Execute estas verificações depois que os containers estiverem prontos:

```powershell
# Lista os containers ativos e seus estados.
docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"

# Health endpoint do Airflow; espera-se HTTP 200 e estados saudáveis.
Invoke-WebRequest -UseBasicParsing http://localhost:8080/health |
    Select-Object StatusCode, Content

# Conectividade com o PostgreSQL de metadados.
docker exec airflow-scheduler airflow db check

# Conectividade com o broker Redis.
docker exec airflow-redis redis-cli -n 0 ping

# Workers Celery registrados no broker.
$celeryApp = "airflow.providers.celery.executors.celery_executor.app"
docker exec airflow-scheduler celery --app $celeryApp inspect ping --timeout=10

# Tasks em execução e tasks reservadas pelos workers.
docker exec airflow-scheduler celery --app $celeryApp inspect active --timeout=10
docker exec airflow-scheduler celery --app $celeryApp inspect reserved --timeout=10

# DAGs carregadas pelo Scheduler.
docker exec airflow-scheduler airflow dags list
```

Resultados esperados: health HTTP `200`, `PONG` do Redis e um `pong` para cada
worker online. Uma fila vazia ou listas `active`/`reserved` vazias são normais
quando não há execução em andamento.

Abra <http://localhost:8080> para a interface Airflow e
<http://localhost:5555> para Flower. Use as credenciais configuradas no `.env`.

## 6. Executar e validar a ingestão

### 6.1. Despausar e disparar a DAG

As DAGs podem iniciar pausadas. Despause a DAG de ingestão e crie uma execução
manual:

```powershell
docker exec airflow-scheduler airflow dags unpause calango_fakestore_ingestion
docker exec airflow-scheduler airflow dags trigger calango_fakestore_ingestion
```

Na UI do Airflow, abra `calango_fakestore_ingestion` e confira o **Graph**. As
tasks `capturar_usuarios`, `capturar_produtos` e `capturar_carrinhos` não
dependem umas das outras; o Airflow pode executá-las em paralelo.

Consulte o resultado pela CLI:

```powershell
docker exec airflow-scheduler airflow dags list-runs `
    -d calango_fakestore_ingestion --output table
```

### 6.2. Confirmar que os dados foram persistidos

O PostgreSQL da aplicação é distinto do banco de metadados do Airflow. Consulte
as contagens nas tabelas de destino:

```powershell
# Lê do .env apenas o usuário e o nome do banco; não imprime a senha.
$dbUser = (Get-Content .env | Where-Object { $_ -match '^CALANGO_POSTGRES_USER=' } |
    Select-Object -First 1).Split('=', 2)[1]
$dbName = (Get-Content .env | Where-Object { $_ -match '^CALANGO_POSTGRES_DB=' } |
    Select-Object -First 1).Split('=', 2)[1]

docker exec calango-postgres psql -U $dbUser -d $dbName -c `
    "SELECT 'users' AS resource, count(*) AS records FROM fakestore_users
     UNION ALL SELECT 'products', count(*) FROM fakestore_products
     UNION ALL SELECT 'carts', count(*) FROM fakestore_carts;"
```

Na execução registrada no relatório, os resultados foram 10 usuários, 20
produtos e 7 carrinhos. Como os dados vêm de uma API externa, as quantidades
podem mudar. Tabelas vazias ou ausentes podem indicar que a DAG ainda não
terminou ou falhou; confira o estado e os logs da execução.

### 6.3. Testar a FakeStore API diretamente

Este comando consulta os três endpoints reais e não grava dados no PostgreSQL:

```powershell
uv run python scripts/test_fakestore_connection.py
```

O teste exige acesso à internet. Se falhar, confira a conectividade externa e
repita depois; a suíte automatizada da seção 8 usa testes isolados e não depende
da disponibilidade momentânea do serviço externo.

## 7. Testar o escalonamento de workers

### 7.1. Escala manual para cinco e depois dois

Use esta etapa apenas como teste manual, com o autoscaler parado e sem tasks
ativas ou reservadas. A redução manual pelo Compose não faz a drenagem segura
implementada pelo controlador.

```powershell
# Aumenta para cinco workers sem recriar os containers que já existem.
docker compose --env-file .env -f airflow-workers/docker-compose-workers-dynamic.yaml up -d --no-recreate --scale airflow-worker=5
docker compose --env-file .env -f airflow-workers/docker-compose-workers-dynamic.yaml ps

# Reduz para dois apenas depois de confirmar active/reserved vazios.
docker compose --env-file .env -f airflow-workers/docker-compose-workers-dynamic.yaml up -d --scale airflow-worker=2
docker compose --env-file .env -f airflow-workers/docker-compose-workers-dynamic.yaml ps
```

Não execute a escala manual simultaneamente com o autoscaler. Antes de reduzir,
verifique:

```powershell
$celeryApp = "airflow.providers.celery.executors.celery_executor.app"
docker exec airflow-scheduler celery --app $celeryApp inspect active --timeout=10
docker exec airflow-scheduler celery --app $celeryApp inspect reserved --timeout=10
```

### 7.2. Simular o pico e testar o autoscaler

Despause a DAG de simulação. Em um primeiro terminal, inicie o controlador:

```powershell
docker exec airflow-scheduler airflow dags unpause calango_autoscaling_simulation

# Mantém o controlador ativo e registra decisões de escala neste terminal.
uv run python -m autoscaling.controller
```

Em um segundo terminal, dispare cinco execuções com identificadores únicos.
Cada execução cria três tasks independentes que simulam 20 segundos de trabalho:

```powershell
$base = [DateTime]::UtcNow
for ($i = 1; $i -le 5; $i++) {
    $runId = "readme_peak_$($base.ToString('yyyyMMddTHHmmssZ'))_$($i.ToString('00'))"
    $execDate = $base.AddSeconds($i).ToString('yyyy-MM-ddTHH:mm:ssZ')

    docker exec airflow-scheduler airflow dags trigger `
        --exec-date $execDate --run-id $runId --output json `
        calango_autoscaling_simulation
}
```

Observe o terminal do controlador, `docker ps` e Flower. Com demanda suficiente,
a fila Redis deve provocar aumento gradual até o limite configurado. Depois que
a fila e as tasks ficarem ociosas pelo período de estabilização, o controlador
drena e remove workers um a um, respeitando o mínimo de 1. Não encerre o
controlador enquanto ele estiver concluindo uma operação de escala.

Ao terminar, pressione `Ctrl+C` no terminal do controlador. Confirme o estado
final:

```powershell
docker ps --filter "label=com.docker.compose.service=airflow-worker"
docker exec airflow-redis redis-cli -n 0 llen default
$celeryApp = "airflow.providers.celery.executors.celery_executor.app"
docker exec airflow-scheduler celery --app $celeryApp inspect ping --timeout=10
docker exec airflow-scheduler celery --app $celeryApp inspect active --timeout=10
docker exec airflow-scheduler celery --app $celeryApp inspect reserved --timeout=10
```

O relatório registra a simulação de cinco execuções, o trabalho distribuído
entre workers e uma redução automática concluída de cinco para um worker.

## 8. Testes automatizados e verificações de código

Execute a suíte local a partir da raiz:

```powershell
# Testes unitários da API e dos componentes de autoscaling.
uv run pytest tests -q
```

A suíte documentada neste projeto registrou **138 testes aprovados**: 126 de
autoscaling e 12 do cliente FakeStore.

O Ruff também pode verificar o estilo e a formatação:

```powershell
uv run ruff check autoscaling tests src scripts
uv run ruff format --check autoscaling tests src scripts
```

Uma verificação de formatação previamente registrada apontou uma pendência em
`scripts/trigger_calango_dag.py`; consulte o resultado atual antes de tratar a
verificação de formatação como aprovada. Essa pendência não impede a execução da
suíte de testes.

## 9. Logs e resolução de problemas

```powershell
# Logs recentes do Scheduler.
docker logs --tail 100 airflow-scheduler

# Logs das réplicas Celery.
docker compose --env-file .env -f airflow-workers/docker-compose-workers-dynamic.yaml logs --tail 100 airflow-worker

# Visão resumida dos containers.
docker ps --format "table {{.Names}}\t{{.Status}}"
```

- **DAG ausente na UI:** confira `airflow dags list` e os logs do Scheduler.
- **Nenhum worker no `inspect ping`:** confira o estado dos containers, Redis e a
  rede `calango-net`; compare também a configuração do broker nos dois Compose.
- **Tasks aguardando:** consulte `llen default`, `inspect active` e
  `inspect reserved`. Não reduza workers enquanto houver trabalho em curso.
- **Dados não aparecem no PostgreSQL:** aguarde o run terminar, confira o estado
  das três tasks e consulte os logs da execução.
- **Autoscaler não escala:** mantenha Docker Desktop ativo, confirme que o
  controlador está rodando e verifique a fila Redis e os limites em `.env`.

## 10. Encerrar os serviços

Antes de encerrar, pare o controlador com `Ctrl+C` e confirme que não há tasks
ativas ou reservadas. Em seguida:

```powershell
# Remove os containers de workers, sem remover os serviços centrais.
docker compose --env-file .env -f airflow-workers/docker-compose-workers-dynamic.yaml down

# Encerra o ambiente central; os volumes nomeados são preservados.
docker compose --env-file .env -f airflow-scheduler/docker-compose-scheduler.yaml down
```

**Não acrescente `-v`** aos comandos: isso removeria os volumes e os dados
persistidos do PostgreSQL.

## 11. Gerar um PDF a partir do Markdown

O script `scripts/generate_report_pdf.py` converte um Markdown em HTML, detecta
automaticamente os títulos de nível 1 e 2 para montar o sumário na segunda
página, calcula os números das páginas e usa o Microsoft Edge em modo headless
para exportar um PDF A4 com paginação no rodapé. Imagens relativas são resolvidas
a partir da pasta do arquivo Markdown. Blocos Mermaid `flowchart LR` são
convertidos localmente em SVG no PDF, sem depender de uma conexão com serviços
de renderização externos.

Para gerar novamente o PDF do relatório:

```powershell
uv run --no-sync python scripts/generate_report_pdf.py "Relatorio atividade2.md"
```

Por padrão, a saída recebe o mesmo nome do Markdown, com extensão `.pdf`.
Também é possível informar outro caminho de saída:

```powershell
uv run --no-sync python scripts/generate_report_pdf.py `
    "Relatorio atividade2.md" `
    --output "entregas/Relatorio atividade2.pdf"
```

Se o Edge estiver instalado fora do caminho padrão, informe o executável:

```powershell
uv run --no-sync python scripts/generate_report_pdf.py `
    "Relatorio atividade2.md" `
    --edge "C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"
```

O PDF existente só é substituído depois que o Edge termina a conversão e o
arquivo temporário é validado. O grupo opcional `pdf` instala a dependência
Python-Markdown sem adicioná-la aos componentes de execução do Airflow. Se o
grupo ainda não estiver instalado, use `uv sync --inexact --group pdf` antes
da geração; `--inexact` evita remover outros grupos já presentes no ambiente.
