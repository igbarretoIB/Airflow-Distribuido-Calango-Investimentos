
<table style="width:100%; border-collapse:collapse; border:0; margin:0 0 24px 0;">
  <tr>
    <td style="width:65%; border:0; padding:0; vertical-align:middle;">
      <img src="assets/calango_investimentos.png" alt="Logotipo Calango Investimentos" style="display:block; width:210px; height:auto; max-height:80px; margin:0;">
    </td>
    <td style="width:35%; border:0; padding:0; text-align:right; vertical-align:middle;">
      <img src="assets/Brasão_PUC_Minas.png" alt="Brasão da Pontifícia Universidade Católica de Minas Gerais" style="display:inline-block; width:135px; height:auto; max-height:80px; margin:0;">
    </td>
  </tr>
</table>

<div style="text-align:center; margin:18px 0 28px 0; page-break-after:always; break-after:page;">
  <p><strong>PONTIFÍCIA UNIVERSIDADE CATÓLICA DE MINAS GERAIS</strong><br>
  ENGENHARIA DE INTELIGÊNCIA ARTIFICIAL E MLOPS<br>
  Disciplina: Orquestração de Workflows<br>
  Professor: Reinaldo Carlos Mendes</p>
  <h1 style="text-align:center; margin:30px 0 18px 0;">Relatório da Atividade 02<br>Airflow Distribuído</h1>
  <p><strong>Autor:</strong> Igor Augusto Campos Barreto<br>
  <strong>Data:</strong> 05/12/2026</p>
</div>

---

# 1. Contexto

O cenário desta atividade parte da expansão da Calango Investimentos, fintech que atua na compra e venda de créditos de pequenas bandeiras de cartão. Após adquirir 70% de um marketplace, a empresa precisa preparar sua plataforma para uma operação de maior escala e para variações significativas no volume de dados e de vendas.

O marketplace já contava com um MVP que consultava dados de produtos por endpoint e os encaminhava a uma esteira de dados do tipo medalhão. Essa solução atendia à validação inicial, mas o novo cenário exige uma estrutura capaz de coletar diferentes entidades, distribuir o processamento entre workers e armazenar os resultados em um banco relacional. A atividade utiliza a FakeStore API como fonte representativa e o Apache Airflow como orquestrador desse fluxo.

## 1.1. Situação problema

O principal desafio é dimensionar a capacidade de processamento de acordo com uma demanda que varia ao longo do tempo. No cenário apresentado, durante a primeira Black Friday após a aquisição, o volume de vendas foi oito vezes maior que o normal, concentrado entre 20h e 23h. Com apenas dois workers fixos, as tasks permaneceram mais de uma hora aguardando na fila e os relatórios chegaram atrasados à área de crédito.

Manter cinco workers ativos durante todo o dia poderia absorver o pico, mas deixaria capacidade ociosa nos períodos de menor movimento e elevaria o custo de infraestrutura. Por outro lado, reduzir workers de forma abrupta enquanto executam tarefas poderia interromper trabalho em andamento. Portanto, a solução precisa responder à fila de processamento, aumentar a capacidade quando necessário e reduzir workers ociosos de forma controlada, sem perder tasks.

Para demonstrar essa abordagem sem depender de dados de produção, o pipeline consulta três conjuntos da FakeStore API — usuários, produtos e carrinhos — e grava os resultados no PostgreSQL da aplicação. As capturas devem poder ocorrer em paralelo, enquanto o CeleryExecutor distribui as tasks por meio do Redis e de workers independentes. A atividade também exige demonstrar a configuração inicial com três workers, a substituição por workers escaláveis, a alteração de cinco para dois workers e uma política automática limitada ao intervalo de um a cinco workers.

Assim, o problema tratado neste relatório é como construir e verificar uma arquitetura de orquestração distribuída que combine ingestão paralela, persistência dos dados e elasticidade operacional. A redução de capacidade deve respeitar as tasks ativas e reservadas; o comportamento de expansão e contração deve ser observado durante uma simulação de carga e documentado com os respectivos resultados.

## 1.2. Objetivos

O objetivo geral é implementar e validar um pipeline distribuído no Apache Airflow para coletar dados da FakeStore API e ajustar a capacidade de execução conforme a demanda, mantendo a integridade das tasks e dos dados persistidos.

Para alcançar esse objetivo, o trabalho contempla:

- criar uma DAG com TaskFlow API (`@dag` e `@task`) para capturar `users`, `products` e `carts` em tasks independentes, permitindo sua execução paralela;
- persistir os dados coletados no PostgreSQL da aplicação e limitar os valores transportados por XCom a metadados pequenos, sem passar os payloads completos entre tasks;
- configurar o Airflow com `CeleryExecutor`, Redis como broker e timezone `America/Sao_Paulo`, definindo `start_date` e `catchup=False`;
- demonstrar a etapa inicial com três workers, interromper e remover a configuração usada e, em seguida, operar workers escaláveis, registrando qual Compose foi efetivamente executado;
- demonstrar a operação com cinco workers e reduzir para dois sem reiniciar os serviços centrais;
- implementar autoscaling entre o mínimo de um e o máximo de cinco workers, usando a fila e o estado dos workers para identificar demanda e permitindo que o trabalho em andamento termine antes da remoção de uma réplica;
- simular o pico com pelo menos cinco execuções concorrentes da DAG de carga, com aproximadamente 20 segundos de processamento por task, e registrar o crescimento e a redução da capacidade;
- verificar o funcionamento dos componentes, a persistência no PostgreSQL e o resultado das execuções, incluindo o Graph da DAG sem tasks com falha.

# 2. Arquitetura distribuída

## 2.1. Arquitetura geral

```mermaid
flowchart LR
    USER["Operador"] --> WEB["Airflow Webserver"]
    WEB --> SCHED["Airflow Scheduler"]
    SCHED -->|"Celery tasks"| REDIS["Redis Broker"]
    REDIS --> W1["Worker 1"]
    REDIS --> W2["Worker 2"]
    REDIS --> WN["Workers dinâmicos"]
    W1 --> META["PostgreSQL Metadados"]
    W2 --> META
    WN --> META
    W1 --> DB["PostgreSQL Calango"]
    W2 --> DB
    WN --> DB
    FLOWER["Flower"] --> WN
    AUTO["Autoscaler"] -->|"Redis, Celery e Docker"| REDIS
    AUTO --> WN
```

| Componente | Arquivo ou serviço | Responsabilidade |
|---|---|---|
| Scheduler | `docker-compose-scheduler.yaml` | Scheduler, Webserver, Triggerer, Flower, Redis e bancos PostgreSQL |
| Workers dinâmicos | `docker-compose-workers-dynamic.yaml` | Réplicas do Celery Worker |
| Redis | Container `airflow-redis` | Broker Celery |
| PostgreSQL de metadados | Container `airflow-postgres` | Estados e metadados do Airflow |
| PostgreSQL da aplicação | Container `calango-postgres` | Dados da FakeStore API |
| Flower | Container `airflow-flower` | Monitoramento dos workers |
| Autoscaler | `autoscaling/controller.py` | Monitora fila, tasks e containers |

# 3. Estrutura do projeto e códigos utilizados

## 3.1. Organização dos arquivos

| Caminho | Conteúdo e finalidade |
|---|---|
| `airflow-scheduler/docker-compose-scheduler.yaml` | Define o Airflow central, os dois PostgreSQL, Redis e Flower. |
| `airflow-workers/docker-compose-workers.yaml` | Exemplo de configuração de workers com serviços fixos. |
| `airflow-workers/docker-compose-workers-dynamic.yaml` | Define um serviço de worker replicável pela opção Compose `--scale`. |
| `airflow-scheduler/dags/calango_fakestore_ingestion.py` | DAG de captura e persistência de usuários, produtos e carrinhos. |
| `airflow-scheduler/dags/calango_autoscaling_simulation.py` | DAG de teste de carga; cada execução cria três tasks com 20 segundos de duração simulada. |
| `scripts/trigger_calango_dag.py` | Utilitário para disparar uma ou várias execuções de uma DAG por meio da CLI do Airflow dentro do container Webserver. |
| `autoscaling/config.py` | Lê e valida limites, intervalos, thresholds, fila e arquivo Compose. |
| `autoscaling/controller.py` | Coordena as métricas, decisões de escala, drenagem e operações Docker. |
| `autoscaling/redis_monitor.py` | Verifica conectividade Redis e tamanho da fila. |
| `autoscaling/worker_monitor.py` | Consulta workers Celery, tasks ativas e reservadas. |
| `autoscaling/docker_monitor.py` | Consulta containers e identifica réplicas do serviço. |
| `autoscaling/scaling_policy.py` | Aplica os limites e a política de scale-up/scale-down. |
| `autoscaling/worker_drainer.py` | Interrompe temporariamente o consumo e aguarda o worker ficar ocioso. |
| `autoscaling/docker_scaler.py` | Solicita a alteração do número de réplicas e remove containers drenados. |
| `tests/api/` e `tests/scaling/` | Testes unitários da API e dos componentes de autoscaling. |

O arquivo `.env` fornece configurações e credenciais localmente; os segredos não são incluídos neste relatório. Os workers recebem as variáveis de banco da aplicação necessárias à persistência, enquanto o Airflow utiliza outro banco para metadados.

## 3.2. Docker Compose do Scheduler

O arquivo `airflow-scheduler/docker-compose-scheduler.yaml` mantém separados os serviços centrais e os workers. O trecho abaixo mostra o executor, o banco de metadados, o broker e o fuso horário. As variáveis com `${...}` são carregadas do `.env`, sem gravar credenciais diretamente no YAML:

```yaml
x-airflow-common-env: &airflow-common-env
  # Todas as instâncias Airflow distribuem tarefas via Celery.
  AIRFLOW__CORE__EXECUTOR: "${AIRFLOW__CORE__EXECUTOR:-CeleryExecutor}"

  # Banco interno do Airflow e backend de resultados do Celery.
  AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: "postgresql+psycopg2://${POSTGRES_USER}:${POSTGRES_PASSWORD}@postgres:5432/${POSTGRES_DB}"
  AIRFLOW__CELERY__RESULT_BACKEND: "db+postgresql://${POSTGRES_USER}:${POSTGRES_PASSWORD}@postgres:5432/${POSTGRES_DB}"

  # Redis recebe as mensagens de execução distribuída.
  AIRFLOW__CELERY__BROKER_URL: "redis://redis:6379/${REDIS_BROKER_DB:-0}"

  # Configuração temporal e de agendamento.
  AIRFLOW__CORE__DEFAULT_TIMEZONE: "America/Sao_Paulo"
  AIRFLOW__WEBSERVER__DEFAULT_UI_TIMEZONE: "America/Sao_Paulo"
  AIRFLOW__CORE__CATCHUP_BY_DEFAULT: "false"
```

O Compose também define os serviços `postgres` (metadados), `postgres-calango` (dados de negócio), `redis`, `airflow-init`, `airflow-webserver`, `airflow-scheduler`, `airflow-triggerer`, `airflow-flower` e `redis-commander`. O `airflow-init` migra o banco antes da inicialização do Webserver e Scheduler.

## 3.3. Docker Compose dos workers

O arquivo `airflow-workers/docker-compose-workers-dynamic.yaml` define um único serviço replicável. O `--scale` determina quantos containers serão criados:

```yaml
services:
  airflow-worker:
    image: "apache/airflow:${AIRFLOW_VERSION:-2.10.3}"
    environment:
      # Workers usam o mesmo executor, banco e broker que o Scheduler.
      AIRFLOW__CORE__EXECUTOR: "${AIRFLOW__CORE__EXECUTOR:-CeleryExecutor}"
      AIRFLOW__CELERY__BROKER_URL: "redis://redis:6379/${REDIS_BROKER_DB:-0}"
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: "postgresql+psycopg2://${POSTGRES_USER}:${POSTGRES_PASSWORD}@postgres:5432/${POSTGRES_DB}"

      # O worker pode persistir resultados no PostgreSQL da aplicação.
      CALANGO_POSTGRES_HOST: calango-postgres
      CALANGO_POSTGRES_DB: "${CALANGO_POSTGRES_DB:-calango_api}"
      CALANGO_POSTGRES_USER: "${CALANGO_POSTGRES_USER}"
      CALANGO_POSTGRES_PASSWORD: "${CALANGO_POSTGRES_PASSWORD}"

    command: celery worker -q default

    # Aguarda o encerramento controlado do processo antes de remover o container.
    stop_grace_period: "${CELERY_WORKER_SHUTDOWN_TIMEOUT:-300}s"
```

Os volumes do Compose compartilham `dags`, `logs` e `plugins` entre os containers centrais e workers. A rede externa `calango-net` conecta os dois Compose. O healthcheck do worker executa um ping Celery direcionado ao hostname da réplica.

### Compose dos workers fixos

O arquivo `airflow-workers/docker-compose-workers.yaml` representa a alternativa com workers nomeados individualmente e define três serviços fixos. Cada serviço herda a configuração comum e recebe sua própria identificação:

```yaml
services:
  airflow-worker-1:
    <<: *worker-common
    container_name: airflow-worker-1
    hostname: worker-1

  airflow-worker-2:
    <<: *worker-common
    container_name: airflow-worker-2
    hostname: worker-2

  airflow-worker-3:
    <<: *worker-common
    container_name: airflow-worker-3
    hostname: worker-3
```

Os três serviços (`airflow-worker-1`, `airflow-worker-2` e `airflow-worker-3`) compartilham a mesma âncora de configuração, mas têm nomes, hostnames e aliases próprios. Essa configuração é estática: para alterar a quantidade é necessário declarar ou remover serviços. A versão dinâmica elimina essa repetição e usa `--scale airflow-worker=N`.

Embora esse arquivo estático esteja disponível e declare três serviços, os registros de execução desta atividade mostram a inicialização dos três workers pelo arquivo dinâmico, com `--scale airflow-worker=3` (seção 5.1). Não há evidência preservada de que `docker-compose-workers.yaml` tenha sido usado para aquela execução; por isso, o relatório não apresenta o Compose estático como configuração efetivamente executada.

## 3.4. Código Python da DAG de ingestão

O arquivo `calango_fakestore_ingestion.py` aplica TaskFlow API. A timezone é criada com Pendulum; `catchup=False` evita a criação retroativa de execuções; as chamadas independentes criam as três tasks paralelas:

```python
@dag(
    dag_id="calango_fakestore_ingestion",
    schedule="@hourly",
    start_date=pendulum.datetime(2025, 1, 1, tz="America/Sao_Paulo"),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=3,
)
def calango_fakestore_ingestion() -> None:
    @task(retries=2)
    def capturar_usuarios() -> dict[str, Any]:
        # Retorna somente metadados pequenos via XCom.
        return _fetch_and_persist("users")

    @task(retries=2)
    def capturar_produtos() -> dict[str, Any]:
        return _fetch_and_persist("products")

    @task(retries=2)
    def capturar_carrinhos() -> dict[str, Any]:
        return _fetch_and_persist("carts")

    # Sem dependências entre chamadas: o Scheduler pode paralelizá-las.
    capturar_usuarios()
    capturar_produtos()
    capturar_carrinhos()
```

### Consulta, validação e escrita

`_fetch_and_persist` faz uma requisição para o endpoint, verifica o status HTTP e persiste os dados normalizados. `execute_values` reduz o número de operações individuais no banco; `ON CONFLICT` nas instruções SQL permite atualizar registros já existentes.

```python
def _fetch_and_persist(resource: str) -> dict[str, Any]:
    # Consulta users, products ou carts na FakeStore API.
    response = requests.get(
        f"{API_BASE_URL}/{resource}",
        timeout=REQUEST_TIMEOUT,
    )
    response.raise_for_status()
    records = response.json()

    # Converte campos da API em linhas para a tabela correspondente.
    rows = [_normalize(resource, record) for record in records]

    if rows:
        connection = psycopg2.connect(**_connection_parameters())
        try:
            with connection:
                with connection.cursor() as cursor:
                    # Grava em lote; as consultas UPSERT preservam idempotência.
                    execute_values(cursor, UPSERTS[resource], rows, page_size=500)
        finally:
            connection.close()

    # Não transporta os payloads completos via XCom.
    return {"resource": resource, "records": len(rows)}
```

Os endpoints são `/users`, `/products` e `/carts`. As tabelas correspondentes são `fakestore_users`, `fakestore_products` e `fakestore_carts`. As linhas armazenam os campos normalizados e o JSON original em `payload`.

## 3.5. Código Python da simulação de carga

A simulação de carga é composta por scripts com responsabilidades separadas. A DAG produz trabalho distribuível; o script auxiliar pode criar várias execuções; e o controlador de autoscaling, descrito na seção 3.6, observa a demanda e decide quantos workers manter.

### Scripts do autoscaling

O autoscaling é implementado pelo pacote `autoscaling/`. O `controller.py` coordena os outros módulos: os monitores coletam métricas, a política decide se a quantidade de workers deve mudar e os componentes de drenagem/escala aplicam a decisão. Essa separação permite testar as regras sem operar diretamente serviços reais.

| Script | Função e responsabilidade |
|---|---|
| `autoscaling/config.py` | Carrega variáveis do `.env`, define os valores de Redis, fila, concorrência, intervalos e limites de workers, e valida a configuração antes da inicialização. Impede, por exemplo, máximo menor que mínimo, quantidade inicial fora dos limites ou arquivo Compose ausente. |
| `autoscaling/controller.py` | Executa o ciclo de controle: coleta métricas, confirma se os snapshots dos workers estão completos, calcula a ociosidade consecutiva, aplica cooldown e aguarda convergência de uma solicitação anterior. Encaminha scale-up ou scale-down aos componentes apropriados e registra as métricas, a decisão e o resultado. É o ponto de entrada executado com `uv run python -m autoscaling.controller`. |
| `autoscaling/redis_monitor.py` | Verifica a conexão com Redis (`PING`) e mede mensagens pendentes na fila Celery (`LLEN`). Propaga erros de comunicação para que uma falha de monitoramento não seja interpretada como fila vazia. |
| `autoscaling/worker_monitor.py` | Consulta a API de controle do Celery para identificar workers que respondem, tasks ativas e reservadas e estatísticas. Retorna um `WorkerSnapshot` usado para avaliar carga e proteger trabalho em andamento. |
| `autoscaling/docker_monitor.py` | Consulta o Docker Engine e filtra containers pelas labels do projeto e serviço Compose. Informa réplica, estado, healthcheck, hostname Celery e quais containers estão em execução. |
| `autoscaling/scaling_policy.py` | Aplica as regras de decisão sem executar operações externas: aumenta um worker quando a fila atinge o threshold; reduz um worker somente após as observações de ociosidade configuradas, sem tasks pendentes, ativas ou reservadas; mantém os limites mínimo e máximo. |
| `autoscaling/worker_drainer.py` | Prepara a redução segura: cancela o consumo de novas mensagens pelo worker escolhido e aguarda tasks ativas e reservadas terminarem. Se a drenagem falhar ou expirar, tenta reativar o consumo e não declara o worker pronto para remoção. |
| `autoscaling/docker_scaler.py` | Aplica a quantidade desejada pelo Docker Compose com `--scale` e `--no-recreate`, validando os limites. Para scale-down, remove somente o container previamente drenado, solicitando parada normal (`stop` sem `force=True`) antes de removê-lo. |

### Funções principais e exemplos de código

Os trechos abaixo foram extraídos dos módulos correspondentes. São recortes explicativos das funções centrais, não substituem os arquivos completos do pacote.

#### `autoscaling/config.py` — carregar e validar a configuração

A função `AutoscalerConfig.from_env()` lê os limites do ambiente e só retorna a configuração depois de validá-la. `validate()` impede inicialização com limites incompatíveis:

```python
config = cls(
    min_workers=_get_int("AUTOSCALER_MIN_WORKERS", 1),
    max_workers=_get_int("AUTOSCALER_MAX_WORKERS", 5),
    initial_workers=_get_int("AUTOSCALER_INITIAL_WORKERS", 3),
    # Outros parâmetros de Redis, fila e intervalos...
)

config.validate()
return config
```

#### `autoscaling/controller.py` — coordenar o ciclo de escala

`AutoscalerController.run_once()` coleta uma fotografia do sistema e envia as métricas à política. O controlador também aplica cooldown/convergência antes de executar a decisão:

```python
pending_tasks = self.redis_monitor.get_queue_length()
snapshot = self.worker_monitor.get_snapshot()
containers = self.docker_monitor.get_workers()

decision = evaluate_scaling(
    config=self.config,
    current_workers=current_workers,
    pending_tasks=pending_tasks,
    active_tasks=snapshot.active_count,
    reserved_tasks=snapshot.reserved_count,
    idle_observations=self._idle_observations,
)

if decision.action == "scale_up":
    operation = self._scale_up(decision.target_workers)
elif decision.action == "scale_down":
    operation = self._scale_down(decision.target_workers, running_containers, snapshot)
```

#### `autoscaling/redis_monitor.py` — medir a fila pendente

`RedisMonitor.get_queue_length()` consulta o tamanho da fila Celery no Redis. Erros são registrados e propagados, em vez de serem tratados como fila vazia:

```python
queue_length = self.client.llen(self.config.queue_name)
logger.info(
    "Fila '%s': %d mensagem(ns) pendente(s).",
    self.config.queue_name,
    queue_length,
)
return queue_length
```

#### `autoscaling/worker_monitor.py` — consultar o estado do Celery

`WorkerMonitor.get_snapshot()` usa a inspeção remota do Celery para obter workers online, tasks ativas e tasks reservadas:

```python
inspector = self.app.control.inspect(timeout=5)

ping_result = inspector.ping() or {}
active_result = inspector.active() or {}
reserved_result = inspector.reserved() or {}

return WorkerSnapshot(
    workers=tuple(sorted(ping_result.keys())),
    active=active_result,
    reserved=reserved_result,
    stats=inspector.stats() or {},
)
```

#### `autoscaling/docker_monitor.py` — identificar réplicas Docker

`DockerMonitor.get_workers()` lista apenas os containers associados ao projeto e ao serviço configurados no Compose:

```python
containers = self.client.containers.list(
    all=True,
    filters={
        "label": [
            f"com.docker.compose.project={self.config.compose_project}",
            f"com.docker.compose.service={self.config.compose_service}",
        ]
    },
)
```

Para cada container, o monitor também lê estado, healthcheck e número da réplica, que são usados pelo controlador para comparar containers em execução com workers reconhecidos pelo Celery.

#### `autoscaling/scaling_policy.py` — decidir se mantém, aumenta ou reduz

A função `evaluate_scaling()` é a regra de decisão pura: aumenta diante de uma fila acima do threshold e só reduz após estabilidade ociosa, sem tasks ativas ou reservadas e acima do mínimo:

```python
if pending_tasks >= config.scale_up_threshold and current_workers < config.max_workers:
    return ScalingDecision(
        action="scale_up",
        current_workers=current_workers,
        target_workers=current_workers + 1,
        reason=(
            f"Fila com {pending_tasks} mensagens pendentes. Adicionando um worker."
        ),
    )

is_idle = (
    pending_tasks <= config.scale_down_threshold
    and active_tasks == 0
    and reserved_tasks == 0
)
```

#### `autoscaling/worker_drainer.py` — aguardar o worker ficar ocioso

`WorkerDrainer.drain_worker()` cancela o recebimento de novas mensagens para o worker escolhido e acompanha tasks ativas/reservadas. Só informa drenagem concluída quando ambas zeram:

```python
cancel_result = self.app.control.cancel_consumer(
    self.config.queue_name,
    destination=[worker],
    reply=True,
)
if not cancel_result:
    raise RuntimeError(
        f"Worker {worker} não confirmou o cancelamento do consumo da fila."
    )

task_counts = self._get_worker_tasks(worker)
if task_counts is None:
    raise RuntimeError(f"Worker {worker} deixou de responder durante a drenagem.")

active_count, reserved_count = task_counts
if active_count == 0 and reserved_count == 0:
    return DrainResult(
        worker=worker,
        drained=True,
        elapsed_seconds=elapsed,
        reason="Worker sem tarefas ativas ou reservadas.",
    )
```

Se a drenagem exceder o prazo, o método tenta reativar o consumo da fila e devolve um resultado não drenado; assim, o controlador não prossegue com a remoção daquele worker.

#### `autoscaling/docker_scaler.py` — aplicar a quantidade desejada

`DockerScaler.scale_up()` valida os limites e chama o Compose. O comando configurado usa `--no-recreate` para preservar os serviços já ativos:

```python
command = [
    "docker",
    "compose",
    "--env-file",
    str(self.config.compose_file.parent.parent / ".env"),
    "-f",
    str(self.config.compose_file),
    "up",
    "-d",
    "--scale", f"{self.config.compose_service}={replicas}",
    "--no-recreate",
]
```

Na redução, `remove_drained_container()` confere o container e solicita encerramento normal, sem forçar a interrupção:

```python
container.stop(timeout=300)
container.remove(force=False)
```

O fluxo de uma decisão é, portanto: `config.py` valida os parâmetros; `controller.py` consulta `redis_monitor.py`, `worker_monitor.py` e `docker_monitor.py`; `scaling_policy.py` recomenda manter, aumentar ou reduzir; e, se houver redução, `worker_drainer.py` confirma a ociosidade antes de `docker_scaler.py` aplicar a alteração no Compose. O detalhamento dos trechos de monitoramento e drenagem está na seção 3.6; os respectivos testes estão mapeados na seção 3.7.

| Script | Responsabilidade |
|---|---|
| `airflow-scheduler/dags/calango_autoscaling_simulation.py` | Define a DAG `calango_autoscaling_simulation`. Cada execução cria as tasks `captura_users`, `captura_products` e `captura_carts`, sem dependências entre elas. Cada task simula 20 segundos de processamento, registra início, fim e hostname do worker nos logs e retorna somente metadados pequenos via XCom. Não consulta a FakeStore API nem grava dados de negócio. |
| `scripts/trigger_calango_dag.py` | Utilitário local para disparar uma ou mais execuções da DAG pela CLI do Airflow dentro do container Webserver. Gera `run_id` únicos, executa os disparos em paralelo e informa sucessos e falhas. Aceita `--dag-id`, `--runs`, `--container` e `--prefix`; limita `--runs` a valores de 1 a 20. |
| `tests/scaling/test_controller.py` | Testa o controlador de forma isolada com dependências simuladas, incluindo decisões de escala, convergência, cooldown, erros de monitoramento e drenagem antes da remoção de workers. Os demais testes específicos de política, monitores e drenagem estão listados na seção 3.6. |

O trecho abaixo é extraído da DAG `airflow-scheduler/dags/calango_autoscaling_simulation.py`. Ele mostra a duração configurada, os recursos representados e a função executada por cada task:

```python
DURATION_SECONDS = 20
RESOURCES = ("users", "products", "carts")

@task
def simular_captura(recurso: str) -> dict[str, str | int]:
    # Identifica em qual réplica a task foi executada.
    worker = socket.gethostname()
    logger.info("INÍCIO | recurso=%s | worker=%s", recurso, worker)

    # Tempo de processamento proposital para simular demanda.
    time.sleep(DURATION_SECONDS)

    return {
        "recurso": recurso,
        "worker": worker,
        "duracao_segundos": DURATION_SECONDS,
    }

# Cada chamada representa uma task independente no grafo da DAG.
for recurso in RESOURCES:
    simular_captura.override(task_id=f"captura_{recurso}")(recurso)
```

Para repetir o disparo concorrente usando o utilitário Python, execute na raiz do repositório, com o Docker e os serviços Airflow ativos:

```powershell
uv run python scripts/trigger_calango_dag.py `
    --dag-id calango_autoscaling_simulation `
    --runs 5 `
    --prefix teste_autoscaling
```

O utilitário solicita cinco execuções independentes da DAG; cada execução gera três tasks, totalizando até 15 tasks para o Scheduler distribuir. O comando de disparo apresentado na seção 9.2 foi a sequência PowerShell/CLI efetivamente usada para produzir as evidências históricas. `scripts/trigger_calango_dag.py` é uma alternativa reutilizável do projeto e não deve ser confundido com a DAG nem com o controlador que escala os workers.

## 3.6. Autoscaling e monitoramento

### Dados usados pelo controlador

O `AutoscalerController` combina três observações:

1. `RedisMonitor`: tamanho da fila de mensagens pendentes;
2. `WorkerMonitor`: workers conhecidos e quantidades de tasks ativas e reservadas;
3. `DockerMonitor`: containers Compose encontrados, estado, healthcheck e número da réplica.

O controlador só interpreta a fotografia do sistema como completa quando os containers em execução aparecem também nas respostas do Celery. Uma falha de inspeção não é tratada como ociosidade.

### Monitoramento da fila Redis

O `RedisMonitor` consulta o tamanho da lista da fila configurada. Erros de conexão são registrados e propagados, evitando transformar uma falha de monitoramento em uma fila falsamente vazia:

```python
def get_queue_length(self) -> int:
    try:
        # LLEN retorna quantas mensagens estão aguardando nesta fila.
        queue_length = self.client.llen(self.config.queue_name)
        logger.info(
            "Fila '%s': %d mensagem(ns) pendente(s).",
            self.config.queue_name,
            queue_length,
        )
        return queue_length
    except RedisError:
        # O controlador recebe o erro e não executa uma decisão com dado inválido.
        logger.exception("Falha ao consultar a fila.")
        raise
```

### Monitoramento dos workers Celery

O `WorkerMonitor` utiliza a API de inspeção remota do Celery para consultar ping, tasks ativas e tasks reservadas. As duas últimas métricas são necessárias para impedir a redução enquanto houver trabalho:

```python
inspector = self.app.control.inspect(timeout=5)

# Respostas vazias são normalizadas para estruturas sem workers/tarefas.
ping_result = inspector.ping() or {}
active_result = inspector.active() or {}
reserved_result = inspector.reserved() or {}

snapshot = WorkerSnapshot(
    workers=tuple(sorted(ping_result.keys())),
    active=active_result,
    reserved=reserved_result,
    stats=inspector.stats() or {},
)
```

### Monitoramento dos containers Docker

O `DockerMonitor` filtra os containers pelas labels do projeto e serviço Compose, em vez de considerar qualquer container da máquina:

```python
containers = self.client.containers.list(
    all=True,
    filters={
        "label": [
            "com.docker.compose.project=airflow-workers",
            "com.docker.compose.service=airflow-worker",
        ]
    },
)

# O controlador considera apenas containers ativos para capacidade disponível.
running_workers = [
    container for container in containers
    if container.status == "running"
]
```

### Política de escala

Os valores são lidos e validados por `AutoscalerConfig`. Nesta execução, o mínimo foi 1, máximo 5, threshold de scale-up 2 mensagens, scale-down com fila vazia, estabilização por 3 observações, intervalo de 10 segundos e cooldown de 30 segundos.

```python
if pending_tasks >= config.scale_up_threshold and current_workers < config.max_workers:
    # Cresce um worker por ciclo, respeitando o teto configurado.
    return ScalingDecision(
        action="scale_up",
        current_workers=current_workers,
        target_workers=current_workers + 1,
        reason="Fila acima do threshold.",
    )

is_idle = (
    pending_tasks <= config.scale_down_threshold
    and active_tasks == 0
    and reserved_tasks == 0
)

if is_idle and idle_observations >= config.scale_down_stabilization:
    # Reduz somente após ociosidade confirmada em ciclos consecutivos.
    return ScalingDecision(
        action="scale_down",
        current_workers=current_workers,
        target_workers=current_workers - 1,
        reason="Sistema ocioso pelo período de estabilização.",
    )
```

### Drenagem segura

Antes do scale-down, `WorkerDrainer` cancela o consumo de novas mensagens pelo worker escolhido e consulta tasks ativas/reservadas. Só retorna sucesso quando ambas as quantidades chegam a zero. Se o prazo expirar, reativa o consumo da fila. `DockerScaler` para o container sem `force=True` e, em seguida, atualiza a escala do Compose.

```python
# O worker para de receber novas tasks, mas permanece ativo.
self.app.control.cancel_consumer(
    self.config.queue_name,
    destination=[worker],
    reply=True,
)

# A remoção só pode prosseguir após confirmar ociosidade.
if active_count == 0 and reserved_count == 0:
    return DrainResult(
        worker=worker,
        drained=True,
        elapsed_seconds=elapsed,
        reason="Worker sem tarefas ativas ou reservadas.",
    )
```

## 3.7. Testes automatizados incluídos

Os testes ficam em `tests/api/` e `tests/scaling/`. As principais áreas e casos cobertos são:

| Arquivo | O que verifica |
|---|---|
| `tests/api/test_fakestore_client.py` | Resposta válida, JSON inválido, estrutura inválida, timeout, erro de conexão/HTTP e validação de parâmetros. |
| `tests/scaling/test_config.py` | Valores padrão, configuração customizada, inteiros inválidos, limites e Compose ausente. |
| `tests/scaling/test_redis_monitor.py` | Conexão Redis, comprimento da fila, fila vazia e propagação de erros. |
| `tests/scaling/test_worker_monitor.py` | Snapshot, contagem de tasks, respostas vazias e erros de inspeção Celery. |
| `tests/scaling/test_docker_monitor.py` | Identificação de réplicas, filtros de serviço, estado dos containers e erros Docker. |
| `tests/scaling/test_scaling_policy.py` | Scale-up, scale-down, estabilização, limites mínimo/máximo e rejeição de métricas negativas. |
| `tests/scaling/test_worker_drainer.py` | Drenagem imediata, espera de tasks, timeout, reativação e validações. |
| `tests/scaling/test_docker_scaler.py` | Comandos Compose, validação de réplicas e remoção segura de container. |
| `tests/scaling/test_controller.py` | Decisões integradas, cooldown, convergência, erros de monitoramento e drenagem antes da remoção. |
| `tests/test_generate_report_pdf.py` | Detecção de títulos e montagem do sumário, renderização Mermaid em SVG e rejeição de sintaxe Mermaid não suportada. |

Exemplo de teste que comprova que não deve reduzir com tasks em execução:

```python
def test_hold_when_tasks_are_active(config):
    decision = evaluate_scaling(
        config=config,
        current_workers=2,
        pending_tasks=0,
        active_tasks=2,  # Há trabalho em andamento.
        reserved_tasks=0,
        idle_observations=0,
    )

    assert decision.action == "hold"
    assert decision.target_workers == 2
```

### Módulos Python e cobertura correspondente

A tabela anterior mapeia os componentes do autoscaler aos testes unitários. O quadro a seguir relaciona os demais módulos Python relevantes e deixa explícito quando a verificação é automatizada, operacional ou não está coberta pela suíte `pytest`:

| Script ou módulo | Função | Cobertura e limite da verificação |
|---|---|---|
| `src/api/fakestore_client.py` | Cliente HTTP reutilizável para consultar usuários, produtos e carrinhos e validar erros e respostas. | Cobertura unitária direta em `tests/api/test_fakestore_client.py`, usando sessão HTTP simulada. Não substitui a chamada real à API. |
| `airflow-scheduler/dags/calango_fakestore_ingestion.py` | DAG principal: consulta os três endpoints, normaliza registros, grava no PostgreSQL Calango com upsert e retorna metadados pequenos via XCom. | Não há teste unitário direto da DAG nem da escrita PostgreSQL nessa suíte. A execução é verificada operacionalmente no Airflow, pelos logs das tasks e pelas contagens das tabelas no capítulo 4. O teste do cliente `src/api` não cobre essa DAG, que implementa sua própria chamada HTTP. |
| `airflow-scheduler/dags/calango_autoscaling_simulation.py` | DAG de carga da atividade; cria três tasks paralelas que simulam 20 segundos de trabalho e identificam o worker. | Sem teste unitário direto. O comportamento foi verificado pelas execuções reais da DAG, pelo Graph, pelos logs do Celery/Flower e pelo estado dos runs no capítulo 9. |
| `airflow-scheduler/dags/example_distributed.py` | Demonstra uma task inicial, quatro tasks paralelas e uma task final que resume os workers usados. | Sem teste unitário direto; é uma DAG demonstrativa, fora do pipeline principal. |
| `airflow-scheduler/dags/example_distributed_2.py` | DAG demonstrativa com dez tasks independentes de 20 segundos para observar concorrência e fila. | Sem teste unitário direto; eventual execução no Airflow é uma verificação operacional, não parte dos 141 testes automatizados. |
| `airflow-scheduler/dags/example_distributed_stress.py` | DAG de estresse com 30 tasks de 60 segundos para exercício prolongado do Celery. | Sem teste unitário direto; não confundir com a DAG de simulação de cinco execuções documentada no capítulo 9. |
| `airflow-scheduler/plugins/validar_produtos_operator.py` | Operator customizado opcional para validar estrutura, campos e preço dos produtos. | Não há teste dedicado ao Operator e ele não é usado pela DAG principal `calango_fakestore_ingestion`. |
| `fake_store_api/app.py` | API FastAPI auxiliar para simular falhas HTTP temporárias/permanentes e testar estratégias de retry. | Não há teste automatizado desse servidor na suíte atual. É um recurso auxiliar, não a FakeStore API usada na ingestão principal. |
| `scripts/test_fakestore_connection.py` | Teste manual de integração que chama a FakeStore API real pelos três recursos usando `FakeStoreClient`. | Não é coletado pela suíte `pytest tests`, pois está em `scripts/`, não em `tests/`. O cliente chamado pelo script possui testes unitários; a conectividade externa depende de execução manual e rede disponível. |
| `scripts/verify_calango_marketplace.py` | Consulta o PostgreSQL da aplicação e imprime contagens das três tabelas e informações do banco, sem exibir a senha. | Utilitário operacional sem teste unitário dedicado; a persistência também é conferida pelas consultas e evidências do capítulo 4. |
| `scripts/trigger_calango_dag.py` | Dispara uma ou várias execuções pelo container Webserver, em paralelo, com `run_id` únicos. | Sem teste unitário direto. A carga registrada no capítulo 9 foi disparada pela sequência PowerShell/CLI ali apresentada, não por este utilitário. |
| `scripts/generate_report_pdf.py` | Converte Markdown em PDF A4, cria sumário, paginação e SVGs para os blocos Mermaid `flowchart LR`. | Cobertura unitária direta em `tests/test_generate_report_pdf.py` para detecção/sumário e conversão Mermaid. A impressão final pelo Edge e a revisão visual do PDF são verificações manuais; os três testes não cobrem todo o layout impresso. |
| `scripts/generate_coverage.py` | Executa `pytest` com relatórios de cobertura em terminal/HTML e tenta abrir o HTML no navegador. | Não há teste dedicado ao próprio utilitário. Ele apenas orquestra os testes; não constitui cobertura adicional. |

O nome `scripts/test_fakestore_connection.py` pode parecer um teste coletado automaticamente, mas ele é um programa executável de integração. Como a configuração do projeto aponta `testpaths = ["tests"]`, esse script não entra na contagem de `pytest tests -q`.

Os 141 testes aprovados não significam que todos os arquivos Python do repositório foram testados. A configuração de cobertura em `pyproject.toml` inclui `src`, `dags` e `autoscaling`; os arquivos das DAGs de execução estão em `airflow-scheduler/dags/`, portanto não se deve interpretar um percentual gerado por essa configuração como cobertura completa das DAGs ou dos scripts auxiliares.

Os arquivos Python de `dashboard/` e suas cópias/rotinas de inspeção não são detalhados neste relatório, conforme o escopo previamente definido para não documentar os dashboards. Eles também não estão cobertos pelos testes apresentados nesta seção.

# 4. Construção e integridade do ambiente

Os comandos abaixo são executados no PowerShell a partir da raiz do projeto. O arquivo `.env` é passado ao Compose, mas não deve ser exibido nem anexado ao relatório, pois contém configurações privadas. Não usar `down -v`: os volumes guardam os bancos persistentes.

## 4.1. Validar e carregar os arquivos Docker

Antes de iniciar, validar a sintaxe e a interpolação das variáveis:

```powershell
docker compose --env-file .env -f airflow-scheduler/docker-compose-scheduler.yaml config --quiet
docker compose --env-file .env -f airflow-workers/docker-compose-workers-dynamic.yaml config --quiet
```

Resultado observado: os dois comandos terminaram com código de saída `0`, sem erro de configuração.

Carregar os serviços centrais e consultar seu estado:

```powershell
docker compose --env-file .env -f airflow-scheduler/docker-compose-scheduler.yaml up -d
docker compose --env-file .env -f airflow-scheduler/docker-compose-scheduler.yaml ps
```

Iniciar separadamente os workers dinâmicos:

```powershell
docker compose --env-file .env -f airflow-workers/docker-compose-workers-dynamic.yaml up -d --scale airflow-worker=3
docker compose --env-file .env -f airflow-workers/docker-compose-workers-dynamic.yaml ps
```

A separação permite reiniciar ou escalar workers sem derrubar Scheduler, Webserver, Redis ou bancos.

## 4.2. Verificação de todos os containers

Comandos gerais e específicos:

```powershell
# Todos os containers ativos no Docker Engine.
docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"

# Serviços definidos no Compose central.
docker compose --env-file .env -f airflow-scheduler/docker-compose-scheduler.yaml ps

# Réplicas do Compose de workers.
docker compose --env-file .env -f airflow-workers/docker-compose-workers-dynamic.yaml ps
```

Saída observada na inspeção dos serviços centrais:

```text
NAMES                      STATUS
calango-postgres            Up 3 hours (healthy)
airflow-webserver           Up 13 hours (healthy)
airflow-scheduler           Up 3 hours (healthy)
airflow-triggerer           Up 3 hours
airflow-flower              Up 3 hours (healthy)
airflow-redis               Up 3 hours (healthy)
airflow-postgres            Up 3 hours (healthy)
airflow-redis-commander     Up 3 hours (healthy)
```

Na mesma inspeção também havia o dashboard `calango-dashboard`, saudável. Os três workers ativos foram:

```text
airflow-workers-airflow-worker-1   Up (healthy)
airflow-workers-airflow-worker-2   Up (healthy)
airflow-workers-airflow-worker-3   Up (healthy)
```

O estado `healthy` significa que o healthcheck declarado para aquele serviço está passando. O Triggerer não tem healthcheck declarado neste Compose; seu estado `Up` confirma que o container está ativo, e o heartbeat do endpoint `/health` é verificado separadamente.

As quantidades de workers mostradas neste capítulo são fotografias de etapas diferentes, não uma única verificação simultânea: a saída acima registra três workers; a captura seguinte foi feita com cinco, depois da escala apresentada na seção 7.2; e a saída de dois nós Celery corresponde à redução posterior da seção 7.3. Portanto, os resultados devem ser lidos conforme a etapa registrada.

As capturas fornecidas da tela **Containers** do Docker Desktop complementam as saídas de terminal. A primeira mostra o grupo `airflow-scheduler` expandido, com Scheduler, Webserver, Triggerer, Flower, Redis e PostgreSQL em execução:

![Docker Desktop com os containers centrais do Airflow e dependências](evidencias/docker_desktop_scheduler_containers.png)

A visão geral também mostra os serviços de banco, Redis Commander, o grupo de workers e o dashboard. Nessa captura, `airflow-dist-init` aparece parado; o estado foi registrado como exibido, sem inferir falha apenas pela cor do ícone:

![Visão geral dos containers no Docker Desktop](evidencias/docker_desktop_containers_overview.png)

## 4.2.1. Workers no Docker Desktop

Com o grupo `airflow-workers` expandido, a tela mostra cinco containers de worker em execução. Os IDs correspondem aos hostnames observados no Celery:

| Container | ID / hostname Celery |
|---|---|
| `airflow-worker-1` | `0a3092ea002e` |
| `airflow-worker-2` | `0a95d3270245` |
| `airflow-worker-3` | `411bcfdf09d2` |
| `airflow-worker-4` | `0267dba5787c` |
| `airflow-worker-5` | `e3dcb689536b` |

![Grupo airflow-workers expandido no Docker Desktop, com cinco containers em execução](evidencias/docker_desktop_workers_5.png)

## 4.3. Redes e comunicação entre os Compose

O Scheduler cria/usa a rede bridge externa `calango-net`; o Compose dos workers também aponta para essa rede:

```powershell
docker network inspect calango-net --format "Name={{.Name}} Driver={{.Driver}} Scope={{.Scope}} Containers={{len .Containers}}"
```

Saída observada:

```text
Network=calango-net Driver=bridge Scope=local Containers=11
```

A rede conter os serviços centrais, o PostgreSQL da aplicação e as réplicas de worker permite que os containers se comuniquem pelos nomes internos, como `redis`, `postgres` e `calango-postgres`.

## 4.4. Volumes e persistência

O Compose central declara volumes nomeados para os dados do PostgreSQL. Os caminhos verificados foram:

```powershell
docker volume inspect airflow-scheduler_postgres-data airflow-scheduler_calango-data --format "{{.Name}} -> {{.Mountpoint}}"
docker inspect airflow-postgres --format "Airflow DB mounts: {{range .Mounts}}{{.Name}} {{.Destination}}; {{end}}"
docker inspect calango-postgres --format "Calango DB mounts: {{range .Mounts}}{{.Name}} {{.Destination}}; {{end}}"
```

Saída observada:

```text
airflow-scheduler_postgres-data -> /var/lib/docker/volumes/airflow-scheduler_postgres-data/_data
airflow-scheduler_calango-data -> /var/lib/docker/volumes/airflow-scheduler_calango-data/_data
Airflow DB mounts: airflow-scheduler_postgres-data /var/lib/postgresql/data;
Calango DB mounts: airflow-scheduler_calango-data /var/lib/postgresql/data;
```

Para listar os volumes sem removê-los:

```powershell
docker volume ls
```

Não utilizar `docker compose down -v` nas etapas de desligamento; `-v` removeria volumes e dados persistidos.

## 4.5. Saúde do Airflow

### Endpoint de saúde e SchedulerJob

```powershell
# Consulta saúde do metadatabase, Scheduler e Triggerer.
Invoke-WebRequest -UseBasicParsing http://localhost:8080/health |
    Select-Object StatusCode, Content

# No container, usa o hostname real do processo para encontrar seu SchedulerJob.
docker exec airflow-scheduler sh -c 'airflow jobs check --job-type SchedulerJob --hostname "$HOSTNAME"'

# Estado reportado pelo healthcheck Docker.
docker inspect airflow-scheduler --format "Scheduler health={{.State.Health.Status}}"
docker inspect airflow-webserver --format "Webserver health={{.State.Health.Status}}"
docker inspect airflow-flower --format "Flower health={{.State.Health.Status}}"
```

Saídas observadas:

```text
Airflow health status: 200
{"metadatabase":{"status":"healthy"},
 "scheduler":{"status":"healthy"},
 "triggerer":{"status":"healthy"}}

Found one alive job.
Scheduler health=healthy
Webserver health=healthy
Flower health=healthy
```

### Banco de metadados e DAGs

```powershell
docker exec airflow-scheduler airflow db check
docker exec airflow-scheduler airflow dags list
docker exec airflow-scheduler airflow dags list-runs -d calango_fakestore_ingestion --output table
```

Saída do banco:

```text
Connection successful.
```

As DAGs do projeto apareceram na lista como `calango_fakestore_ingestion` e `calango_autoscaling_simulation`. Ambas estavam despausadas (`is_paused=False`). As execuções observadas da DAG de ingestão terminaram em `success`:

```text
calango_fakestore_ingestion | manual__2026-12-06T00:03:06+00:00 | success
calango_fakestore_ingestion | scheduled__2026-12-06T01:00:00+00:00 | success
calango_fakestore_ingestion | scheduled__2026-12-05T23:00:00+00:00 | success
```

## 4.6. Saúde do PostgreSQL e verificação dos dados

O ambiente utiliza dois bancos PostgreSQL separados: `airflow-postgres` contém metadados e resultados do executor; `calango-postgres` contém tabelas da ingestão.

```powershell
# Verifica se os dois servidores aceitam conexões.
docker exec airflow-postgres pg_isready -U airflow -d airflow
docker exec calango-postgres pg_isready -U calango_admin -d calango_api
```

Saída:

```text
/var/run/postgresql:5432 - accepting connections
/var/run/postgresql:5432 - accepting connections
```

Consulta das quantidades persistidas no banco da aplicação:

```powershell
# Lê somente o nome do usuário e do banco, sem imprimir a senha do .env.
$dbUser = (Get-Content .env | Where-Object { $_ -match '^CALANGO_POSTGRES_USER=' } |
    Select-Object -First 1).Split('=', 2)[1]
$dbName = (Get-Content .env | Where-Object { $_ -match '^CALANGO_POSTGRES_DB=' } |
    Select-Object -First 1).Split('=', 2)[1]

docker exec calango-postgres psql -U $dbUser -d $dbName -c `
    "SELECT 'users' AS recurso, count(*) AS registros FROM fakestore_users
     UNION ALL SELECT 'products', count(*) FROM fakestore_products
     UNION ALL SELECT 'carts', count(*) FROM fakestore_carts;"
```

Saída observada:

```text
 recurso  | registros
----------+-----------
 users    |        10
 products |        20
 carts    |         7
(3 rows)
```

## 4.7. Redis e Flower

```powershell
# PING do broker Redis usado pelo Celery.
docker exec airflow-redis redis-cli -n 0 ping

# Confere o tamanho da fila Celery default.
docker exec airflow-redis redis-cli -n 0 llen default

# HTTP GET da UI do Flower; usar GET, pois o endpoint pode recusar HEAD.
Invoke-WebRequest -UseBasicParsing http://localhost:5555/ |
    Select-Object StatusCode
```

Resultados observados:

```text
PONG
0
Flower GET status: 200
```

`llen` igual a zero representa a fila vazia no instante da consulta; não representa falha do broker.

Nas capturas de logs do Docker Desktop, o Redis Commander registra `getaddrinfo ENOTFOUND redis`, enquanto uma requisição de health do Webserver retorna HTTP 200. Esse erro indica uma falha de resolução do nome `redis` observada nos logs do Redis Commander; isoladamente, não comprova indisponibilidade do broker. As verificações anteriores de `redis-cli ping` e `celery inspect ping` foram bem-sucedidas em outro instante, portanto não eliminam a necessidade de revalidar o DNS se o erro persistir:

![Docker Desktop exibindo logs dos containers e resposta HTTP 200 do health do Webserver](evidencias/docker_desktop_logs_overview.png)

![Log do Redis Commander com erro de resolução DNS para redis](evidencias/docker_desktop_redis_commander_dns_error.png)

## 4.8. Verificação do Celery e dos workers

O comando `inspect ping` confirma que os workers respondem pelo broker. As tarefas ativas e reservadas também podem ser consultadas antes de um scale-down:

```powershell
$celeryApp = "airflow.providers.celery.executors.celery_executor.app"

docker exec airflow-scheduler celery --app $celeryApp inspect ping
docker exec airflow-scheduler celery --app $celeryApp inspect active
docker exec airflow-scheduler celery --app $celeryApp inspect reserved
```

Saída observada no ping:

```text
-> celery@91cbea3ca8fe: OK
        pong
-> celery@efb8bfcb9de1: OK
        pong
-> celery@0a3092ea002e: OK
        pong

3 nodes online.
```

Este resultado confirmou três workers Celery online, correspondendo às três réplicas do Compose naquele momento. As consultas `active` e `reserved` servem para confirmar o estado de trabalho de cada worker; o autoscaler faz as mesmas verificações antes de autorizar drenagem.

Para verificar a quantidade efetiva de containers e seus healthchecks:

```powershell
docker compose --env-file .env -f airflow-workers/docker-compose-workers-dynamic.yaml ps
```

O teste distribuído foi executado com cinco runs manuais da DAG `calango_autoscaling_simulation`. Cada run contém três tasks de captura; os cinco runs observados terminaram em `success`, sem runs em falha.

Na captura simultânea mais recente, o Celery confirmou cinco workers online e duas tasks ativas em cada worker, totalizando dez tasks em execução distribuída. A relação dos workers e das tasks retornada pelo `inspect active` está em `evidencias/flower_workers5_celery_active.txt`; o `inspect ping` posterior confirmou os cinco workers ainda online em `evidencias/flower_workers5_ping.txt`.

| Worker Celery | Tasks ativas observadas |
|---|---:|
| `celery@0267dba5787c` | 2 |
| `celery@0a3092ea002e` | 2 |
| `celery@0a95d3270245` | 2 |
| `celery@411bcfdf09d2` | 2 |
| `celery@e3dcb689536b` | 2 |
| **Total simultâneo** | **10** |

Os nomes e IDs dos cinco containers vistos no Docker Desktop estão correlacionados aos hostnames Celery na subseção 4.2.1; assim, a evidência confirma tanto os containers ativos quanto a distribuição de tasks entre workers diferentes.

## 4.9. Verificação da escala automática

Iniciar o processo de autoscaling em um terminal:

```powershell
uv run python -m autoscaling.controller
```

Em outro terminal, gerar cinco execuções para representar o pico:

```powershell
1..5 | ForEach-Object {
    docker exec airflow-scheduler airflow dags trigger calango_autoscaling_simulation
}
```

Durante o teste, o log do controlador mostrou:

```text
Métricas: pendentes=7, ativas=4, reservadas=0, workers=2.
Decisão: scale_up — Fila com 7 mensagens pendentes.
Solicitando escala para 3 workers.

Métricas: pendentes=3, ativas=4, reservadas=0, workers=3.
Decisão: scale_up — Fila com 3 mensagens pendentes.
Solicitando escala para 4 workers.
```

Depois que a fila e as tasks ficaram ociosas durante a estabilização, o log registrou:

```text
Métricas: pendentes=0, ativas=0, reservadas=0, workers=4.
Decisão: scale_down — Sistema ocioso pelo período de estabilização.
Iniciando drenagem do worker celery@783bcf28f82d.
Worker celery@783bcf28f82d drenado com sucesso em 0.0s.
Container airflow-workers-airflow-worker-4 removido após solicitação de parada.
Solicitando escala para 3 workers.
```

O teste confirma que a redução só foi solicitada com zero tasks pendentes, ativas e reservadas, e que o controlador drenou o worker antes de removê-lo.

## 4.10. Testes automatizados e resultado

Executar a suíte do projeto a partir da raiz:

```powershell
uv run pytest tests -q
```

Saída observada:

```text
141 passed in 2.68s
```

Execuções reproduzidas em 06/12/2026 e saídas da revalidação:

| Escopo | Comando | Resultado | Evidência |
|---|---|---:|---|
| Autoscaling | `uv run pytest tests/scaling -q` | 126 aprovados | `evidencias/tests_scaling_suite_20261206.txt` |
| Cliente FakeStore | `uv run pytest tests/api -q` | 12 aprovados | `evidencias/tests_api_suite_20261206.txt` |
| Gerador do relatório PDF | `uv run pytest tests/test_generate_report_pdf.py -q` | 3 aprovados | `evidencias/tests_full_suite_20261206_revalidated.txt` |
| Suíte completa | `uv run pytest tests -q` | 141 aprovados | `evidencias/tests_full_suite_20261206_revalidated.txt` |

Os 126 testes de `tests/scaling`, os 12 testes de `tests/api` e os 3 testes do gerador PDF correspondem aos 141 testes da suíte completa. O arquivo [tests/api/test_fakestore_client.py](tests/api/test_fakestore_client.py) usa uma sessão HTTP simulada: cobre os três recursos (usuários, produtos e carrinhos), respostas inválidas, timeout, falha de conexão, erro HTTP, validação de parâmetros e fechamento da sessão. Essa suíte não substitui a verificação real da API descrita na seção 10.8.

Nos testes de configuração, [tests/scaling/test_config.py](tests/scaling/test_config.py) verifica valores padrão e customizados, limites e arquivos Compose ausentes. [tests/scaling/test_docker_monitor.py](tests/scaling/test_docker_monitor.py) verifica filtros/labels do Compose, estado e saúde de containers e propagação de erros com cliente Docker simulado; seus testes unitários, isoladamente, não substituem as verificações de containers reais do capítulo 4.

Além da suíte completa, o histórico de execução dos módulos de autoscaling registra estes resultados específicos:

| Teste específico | Resultado registrado | Observação |
|---|---:|---|
| Controller com cobertura | 27 aprovados, 100% | Inclui os casos de snapshot incompleto e ausência de workers ativos. |
| Política de escala e WorkerDrainer | 18 aprovados | Execução conjunta: 11 testes de política e 7 de draining. |
| DockerScaler com cobertura | 14 aprovados, 100% | Dependências Docker simuladas; não comprova, por si só, criação ou remoção real de containers. |
| RedisMonitor com cobertura | 8 aprovados, 100% | Inclui falhas de conexão e consulta da fila. |
| WorkerMonitor | 8 aprovados | Execução específica registrada para identificação e inspeção de workers. |

Esses resultados são execuções específicas anteriores, não devem ser somados aos 141 testes da suíte completa. O histórico também registra uma suíte global anterior do pacote `autoscaling` com 119 aprovados e 90,29% de cobertura; a decomposição por arquivo anotada naquela execução soma 107, portanto não é apresentada como total atual. A ressalva histórica sobre uma versão sobrescrita de `test_docker_monitor.py` refere-se àquela revisão antiga: o arquivo atual contém testes próprios do `DockerMonitor` e está incluído na execução de 126 testes de `tests/scaling` acima.

O histórico anexado registra verificações anteriores de `ruff check`, `ruff format --check` e compilação de `controller.py` e `worker_drainer.py` sem erros. Na revalidação atual, `uv run ruff check autoscaling tests src scripts` passou; `uv run ruff format --check autoscaling tests src scripts` apontou uma formatação pendente em `scripts/trigger_calango_dag.py` (os outros 30 arquivos verificados estavam formatados). Esse script auxiliar não foi usado nas execuções de carga descritas aqui e não foi alterado.

Os testes verificam regras de escala, falhas de conexão, limites, drenagem segura, tasks ativas/reservadas e tratamento de erros. Eles complementam os testes operacionais anteriores, que consultam os serviços Docker realmente em execução.

# 5. Execução inicial com três workers

## 5.1. Carga inicial limitada a três workers

O comando registrado para a inicialização usa `airflow-workers/docker-compose-workers-dynamic.yaml` e define três réplicas com `--scale`. Portanto, o que se comprova nesta etapa é a capacidade inicial limitada a três workers, não o uso da definição estática com três serviços nomeados. A configuração estática apresentada na seção 3.3 é uma alternativa disponível no repositório, mas não há saída preservada que comprove sua execução nesta etapa.

Comando:

```powershell
docker compose --env-file .env -f airflow-workers/docker-compose-workers-dynamic.yaml up -d --scale airflow-worker=3
```

Saída observada:

```text
Container airflow-workers-airflow-worker-1 Running
Container airflow-workers-airflow-worker-2 Creating
Container airflow-workers-airflow-worker-3 Creating
Container airflow-workers-airflow-worker-2 Started
Container airflow-workers-airflow-worker-3 Started
```

# 6. Interrupção e remoção dos workers

Antes da remoção, a inspeção Celery confirmou um worker online e nenhuma task ativa ou reservada. Em seguida, foi executado o comando abaixo para interromper e remover todos os containers do Compose dinâmico de workers:

```powershell
docker compose --env-file .env -f airflow-workers/docker-compose-workers-dynamic.yaml down
```

Saída da execução complementar de confirmação:

```text
Container airflow-workers-airflow-worker-1 Stopping
Container airflow-workers-airflow-worker-1 Stopped
Container airflow-workers-airflow-worker-1 Removing
Container airflow-workers-airflow-worker-1 Removed
Verificacao: nenhum container do projeto airflow-workers permanece.
airflow-scheduler Up About an hour (healthy)
Servicos centrais preservados.
```

A saída integral foi preservada em [evidencias/workers_down_20261206.txt](evidencias/workers_down_20261206.txt). Esta confirmação foi coletada depois das evidências históricas de escala: naquele momento havia um worker ativo, sem tasks em execução ou reservadas. O comando removeu os workers sem remover Scheduler, Webserver, Redis ou bancos. Ela complementa a evidência histórica de scale-down de cinco para dois da seção 7.3, sem alterar a afirmação de que o registro inicial com três workers usou o Compose dinâmico.

# 7. Workers dinâmicos

## 7.1. Configuração dinâmica

O serviço `airflow-worker` é replicado por meio da opção `--scale`:

```yaml
services:
  airflow-worker:
    image: "apache/airflow:${AIRFLOW_VERSION:-2.10.3}"
    command: celery worker -q default
    stop_grace_period: "${CELERY_WORKER_SHUTDOWN_TIMEOUT:-300}s"
    networks:
      - calango-net

networks:
  calango-net:
    external: true
    name: calango-net
```

## 7.2. Levantamento com cinco workers

Comando:

```powershell
docker compose --env-file .env -f airflow-workers/docker-compose-workers-dynamic.yaml up -d --no-recreate --scale airflow-worker=5
```

Saída observada:

```text
Container airflow-workers-airflow-worker-1 Running
Container airflow-workers-airflow-worker-2 Running
Container airflow-workers-airflow-worker-3 Running
Container airflow-workers-airflow-worker-5 Creating
Container airflow-workers-airflow-worker-4 Creating
Container airflow-workers-airflow-worker-4 Started
Container airflow-workers-airflow-worker-5 Started
```

Todos os cinco containers foram mostrados pelo comando `ps` e chegaram ao estado `healthy` nas verificações posteriores.

## 7.3. Redução para dois workers sem derrubar os serviços

Comando:

```powershell
docker compose --env-file .env -f airflow-workers/docker-compose-workers-dynamic.yaml up -d --scale airflow-worker=2
```

Saída observada:

```text
Container airflow-workers-airflow-worker-1 Running
Container airflow-workers-airflow-worker-2 Running
Container airflow-workers-airflow-worker-5 Stopping
Container airflow-workers-airflow-worker-4 Stopping
Container airflow-workers-airflow-worker-3 Stopping
Container airflow-workers-airflow-worker-5 Removed
Container airflow-workers-airflow-worker-4 Removed
Container airflow-workers-airflow-worker-3 Removed
2 nodes online.
Online nodes counted: 2
```

O trecho corresponde à execução registrada em [evidencias/workers_scale_2.txt](evidencias/workers_scale_2.txt): três containers foram interrompidos e removidos durante a redução, e a inspeção Celery confirmou dois nós online. Essa saída é posterior às evidências de três e cinco workers; as diferenças representam as etapas de escala, não estados simultâneos.

Serviços restantes:

```text
NAME                               STATUS
airflow-workers-airflow-worker-1   Up (healthy)
airflow-workers-airflow-worker-2   Up (healthy)
```

# 8. Escala automática

## 8.1. Arquivos utilizados

- `autoscaling/config.py`;
- `autoscaling/controller.py`;
- `autoscaling/redis_monitor.py`;
- `autoscaling/worker_monitor.py`;
- `autoscaling/docker_monitor.py`;
- `autoscaling/scaling_policy.py`;
- `autoscaling/worker_drainer.py`;
- `autoscaling/docker_scaler.py`.

Comando para iniciar o controlador:

```powershell
uv run python -m autoscaling.controller
```

## 8.2. Informação usada para decidir

A abordagem escolhida utiliza o tamanho da fila Redis, o número de tasks ativas e reservadas no Celery e a quantidade de containers Docker em execução.

O limite configurado é:

- mínimo: 1 worker;
- máximo: 5 workers;
- threshold de aumento: 2 tarefas pendentes;
- threshold de redução: 0 tarefas pendentes;
- estabilização: 3 ciclos consecutivos;
- intervalo de monitoramento: 10 segundos;
- cooldown: 30 segundos.

Os valores estão definidos no módulo `config.py` e podem ser configurados pelas variáveis `AUTOSCALER_*`.

## 8.3. Política de aumento

O aumento ocorre quando:

- há pelo menos 2 mensagens pendentes na fila; e
- a quantidade atual é menor que cinco.

Cada operação solicita mais um worker.

Trecho da política:

```python
if (
    pending_tasks >= config.scale_up_threshold
    and current_workers < config.max_workers
):
    return ScalingDecision(
        action="scale_up",
        current_workers=current_workers,
        target_workers=current_workers + 1,
        reason=(
            f"Fila com {pending_tasks} mensagens pendentes. "
            "Adicionando um worker."
        ),
    )
```

## 8.4. Política de redução segura

A redução só ocorre quando:

- não existem mensagens pendentes;
- não existem tasks ativas;
- não existem tasks reservadas;
- a ociosidade foi observada durante o período de estabilização;
- a quantidade atual é maior que o mínimo.

Antes da remoção, o controlador cancela o consumo de novas mensagens no worker selecionado e aguarda a conclusão das tasks já ativas e reservadas.

Trecho da drenagem:

```python
cancel_result = self.app.control.cancel_consumer(
    self.config.queue_name,
    destination=[worker],
    reply=True,
)

while True:
    active_count, reserved_count = task_counts
    if active_count == 0 and reserved_count == 0:
        return DrainResult(
            worker=worker,
            drained=True,
            elapsed_seconds=elapsed,
            reason="Worker sem tarefas ativas ou reservadas.",
        )
```

O container é removido com `stop(timeout=300)`, sem `force=True`, permitindo o encerramento normal após a drenagem.

## 8.5. Alternativas consideradas

Alternativas analisadas:

- manter workers fixos, descartada pela ociosidade fora do pico;
- aumentar pela quantidade de execuções do Scheduler, considerada insuficiente porque não mede diretamente a fila;
- reduzir imediatamente após a queda da fila, descartada por causar remoção durante tasks reservadas;
- aumentar por CPU ou memória do container, descartada como métrica isolada porque não representa diretamente a demora da fila Celery;
- usar fila Redis + estado Celery + Docker, escolhida por representar demanda, trabalho em execução e capacidade real.

# 9. Simulação do pico

## 9.1. DAG de carga

Arquivo: `calango_autoscaling_simulation.py`.

Cada execução cria três tasks independentes. Cada task aguarda 20 segundos e registra o hostname do worker:

```python
DURATION_SECONDS = 20
RESOURCES = ("users", "products", "carts")

@task
def simular_captura(recurso: str) -> dict[str, str | int]:
    worker = socket.gethostname()
    logger.info(
        "INÍCIO | recurso=%s | worker=%s",
        recurso,
        worker,
    )
    time.sleep(DURATION_SECONDS)
    return {
        "recurso": recurso,
        "worker": worker,
        "duracao_segundos": DURATION_SECONDS,
    }

for recurso in RESOURCES:
    simular_captura.override(task_id=f"captura_{recurso}")(recurso)
```

## 9.2. Disparo de cinco execuções simultâneas

Comando usado para criar cinco execuções com identificadores e datas lógicas distintos:

```powershell
$base = [DateTime]::UtcNow
for ($i = 1; $i -le 5; $i++) {
    $runId = "flower_workers5_$($base.ToString('yyyyMMddTHHmmssZ'))_$($i.ToString('00'))"
    $execDate = $base.AddSeconds($i).ToString('yyyy-MM-ddTHH:mm:ssZ')
    docker exec airflow-scheduler airflow dags trigger `
        --exec-date $execDate --run-id $runId --output json `
        calango_autoscaling_simulation
}
```

Datas lógicas e `run_id` únicos evitam colisões no metadatabase. Cada DAG contém três tasks independentes; portanto, cinco execuções produzem 15 tasks.

Resultado do lote `flower_workers5_20261206T033906Z`:

```text
flower_workers5_20261206T033906Z_01 | success
flower_workers5_20261206T033906Z_02 | success
flower_workers5_20261206T033906Z_03 | success
flower_workers5_20261206T033906Z_04 | success
flower_workers5_20261206T033906Z_05 | success
```

O JSON com início, término e estado dos cinco runs está em `evidencias/flower_workers5_run_status.json`. Durante o pico, o Flower e o Celery mostraram os mesmos cinco workers processando tasks, sem falhas; após a captura, os cinco runs terminaram em `success`.

## 9.3. Crescimento automático observado

O log do controlador confirma que a escala automática chegou ao limite de cinco workers. A aplicação registra suas mensagens de logging em `stderr`; por isso, a evidência está em `evidencias/autoscaler_controller.stderr.log` (o arquivo `autoscaler_controller.stdout.log` está vazio).

```text
03:22:19 | pendentes=11, ativas=4, reservadas=0, workers=2 | escala solicitada para 3
03:22:50 | pendentes=10, ativas=6, reservadas=0, workers=3 | escala solicitada para 4
03:23:21 | pendentes=5,  ativas=6, reservadas=0, workers=4 | escala solicitada para 5
03:23:52 | pendentes=0,  ativas=6, reservadas=0, containers=5 | escala confirmada; redução bloqueada enquanto havia tasks ativas
03:24:23 | pendentes=0,  ativas=0, reservadas=0, workers Celery online=5
```

Assim, a execução automática documentada aumentou de dois para cinco workers. A fila chegou a zero antes de as tasks terminarem; o controlador manteve os cinco workers enquanto havia seis tasks ativas, sem solicitar redução prematura.

## 9.4. Diminuição automática observada

Com fila, tasks ativas e tasks reservadas zeradas após a estabilização, o controlador drenou e removeu um worker por vez:

```text
03:25:24 | workers=5 -> 4 | worker drenado; ativas=0, reservadas=0
03:25:57 | workers=4 -> 3 | worker drenado; ativas=0, reservadas=0
03:26:30 | workers=3 -> 2 | worker drenado; ativas=0, reservadas=0
03:27:04 | workers=2 -> 1 | solicitação registrada após drenagem; confirmação não consta no fim do log
```

O log histórico acima comprova a redução de cinco para dois workers, com drenagem e contadores zerados antes de cada remoção. Naquele registro, a solicitação de dois para um ainda não tinha confirmação preservada. Uma verificação posterior concluiu essa redução e confirmou o mínimo de um worker, conforme os logs e a saída de terminal da seção 11.6.

# 10. Testes do ambiente

## 10.1. Testes automatizados

Comando:

```powershell
uv run pytest tests -q
```

Saída:

```text
141 passed in 2.68s
```

Saída da revalidação e resultados por grupo: `evidencias/tests_full_suite_20261206_revalidated.txt`. O arquivo `evidencias/tests_full_suite_20261206.txt` contém a execução anterior, com 138 testes, antes da inclusão dos dois casos adicionais do gerador PDF.

## 10.2. Descoberta das DAGs

Comando:

```powershell
docker exec airflow-scheduler airflow dags list
```

DAGs do projeto:

```text
calango_autoscaling_simulation
calango_fakestore_ingestion
example_distributed_celery
example_distributed_celery_fixed_sleep
example_distributed_celery_stress
```

## 10.3. Ativação das DAGs

Comando e saída:

```powershell
docker exec airflow-scheduler airflow dags unpause calango_fakestore_ingestion
docker exec airflow-scheduler airflow dags unpause calango_autoscaling_simulation
```

```text
calango_fakestore_ingestion | False
calango_autoscaling_simulation | False
```

O valor `False` na coluna `is_paused` confirma que ambas estavam despausadas.

## 10.4. Execuções da DAG de ingestão

Saída obtida:

```text
calango_fakestore_ingestion | manual__2026-12-06T00:03:06+00:00 | success
calango_fakestore_ingestion | scheduled__2026-12-06T01:00:00+00:00 | success
calango_fakestore_ingestion | scheduled__2026-12-05T23:00:00+00:00 | success
```

## 10.5. Comunicação com Redis

Comando e saída:

```powershell
docker exec airflow-redis redis-cli -n 0 llen default
```

```text
0
```

## 10.6. Saúde dos bancos PostgreSQL

Comandos e saída:

```text
/var/run/postgresql:5432 - accepting connections
/var/run/postgresql:5432 - accepting connections
```

## 10.7. Workers registrados no Celery

Comando:

```powershell
docker exec airflow-scheduler celery --app airflow.providers.celery.executors.celery_executor.app inspect ping
```

Saída inicial:

```text
-> celery@0a3092ea002e: OK
        pong

1 node online.
```

Na captura posterior com cinco réplicas, o `inspect ping` retornou cinco workers online; a saída completa está em `evidencias/flower_workers5_ping.txt`. Durante a carga, `inspect active` confirmou duas tasks por worker, conforme registrado na seção 4.8.

## 10.8. Testes reais da API e integridade do PostgreSQL

Além dos testes unitários simulados, foi executado o script [scripts/test_fakestore_connection.py](scripts/test_fakestore_connection.py), que chama os três endpoints por meio do cliente usado pelo pipeline:

```powershell
uv run python scripts/test_fakestore_connection.py
```

Trecho executado pelo script:

```python
with FakeStoreClient() as client:
    resources = {
        "Usuários": client.get_users(),
        "Produtos": client.get_products(),
        "Carrinhos": client.get_carts(),
    }
```

Saída:

```text
Conexão com a FakeStore API validada.
Usuários: 10 registros recebidos.
Produtos: 20 registros recebidos.
Carrinhos: 7 registros recebidos.
```

A saída completa está em `evidencias/fakestore_connection_test_20261206.txt`. Este teste consulta a API externa real; os testes de `tests/api`, por outro lado, usam respostas simuladas.

Para verificar as tabelas de destino, foi executado [scripts/verify_calango_marketplace.py](scripts/verify_calango_marketplace.py). O script executa `SELECT COUNT(*)` nas três tabelas e consulta a identificação da conexão:

```powershell
uv run python scripts/verify_calango_marketplace.py
```

Trecho da consulta:

```python
for table in ("fakestore_users", "fakestore_products", "fakestore_carts"):
    cursor.execute(f"SELECT COUNT(*) FROM {table}")
    count = cursor.fetchone()[0]
```

```text
fakestore_users: 10 registros
fakestore_products: 20 registros
fakestore_carts: 7 registros
Banco: calango_api
Usuário: calango_admin
Transação somente leitura: off
```

O resultado está em `evidencias/calango_postgres_verification_20261206.txt`. Embora a configuração da sessão informe `off` para `transaction_read_only`, o script executa somente consultas `SELECT`; não altera os dados.

### 10.8.1. Persistência dos dados da FakeStore

A FakeStore API é a fonte externa; ela não é um banco PostgreSQL. A DAG `calango_fakestore_ingestion` consulta `/users`, `/products` e `/carts` e faz `INSERT ... ON CONFLICT ... DO UPDATE` nas tabelas do banco `calango_api`. Para comprovar linhas, payloads JSON e horário da última gravação, foi executada a consulta diretamente no container `calango-postgres`:

```powershell
docker exec calango-postgres psql -U calango_admin -d calango_api -P pager=off -c `
    "SELECT 'users' AS resource, COUNT(*) AS rows, COUNT(payload) AS payload_rows,
            MAX(ingested_at) AS latest_ingested_at FROM fakestore_users
     UNION ALL SELECT 'products', COUNT(*), COUNT(payload), MAX(ingested_at)
            FROM fakestore_products
     UNION ALL SELECT 'carts', COUNT(*), COUNT(payload), MAX(ingested_at)
            FROM fakestore_carts;"
```

Saída:

```text
 resource | rows | payload_rows |      latest_ingested_at
 users    |   10 |           10 | 2026-12-06 04:00:03.271221+00
 products |   20 |           20 | 2026-12-06 04:00:03.987371+00
 carts    |    7 |            7 | 2026-12-06 04:00:03.349617+00
```

Em todas as três tabelas, a quantidade de `payload` não nulo é igual ao total de linhas. Os horários são compatíveis com a execução da DAG registrada às 04:00 UTC. A saída completa está em `evidencias/postgres_fakestore_persistence_20261206.txt`.

### 10.8.2. Persistência das execuções no PostgreSQL de metadados do Airflow

O container `airflow-postgres` é outro banco: guarda `dag_run` e `task_instance` do Airflow. A verificação de conexão foi executada com:

```powershell
docker exec airflow-scheduler airflow db check
```

Resultado: `Connection successful.` O comando também emitiu um `FutureWarning` informando que a chave `[core/sql_alchemy_conn]` está obsoleta; o aviso não impediu a conexão. A saída está em `evidencias/airflow_metadata_db_check_20261206.txt`.

A consulta seguinte lê os registros de execução persistidos para as DAGs de ingestão e simulação:

```powershell
docker exec airflow-postgres psql -U airflow -d airflow -P pager=off -c `
    "SELECT dag_id, run_id, state, start_date, end_date
     FROM dag_run
     WHERE dag_id IN ('calango_fakestore_ingestion', 'calango_autoscaling_simulation')
     ORDER BY start_date DESC NULLS LAST
     LIMIT 12;"
```

Entre os resultados está a execução `calango_fakestore_ingestion | scheduled__2026-12-06T03:00:00+00:00 | success`, além dos cinco runs `flower_workers5_20261206T033906Z_01..05` da DAG de simulação, todos em `success`. O resultado completo está em `evidencias/airflow_metadata_dag_runs_20261206.txt`.

Como conferência pela CLI do Airflow, também foi executado:

```powershell
docker exec airflow-scheduler airflow dags list-runs -d calango_fakestore_ingestion --output table
```

A saída está em `evidencias/airflow_ingestion_runs_20261206.txt`.

Trecho da saída do PostgreSQL de metadados:

```text
calango_fakestore_ingestion    | scheduled__2026-12-06T03:00:00+00:00 | success
calango_autoscaling_simulation | flower_workers5_20261206T033906Z_01  | success
calango_autoscaling_simulation | flower_workers5_20261206T033906Z_02  | success
calango_autoscaling_simulation | flower_workers5_20261206T033906Z_03  | success
calango_autoscaling_simulation | flower_workers5_20261206T033906Z_04  | success
calango_autoscaling_simulation | flower_workers5_20261206T033906Z_05  | success
```

Para confirmar também o estado das tasks da última execução de ingestão bem-sucedida:

```sql
WITH latest AS (
    SELECT dag_id, run_id
    FROM dag_run
    WHERE dag_id = 'calango_fakestore_ingestion' AND state = 'success'
    ORDER BY start_date DESC NULLS LAST
    LIMIT 1
)
SELECT ti.dag_id, ti.run_id, ti.task_id, ti.state, ti.start_date, ti.end_date
FROM task_instance ti
JOIN latest USING (dag_id, run_id)
ORDER BY ti.task_id;
```

Trecho da saída da consulta às `task_instance`:

```text
calango_fakestore_ingestion | scheduled__2026-12-06T03:00:00+00:00 | capturar_carrinhos | success
calango_fakestore_ingestion | scheduled__2026-12-06T03:00:00+00:00 | capturar_produtos  | success
calango_fakestore_ingestion | scheduled__2026-12-06T03:00:00+00:00 | capturar_usuarios  | success
```

Os horários das tasks coincidem com os `ingested_at` apresentados acima. A saída está em `evidencias/airflow_ingestion_task_instances_20261206.txt`. A DAG `calango_autoscaling_simulation` persiste no metadatabase seus runs, tasks e pequenos XComs de simulação; ela não grava dados de negócio nas tabelas `fakestore_*`.

## 10.9. Verificações estáticas do código da implementação

Comandos executados nos diretórios do autoscaler, código-fonte, testes e scripts:

```powershell
uv run ruff check autoscaling tests src scripts
uv run ruff format --check autoscaling tests src scripts
```

O `ruff check` passou (`All checks passed!`). O `ruff format --check` encontrou uma exceção: `scripts/trigger_calango_dag.py` precisa de formatação; os outros 30 arquivos do escopo passaram. As saídas completas estão em `evidencias/ruff_check_core_20261206.txt` e `evidencias/ruff_format_core_20261206.txt`. Não foi feita alteração nesse script, pois ele não foi usado nos testes de carga documentados.

# 11. Evidências visuais obrigatórias

As capturas abaixo foram feitas nas UIs locais, conferidas visualmente e salvas na pasta `evidencias/`.

## 11.1. Airflow: Graph da ingestão

Execução `success` da DAG `calango_fakestore_ingestion`. As três tasks aparecem em verde no Graph:

![Graph da DAG calango_fakestore_ingestion com as três tasks em success](evidencias/airflow_ingestion_graph.png)

## 11.2. Flower: três workers online

O filtro `Online` mostra três workers conectados. A coluna `Active` indica zero tasks em execução no instante da captura:

![Flower mostrando três workers online](evidencias/flower_workers_online.png)

## 11.3. Flower: escala para cinco e redução para dois workers

As capturas mostram os cinco workers online e, após a redução sem derrubar os serviços centrais, os dois workers online. Nesses snapshots de capacidade, a coluna `Active` estava zerada porque não havia tasks em execução naquele instante:

<img src="evidencias/flower_workers_5_report.png" alt="Flower com cinco workers online" style="width:79mm; height:auto; margin:8px auto;">

<img src="evidencias/flower_workers_2_report.png" alt="Flower com dois workers online após a redução" style="width:79mm; height:auto; margin:8px auto;">

## 11.4. Flower e Celery: cinco workers processando simultaneamente

Durante o pico simulado, cada um dos cinco workers estava online e executando duas tasks ao mesmo tempo. O total observado no Flower foi de dez tasks ativas. O enquadramento exibe as colunas `Worker`, `Status` e `Active`:

<img src="evidencias/flower_workers_5_busy_report.png" alt="Flower mostrando cinco workers diferentes online, cada um com duas tasks ativas" style="width:79mm; height:auto; margin:8px auto;">

O terminal confirma os mesmos cinco hostnames e as tasks atribuídas a cada worker:

```text
celery@0267dba5787c: 2 tasks ativas
celery@0a3092ea002e: 2 tasks ativas
celery@0a95d3270245: 2 tasks ativas
celery@411bcfdf09d2: 2 tasks ativas
celery@e3dcb689536b: 2 tasks ativas
5 nodes online; 10 tasks ativas no total.
```

Saída completa do `inspect active`: `evidencias/flower_workers5_celery_active.txt`. A confirmação de conectividade posterior (`inspect ping`) está em `evidencias/flower_workers5_ping.txt`. Os cinco runs terminaram sem falha, conforme `evidencias/flower_workers5_run_status.json`.

## 11.5. Airflow: Graph da simulação de carga

O Graph abaixo registra as três tasks de captura como `success` durante a simulação de carga. As capturas individuais mostram os estados dos runs e tasks; não há task em falha:

![Graph da simulação com captura de usuários, produtos e carrinhos em success](evidencias/airflow_stress_success_graph_cropped.png)

A captura original, sem recorte, foi preservada em `evidencias/airflow_stress_success_graph.png`.

## 11.6. Escala automática até o mínimo de um worker

Com a fila vazia e sem tasks ativas ou reservadas, foi executado o controlador real (`AutoscalerController.run_once`) até atingir o limite mínimo configurado. O ciclo encerrou após confirmar um worker online. A redução respeitou três observações consecutivas de ociosidade e drenou cada worker antes de removê-lo.

Trecho do laço usado para esta verificação:

```python
config = AutoscalerConfig.from_env()

with AutoscalerController(config) as controller:
    while True:
        state = controller.run_once()

        if (
            state["current_workers"] == config.min_workers
            and state["pending_tasks"] == 0
            and state["active_tasks"] == 0
            and state["reserved_tasks"] == 0
        ):
            break

        time.sleep(config.check_interval)
```

Resumo das quatro reduções registradas no log:

| Redução | Estado observado antes de drenar | Resultado |
|---|---|---|
| 5 → 4 | 0 pendentes, 0 ativas, 0 reservadas | Worker 5 drenado e removido |
| 4 → 3 | 0 pendentes, 0 ativas, 0 reservadas | Worker 4 drenado e removido |
| 3 → 2 | 0 pendentes, 0 ativas, 0 reservadas | Worker 3 drenado e removido |
| 2 → 1 | 0 pendentes, 0 ativas, 0 reservadas | Worker 2 drenado e removido |

Ao final, o terminal registrou:

```text
Métricas: pendentes=0, ativas=0, reservadas=0, workers=1.
Decisão: hold — Limite mínimo de workers atingido.
Resultado confirmado: 1 worker online; fila, tasks ativas e reservadas zeradas.
```

O registro integral das decisões, drenagens e comandos Compose está em `evidencias/autoscaler_minimum_workers_20261206.log`. A verificação independente posterior confirmou um container saudável, fila Redis `default` com tamanho `0`, um worker Celery online (`pong`) e listas `active`/`reserved` vazias; sua saída completa está em `evidencias/autoscaler_minimum_workers_verification_20261206.txt`.

## 11.7. Evidências registradas

As capturas da tela **Containers** do Docker Desktop fornecidas nesta conversa foram incluídas no capítulo 4: serviços centrais, visão geral, cinco workers e os logs relevantes. Elas complementam o Graph de ingestão, o Graph da simulação, as capturas Flower e as saídas de terminal.

O aviso `ENOTFOUND redis` visível no log do Redis Commander foi mantido no relatório, sem ocultá-lo nem tratá-lo como falha comprovada do broker.

# 12. Relatório em PDF

O PDF final foi gerado a partir deste Markdown pelo script `scripts/generate_report_pdf.py`, que detecta os títulos de nível 1 e 2 para montar o sumário automático na segunda página, calcula a paginação do sumário e inclui a numeração no rodapé à direita. O script converte o conteúdo com Python-Markdown, transforma blocos Mermaid `flowchart LR` em SVG local e aplica o estilo A4 ao exportar pelo Microsoft Edge headless. A renderização do diagrama não depende de um serviço externo. Para repetir a geração, instale o grupo opcional com `uv sync --inexact --group pdf` e execute `uv run --no-sync python scripts/generate_report_pdf.py "Relatorio atividade2.md"` na raiz do repositório. O PDF resultante é `Relatorio atividade2.pdf` e inclui as capturas visuais, o Graph da simulação, os trechos de terminal e os testes documentados no capítulo 10.

# 13. Fontes e referências

## 13.1. Repositório do código-fonte

O código completo do projeto, incluindo DAGs, arquivos Docker Compose, autoscaler, testes e evidências versionadas, pode ser acessado no repositório GitHub:

**Repositório:** [Airflow-Distribuido-Calango-Investimentos](https://github.com/igbarretoIB/Airflow-Distribuido-Calango-Investimentos)  
**Branch consultada:** `master`  
**Acesso em:** 06 dez. 2026.

## 13.2. Estrutura principal do repositório

A árvore abaixo destaca os diretórios e arquivos principais. Arquivos locais de ambiente (`.env`), caches, logs gerados e arquivos binários intermediários foram omitidos. A pasta `evidencias/` contém as capturas e saídas usadas no relatório.

```text
Airflow-Distribuido-Calango-Investimentos/
|-- airflow-scheduler/
|   |-- dags/
|   |   |-- calango_autoscaling_simulation.py
|   |   |-- calango_fakestore_ingestion.py
|   |   |-- example_distributed.py
|   |   |-- example_distributed_2.py
|   |   `-- example_distributed_stress.py
|   |-- plugins/
|   |   `-- validar_produtos_operator.py
|   `-- docker-compose-scheduler.yaml
|-- airflow-workers/
|   |-- docker-compose-workers-dynamic.yaml
|   `-- docker-compose-workers.yaml
|-- autoscaling/
|   |-- config.py
|   |-- controller.py
|   |-- docker_monitor.py
|   |-- docker_scaler.py
|   |-- redis_monitor.py
|   |-- scaling_policy.py
|   |-- worker_drainer.py
|   `-- worker_monitor.py
|-- dashboard/
|   |-- app.py
|   |-- assets/
|   |-- components/
|   |-- pages/
|   `-- services/
|-- docs/
|   |-- guia_do_usuario.md
|   |-- mkdocs.yml
|   `-- ...
|-- evidencias/
|   `-- capturas, logs e saídas de testes
|-- fake_store_api/
|   |-- app.py
|   `-- Dockerfile
|-- scripts/
|   |-- generate_coverage.py
|   |-- test_fakestore_connection.py
|   |-- trigger_calango_dag.py
|   `-- verify_calango_marketplace.py
|-- sql/
|   |-- calango_marketplace.sql
|   `-- init.sql
|-- src/
|   |-- api/
|   |   `-- fakestore_client.py
|   |-- database/
|   |-- monitoring/
|   |-- notifications/
|   `-- utils/
|-- tests/
|   |-- api/
|   |   `-- test_fakestore_client.py
|   `-- scaling/
|       |-- test_config.py
|       |-- test_controller.py
|       |-- test_docker_monitor.py
|       |-- test_docker_scaler.py
|       |-- test_redis_monitor.py
|       |-- test_scaling_policy.py
|       |-- test_worker_drainer.py
|       `-- test_worker_monitor.py
|-- .env.example
|-- .gitignore
|-- .python-version
|-- pyproject.toml
|-- uv.lock
|-- Relatorio atividade2.md
`-- Relatorio atividade2.pdf
```

O `README.md` deste guia e as últimas atualizações do relatório estão na cópia local de trabalho. Para que também apareçam na árvore publicada do GitHub, as alterações precisam ser enviadas ao repositório.

## 13.3. Outras fontes consultadas

1. **FakeStore API.** Documentação dos endpoints de usuários, produtos e carrinhos utilizados como fonte dos dados. Disponível em: <https://fakestoreapi.com/docs>. Acesso em: 06 dez. 2026.
2. **Apache Airflow 2.10.3 — Celery Executor.** Documentação de referência para execução distribuída com Celery. Disponível em: <https://airflow.apache.org/docs/apache-airflow/2.10.3/core-concepts/executor/celery.html>. Acesso em: 06 dez. 2026.
3. **Apache Airflow 2.10.3 — TaskFlow API.** Documentação de referência para declaração de DAGs e tasks com decorators. Disponível em: <https://airflow.apache.org/docs/apache-airflow/2.10.3/tutorial/taskflow.html>. Acesso em: 06 dez. 2026.
4. **Docker Compose.** Documentação de referência para configuração e execução dos serviços e réplicas dos workers. Disponível em: <https://docs.docker.com/compose/>. Acesso em: 06 dez. 2026.
