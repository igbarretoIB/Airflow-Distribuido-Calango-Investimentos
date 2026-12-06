
-- =============================================================================
-- SHOPBRASIL — ESTRUTURA ANALÍTICA
-- Banco PostgreSQL utilizado pelo projeto ShopBrasil.
--
-- Tabelas:
-- 1. shopbrasil_price_snapshot: métricas atuais por categoria.
-- 2. shopbrasil_price_history: histórico de métricas por categoria.
-- 3. shopbrasil_product_price_history: histórico de preços individuais.
-- 4. shopbrasil_test_runs: registro de execuções de teste do pipeline.
--
-- Executado automaticamente na primeira inicialização do volume PostgreSQL.
--
-- Este arquivo contém os comandos SQL responsáveis pela criação inicial
-- da estrutura analítica utilizada pela aplicação.
--
-- A inicialização é realizada pelo mecanismo de scripts do PostgreSQL
-- disponibilizado pela imagem Docker oficial.
--
-- Os scripts colocados no diretório de inicialização são executados
-- quando o diretório de dados do banco é inicializado pela primeira vez.
--
-- O objetivo dessa estrutura é armazenar:
--   - Indicadores consolidados de preços por categoria.
--   - Histórico de evolução dos indicadores.
--   - Histórico individual de preços dos produtos.
--   - Informações sobre execuções de teste do pipeline Airflow.
--
-- =============================================================================


-- =============================================================================
-- 1. SNAPSHOT — ESTADO ATUAL DAS CATEGORIAS
-- =============================================================================

-- Cria a tabela responsável por armazenar o estado mais recente
-- dos indicadores de preços de cada categoria.
--
-- Diferentemente da tabela de histórico, essa estrutura mantém
-- apenas um registro por categoria.
--
-- Sua finalidade é facilitar consultas rápidas para dashboards,
-- sem precisar calcular os indicadores a partir de todo o histórico.
--
-- CREATE TABLE IF NOT EXISTS:
--   Cria a tabela somente se ela ainda não existir.
--
-- Isso permite executar o script novamente sem gerar erro
-- simplesmente porque a tabela já foi criada anteriormente.
CREATE TABLE IF NOT EXISTS shopbrasil_price_snapshot (

    -- Nome da categoria dos produtos.
    --
    -- TEXT:
    --   Tipo textual de tamanho variável.
    --
    -- PRIMARY KEY:
    --   Define category como chave primária.
    --
    -- Isso garante que cada categoria apareça apenas uma vez
    -- nesta tabela e impede valores nulos nessa coluna.
    category        TEXT PRIMARY KEY,

    -- Quantidade de produtos pertencentes à categoria.
    --
    -- INTEGER:
    --   Armazena números inteiros.
    --
    -- NOT NULL:
    --   Impede que a quantidade seja nula.
    --
    -- CHECK (product_count >= 0):
    --   Garante que a quantidade de produtos seja igual ou superior a zero.
    product_count   INTEGER NOT NULL CHECK (product_count >= 0),

    -- Preço médio dos produtos da categoria.
    --
    -- NUMERIC(12, 2):
    --   Armazena valores numéricos com precisão decimal.
    --
    -- O primeiro parâmetro representa a precisão total de dígitos.
    -- O segundo representa a quantidade de casas decimais.
    --
    -- Neste caso:
    --   Até 12 dígitos no total.
    --   Até 2 casas decimais.
    --
    -- NOT NULL:
    --   Exige que o indicador tenha um valor.
    average_price   NUMERIC(12, 2) NOT NULL,

    -- Menor preço encontrado entre os produtos da categoria.
    --
    -- Utilizado para apresentar o menor valor observado
    -- nas análises e nos dashboards.
    minimum_price   NUMERIC(12, 2) NOT NULL,

    -- Maior preço encontrado entre os produtos da categoria.
    --
    -- Utilizado para apresentar o maior valor observado
    -- nas análises e nos dashboards.
    maximum_price   NUMERIC(12, 2) NOT NULL,

    -- Data e horário de referência da execução do pipeline.
    --
    -- TIMESTAMPTZ:
    --   Tipo timestamp com informação de fuso horário.
    --
    -- Permite registrar quando os indicadores foram calculados,
    -- facilitando a comparação entre diferentes execuções.
    execution_date  TIMESTAMPTZ NOT NULL,

    -- Identificador da execução do Airflow responsável
    -- pela atualização dos indicadores.
    --
    -- Permite relacionar os dados armazenados com uma execução
    -- específica da DAG.
    run_id          TEXT NOT NULL,

    -- Data e horário em que o registro foi atualizado no banco.
    --
    -- DEFAULT CURRENT_TIMESTAMP:
    --   Preenche automaticamente a coluna com a data e horário
    --   atuais do PostgreSQL quando nenhum valor é informado
    --   durante a inserção.
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);


-- =============================================================================
-- 2. HISTÓRICO — MÉTRICAS POR CATEGORIA
-- =============================================================================

-- Cria a tabela responsável por armazenar o histórico dos indicadores
-- calculados para cada categoria em diferentes execuções do pipeline.
--
-- Diferentemente da tabela shopbrasil_price_snapshot,
-- esta tabela não substitui os registros anteriores.
--
-- Cada execução pode gerar novos registros, permitindo acompanhar
-- a evolução dos indicadores ao longo do tempo.
--
-- Essa estrutura é útil para:
--   - Gráficos de evolução do preço médio.
--   - Comparação entre execuções do Airflow.
--   - Análise histórica por categoria.
--   - Identificação de variações nos preços.
CREATE TABLE IF NOT EXISTS shopbrasil_price_history (

    -- Identificador sequencial do registro histórico.
    --
    -- BIGSERIAL:
    --   Tipo inteiro de 64 bits com geração automática de valores.
    --
    -- PRIMARY KEY:
    --   Define id como identificador único de cada registro.
    --
    -- Cada novo registro recebe automaticamente um identificador,
    -- dispensando o preenchimento manual dessa coluna.
    id              BIGSERIAL PRIMARY KEY,

    -- Identificador da execução do pipeline responsável
    -- pela geração das métricas.
    --
    -- Permite agrupar os registros produzidos pela mesma execução.
    run_id          TEXT NOT NULL,

    -- Data e horário de referência da execução.
    --
    -- Essa coluna permite organizar o histórico cronologicamente
    -- e construir análises temporais.
    execution_date  TIMESTAMPTZ NOT NULL,

    -- Categoria à qual os indicadores pertencem.
    --
    -- Cada execução pode produzir métricas para várias categorias.
    category        TEXT NOT NULL,

    -- Quantidade de produtos encontrados na categoria
    -- durante a execução correspondente.
    --
    -- CHECK:
    --   Impede o armazenamento de quantidades negativas.
    product_count   INTEGER NOT NULL CHECK (product_count >= 0),

    -- Preço médio dos produtos da categoria naquela execução.
    average_price   NUMERIC(12, 2) NOT NULL,

    -- Menor preço observado na categoria naquela execução.
    minimum_price   NUMERIC(12, 2) NOT NULL,

    -- Maior preço observado na categoria naquela execução.
    maximum_price   NUMERIC(12, 2) NOT NULL,

    -- Data e horário em que o registro foi inserido no PostgreSQL.
    --
    -- O valor é preenchido automaticamente caso não seja informado
    -- no comando INSERT.
    created_at      TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    -- -------------------------------------------------------------------------
    -- RESTRIÇÃO DE UNICIDADE — EXECUÇÃO E CATEGORIA
    -- -------------------------------------------------------------------------

    -- Define uma restrição de unicidade composta.
    --
    -- UNIQUE (run_id, category):
    --   Impede que a mesma categoria seja registrada mais de uma vez
    --   para o mesmo identificador de execução.
    --
    -- Exemplo:
    --
    --   run_id = "scheduled__2026-11-24"
    --   category = "electronics"
    --
    -- Essa combinação não poderá aparecer novamente na tabela.
    --
    -- Entretanto, a mesma categoria poderá aparecer em outro run_id,
    -- permitindo manter o histórico entre diferentes execuções.
    CONSTRAINT uq_shopbrasil_history_run_category
        UNIQUE (run_id, category)
);


-- =============================================================================
-- 3. HISTÓRICO — PREÇOS INDIVIDUAIS DOS PRODUTOS
-- =============================================================================

-- Cria a tabela responsável por armazenar o histórico de preços
-- de cada produto individualmente.
--
-- Enquanto shopbrasil_price_history armazena indicadores agregados
-- por categoria, esta tabela mantém os preços de cada produto.
--
-- Sua finalidade é permitir:
--   - Acompanhar a evolução de preço de um produto específico.
--   - Construir gráficos de linhas individuais.
--   - Comparar preços entre diferentes execuções do Airflow.
--   - Analisar alterações de preços ao longo do tempo.
--
-- Cada execução pode registrar um novo preço para cada produto.
CREATE TABLE IF NOT EXISTS shopbrasil_product_price_history (

    -- Identificador sequencial do registro histórico.
    --
    -- BIGSERIAL:
    --   Gera automaticamente um identificador numérico de 64 bits.
    --
    -- PRIMARY KEY:
    --   Garante a identificação única de cada linha da tabela.
    id              BIGSERIAL PRIMARY KEY,

    -- Identificador original do produto recebido da FakeStore API.
    --
    -- INTEGER:
    --   Armazena números inteiros.
    --
    -- NOT NULL:
    --   Exige que todo registro histórico esteja associado
    --   a um identificador de produto.
    product_id      INTEGER NOT NULL,

    -- Nome ou título do produto.
    --
    -- Armazena a descrição textual utilizada para identificar
    -- o produto nos dashboards e consultas analíticas.
    product_title   TEXT NOT NULL,

    -- Categoria à qual o produto pertence.
    --
    -- Permite agrupar os registros individuais por categoria
    -- e realizar análises comparativas.
    category        TEXT NOT NULL,

    -- Preço individual do produto na execução correspondente.
    --
    -- NUMERIC(12, 2):
    --   Armazena valores monetários com duas casas decimais.
    --
    -- CHECK (price >= 0):
    --   Impede a inserção de preços negativos.
    price           NUMERIC(12, 2) NOT NULL CHECK (price >= 0),

    -- Data e horário de referência da execução do pipeline.
    --
    -- Essa coluna representa o momento associado à coleta
    -- ou ao processamento do preço.
    execution_date  TIMESTAMPTZ NOT NULL,

    -- Identificador da execução do Airflow responsável
    -- pelo registro do preço.
    --
    -- Permite relacionar o preço com uma execução específica.
    run_id          TEXT NOT NULL,

    -- Data e horário em que o registro foi criado no banco.
    --
    -- DEFAULT CURRENT_TIMESTAMP:
    --   Preenche automaticamente o campo caso nenhum valor
    --   seja informado durante a inserção.
    created_at      TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    -- -------------------------------------------------------------------------
    -- RESTRIÇÃO DE UNICIDADE — PRODUTO E EXECUÇÃO
    -- -------------------------------------------------------------------------

    -- Define uma restrição de unicidade composta.
    --
    -- UNIQUE (product_id, run_id):
    --   Impede que um mesmo produto seja registrado mais de uma vez
    --   dentro da mesma execução do pipeline.
    --
    -- Exemplo:
    --
    --   product_id = 5
    --   run_id = "scheduled__2026-11-24"
    --
    -- Essa combinação só poderá existir uma vez.
    --
    -- O mesmo produto poderá aparecer novamente em outra execução,
    -- permitindo construir seu histórico de preços.
    CONSTRAINT uq_product_execution
        UNIQUE (product_id, run_id)
);


-- =============================================================================
-- 4. REGISTRO — EXECUÇÕES DE TESTE DO PIPELINE
-- =============================================================================

-- Cria a tabela responsável por registrar as execuções de teste
-- realizadas pelo pipeline do Airflow.
--
-- Seu objetivo é manter informações sobre os cenários de teste,
-- o resultado das execuções e eventuais falhas identificadas.
--
-- Essa tabela permite:
--   - Identificar execuções de teste.
--   - Diferenciar cenários de instabilidade temporária e permanente.
--   - Consultar o estado final da execução.
--   - Registrar a tarefa que apresentou falha.
--   - Armazenar mensagens de erro para diagnóstico.
CREATE TABLE IF NOT EXISTS shopbrasil_test_runs (

    -- Identificador da DAG responsável pela execução.
    --
    -- Permite identificar qual fluxo do Airflow foi executado.
    dag_id          TEXT NOT NULL,

    -- Identificador único da execução da DAG.
    --
    -- O run_id permite diferenciar diferentes execuções
    -- de uma mesma DAG.
    run_id          TEXT NOT NULL,

    -- Indica se o registro corresponde a uma execução de teste.
    --
    -- BOOLEAN:
    --   Armazena valores TRUE ou FALSE.
    --
    -- NOT NULL:
    --   Exige que a informação seja preenchida.
    --
    -- CHECK (test = TRUE):
    --   Restringe a tabela para aceitar exclusivamente registros
    --   identificados como execução de teste.
    test            BOOLEAN NOT NULL CHECK (test = TRUE),

    -- Identifica o cenário de API utilizado durante o teste.
    --
    -- CHECK IN:
    --   Restringe os valores permitidos a duas opções:
    --
    --   test_transient:
    --       Cenário de falha temporária da API.
    --
    --   test_permanent_failure:
    --       Cenário de falha permanente da API.
    --
    -- Qualquer outro valor será rejeitado pelo PostgreSQL.
    api_scenario    TEXT NOT NULL CHECK (
        api_scenario IN ('test_transient', 'test_permanent_failure')
    ),

    -- Estado final da execução do teste.
    --
    -- CHECK IN:
    --   Permite somente dois estados:
    --
    --   success:
    --       Execução concluída com sucesso.
    --
    --   failed:
    --       Execução encerrada com falha.
    --
    -- Essa restrição evita armazenar estados fora do padrão
    -- definido para o monitoramento dos testes.
    state           TEXT NOT NULL CHECK (state IN ('success', 'failed')),

    -- Data e horário em que a execução começou.
    --
    -- Utilizado para calcular a duração da execução
    -- e organizar os registros cronologicamente.
    started_at      TIMESTAMPTZ NOT NULL,

    -- Data e horário em que a execução foi encerrada.
    --
    -- DEFAULT CURRENT_TIMESTAMP:
    --   Caso nenhum valor seja informado, o PostgreSQL utiliza
    --   a data e horário atuais no momento da inserção.
    ended_at        TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    -- Identificador da tarefa que apresentou falha.
    --
    -- TEXT sem NOT NULL:
    --   Permite que a coluna permaneça NULL.
    --
    -- Em execuções bem-sucedidas, pode não existir uma tarefa
    -- que tenha apresentado falha.
    failed_task_id  TEXT,

    -- Mensagem descritiva relacionada à falha da execução.
    --
    -- Pode armazenar informações de erro para facilitar
    -- a investigação de problemas no pipeline.
    --
    -- Também permite NULL quando não existe mensagem de falha.
    failure_message TEXT,

    -- -------------------------------------------------------------------------
    -- CHAVE PRIMÁRIA COMPOSTA — DAG E EXECUÇÃO
    -- -------------------------------------------------------------------------

    -- Define uma chave primária composta por duas colunas.
    --
    -- PRIMARY KEY (dag_id, run_id):
    --   Garante que a combinação entre DAG e execução seja única.
    --
    -- Isso permite que o mesmo run_id seja utilizado em DAGs diferentes,
    -- desde que a combinação completa não se repita.
    --
    -- Também impede valores NULL nessas duas colunas.
    PRIMARY KEY (dag_id, run_id)
);


-- =============================================================================
-- 5. ÍNDICES — CONSULTAS E DASHBOARDS
-- =============================================================================

-- Os índices são estruturas auxiliares do PostgreSQL utilizadas
-- para melhorar o desempenho de consultas.
--
-- Sem índices adequados, o banco pode precisar percorrer muitos registros
-- para localizar os dados desejados.
--
-- Os índices abaixo foram definidos considerando consultas comuns
-- nos dashboards e análises históricas do ShopBrasil.
--
-- CREATE INDEX IF NOT EXISTS:
--   Cria o índice somente se ele ainda não existir.
--
-- Os índices não alteram os dados armazenados.
-- Eles ajudam o PostgreSQL a localizar registros com mais eficiência.


-- -------------------------------------------------------------------------
-- 5.1. ÍNDICE — HISTÓRICO DE MÉTRICAS POR DATA
-- -------------------------------------------------------------------------

-- Cria um índice sobre a coluna execution_date da tabela
-- shopbrasil_price_history.
--
-- É útil para consultas que filtram ou ordenam os registros
-- de acordo com a data de execução.
--
-- Exemplos de utilização:
--   - Consultar métricas de um período específico.
--   - Construir gráficos de evolução temporal.
--   - Recuperar as últimas execuções.
--
-- A estrutura do índice permite localizar registros por data
-- sem necessariamente percorrer toda a tabela.
CREATE INDEX IF NOT EXISTS idx_shopbrasil_history_execution_date
    ON shopbrasil_price_history (execution_date);


-- -------------------------------------------------------------------------
-- 5.2. ÍNDICE — HISTÓRICO DE MÉTRICAS POR CATEGORIA
-- -------------------------------------------------------------------------

-- Cria um índice sobre a coluna category da tabela
-- shopbrasil_price_history.
--
-- É útil para consultas que filtram o histórico por categoria.
--
-- Exemplos:
--   - Consultar a evolução do preço médio de uma categoria.
--   - Comparar métricas entre categorias.
--   - Recuperar o histórico de uma categoria específica.
CREATE INDEX IF NOT EXISTS idx_shopbrasil_history_category
    ON shopbrasil_price_history (category);


-- -------------------------------------------------------------------------
-- 5.3. ÍNDICE — HISTÓRICO DE PREÇOS POR PRODUTO E DATA
-- -------------------------------------------------------------------------

-- Cria um índice composto sobre duas colunas:
--
-- product_id:
--   Identifica o produto.
--
-- execution_date:
--   Identifica a data de referência do registro.
--
-- Esse índice é especialmente útil para consultas que procuram
-- o histórico de um produto específico em ordem temporal.
--
-- Exemplo:
--
--   SELECT *
--   FROM shopbrasil_product_price_history
--   WHERE product_id = 5
--   ORDER BY execution_date;
--
-- O índice composto pode auxiliar tanto na localização do produto
-- quanto na recuperação dos registros organizados pela data.
CREATE INDEX IF NOT EXISTS idx_product_price_history
    ON shopbrasil_product_price_history (
        product_id,
        execution_date
    );


-- -------------------------------------------------------------------------
-- 5.4. ÍNDICE — HISTÓRICO DE PREÇOS POR CATEGORIA E DATA
-- -------------------------------------------------------------------------

-- Cria um índice composto sobre:
--
-- category:
--   Categoria do produto.
--
-- execution_date:
--   Data e horário de referência da execução.
--
-- É útil para consultas que analisam a evolução dos preços
-- de todos os produtos pertencentes a uma categoria.
--
-- Exemplos:
--   - Comparar preços por categoria ao longo do tempo.
--   - Construir gráficos históricos agrupados por categoria.
--   - Recuperar produtos de uma categoria em determinado período.
--
-- A combinação das duas colunas auxilia consultas que utilizam
-- filtros por categoria e ordenação ou filtragem por data.
CREATE INDEX IF NOT EXISTS idx_product_category_history
    ON shopbrasil_product_price_history (
        category,
        execution_date
    );
