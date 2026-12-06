"""Dashboard Dash do projeto ShopBrasil.

Este módulo consulta o banco analítico e o banco de metadados do Airflow,
renderizando o panorama atual de preços e o monitoramento das execuções.
"""

# Biblioteca padrão utilizada para acessar variáveis de ambiente.
import os

# Pandas permite carregar os resultados das consultas SQL em DataFrames,
# facilitando a manipulação dos dados antes de exibi-los no dashboard.
import pandas as pd

# Plotly Express é utilizado para construir os gráficos do dashboard.
import plotly.express as px

# Componentes principais do Dash:
# Dash: cria a aplicação web.
# Input: define quais propriedades dos componentes disparam um callback.
# Output: define quais propriedades serão atualizadas pelo callback.
# dash_table: disponibiliza tabelas interativas.
# dcc: disponibiliza componentes como gráficos, dropdowns, links e intervalos.
# html: disponibiliza componentes HTML, como Div, H1, P e Button.
from dash import Dash, Input, Output, dash_table, dcc, html

# SQLAlchemy cria as conexões com PostgreSQL e permite parametrizar consultas SQL.
from sqlalchemy import create_engine, text

# ============================================================
# CONFIGURAÇÕES VISUAIS E IDENTIDADE DE CORES
# ============================================================

# Cores utilizadas na identidade visual do dashboard.
# A definição em variáveis facilita a reutilização e a manutenção da paleta.
PUC_MINAS_CYAN = "#41BBD0"
PUC_MINAS_BLUE = "#20569A"
PUC_MINAS_NAVY = "#243F52"

# Paleta de cores que será utilizada nos gráficos do Plotly.
# As cores são aplicadas sequencialmente aos elementos dos gráficos.
PUC_MINAS_PALETTE = [
    PUC_MINAS_CYAN,
    PUC_MINAS_BLUE,
    PUC_MINAS_NAVY,
    "#E2B84A",
]

# Define o tema visual padrão dos gráficos como plotly_white.
# Esse tema utiliza fundo claro e uma apresentação mais limpa.
px.defaults.template = "plotly_white"

# Define a paleta de cores padrão dos gráficos categóricos do Plotly.
px.defaults.color_discrete_sequence = PUC_MINAS_PALETTE


# ============================================================
# 1. CONEXÃO COM O BANCO DE DADOS DO SHOPBRASIL
# ============================================================

# Lê as configurações de conexão a partir das variáveis de ambiente.
# os.getenv("VARIAVEL", "valor_padrao") utiliza o valor configurado no
# ambiente; se a variável não existir, utiliza o valor padrão informado.
#
# Em um ambiente Docker, essas variáveis podem ser definidas no docker-compose.
DB_HOST = os.getenv("DB_HOST", "postgres-lab")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "labdb")
DB_USER = os.getenv("DB_USER", "lab")
DB_PASSWORD = os.getenv("DB_PASSWORD", "lab123")

# Monta a URL de conexão com o PostgreSQL.
#
# postgresql+psycopg2 indica:
# - PostgreSQL como banco de dados.
# - psycopg2 como driver Python utilizado para estabelecer a conexão.
#
# Os valores entre chaves são substituídos pelas configurações definidas acima.
DATABASE_URL = (
    f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
)

# Cria o mecanismo de conexão com o banco analítico do ShopBrasil.
#
# pool_pre_ping=True faz uma verificação da conexão antes de reutilizá-la.
# Isso ajuda a evitar erros causados por conexões que foram encerradas
# pelo PostgreSQL ou pela infraestrutura Docker.
engine = create_engine(DATABASE_URL, pool_pre_ping=True)


# ============================================================
# 2. CONEXÃO COM O BANCO DE METADADOS DO AIRFLOW
# ============================================================

# O Airflow utiliza um banco próprio para armazenar informações operacionais,
# como DAGs, execuções, tarefas, estados e horários de processamento.
#
# Essas configurações são independentes das configurações do banco analítico
# do ShopBrasil, pois os dois bancos possuem finalidades diferentes.
AIRFLOW_DB_HOST = os.getenv("AIRFLOW_DB_HOST", "postgres-meta")
AIRFLOW_DB_PORT = os.getenv("AIRFLOW_DB_PORT", "5432")
AIRFLOW_DB_NAME = os.getenv("AIRFLOW_DB_NAME", "airflow")
AIRFLOW_DB_USER = os.getenv("AIRFLOW_DB_USER", "airflow")
AIRFLOW_DB_PASSWORD = os.getenv("AIRFLOW_DB_PASSWORD", "airflow")

# Monta a URL de conexão com o banco de metadados do Airflow.
# A estrutura é a mesma da conexão anterior, mas utiliza as variáveis
# específicas do banco de metadados.
AIRFLOW_DATABASE_URL = (
    f"postgresql+psycopg2://{AIRFLOW_DB_USER}:"
    f"{AIRFLOW_DB_PASSWORD}@{AIRFLOW_DB_HOST}:"
    f"{AIRFLOW_DB_PORT}/{AIRFLOW_DB_NAME}"
)

# Cria o mecanismo de conexão com o banco do Airflow.
# O pool_pre_ping também verifica se a conexão está ativa antes de reutilizá-la.
airflow_engine = create_engine(
    AIRFLOW_DATABASE_URL,
    pool_pre_ping=True,
)


# ============================================================
# 3. CONSULTAS AO BANCO DE DADOS DO SHOPBRASIL
# ============================================================


def carregar_snapshot():
    """Consulta o panorama mais recente por categoria."""
    # Define a consulta SQL que recupera os indicadores consolidados
    # de preços armazenados na tabela shopbrasil_price_snapshot.
    #
    # Cada registro representa uma categoria e contém:
    # - category: nome da categoria.
    # - product_count: quantidade de produtos considerados.
    # - average_price: preço médio da categoria.
    # - minimum_price: menor preço encontrado.
    # - maximum_price: maior preço encontrado.
    # - execution_date: data da execução que gerou os indicadores.
    # - updated_at: data/hora da última atualização do registro.
    #
    # text() transforma a instrução SQL em um objeto executável pelo SQLAlchemy.
    query = text("""
        SELECT
            category,
            product_count,
            average_price,
            minimum_price,
            maximum_price,
            execution_date,
            updated_at
        FROM shopbrasil_price_snapshot
        ORDER BY category;
    """)

    # Abre uma conexão com o banco analítico.
    # O bloco with garante o encerramento da conexão ao terminar a operação.
    with engine.connect() as connection:
        # Executa a consulta e converte o resultado em um DataFrame Pandas.
        # O DataFrame será utilizado posteriormente para gerar KPIs,
        # gráficos e tabelas no dashboard.
        return pd.read_sql(query, connection)


def carregar_produtos_disponiveis():
    """Lista os produtos disponíveis para consulta histórica.

    Returns:
        pandas.DataFrame: Produtos distintos encontrados no histórico.

    Raises:
        sqlalchemy.exc.SQLAlchemyError: Quando a consulta falhar.
    """
    # Consulta os produtos registrados na tabela de histórico de preços.
    #
    # SELECT DISTINCT evita retornar várias linhas para o mesmo produto,
    # já que um produto pode possuir diversos registros históricos.
    #
    # São recuperados o identificador, o título e a categoria do produto.
    # Esses dados serão utilizados para preencher o dropdown de seleção.
    query = text("""
        SELECT DISTINCT
            product_id,
            product_title,
            category

        FROM shopbrasil_product_price_history

        ORDER BY category, product_title;
    """)

    # Abre uma conexão com o banco do ShopBrasil e executa a consulta.
    with engine.connect() as connection:
        # Armazena o resultado da consulta em um DataFrame.
        df = pd.read_sql(query, connection)

    # Retorna a lista de produtos disponíveis.
    return df


def carregar_historico_produto(product_id):
    """Consulta a evolução de preço de um produto.

    Args:
        product_id: Identificador único do produto na FakeStore API.

    Returns:
        pandas.DataFrame: Histórico do produto ordenado pela data de execução.

    Raises:
        sqlalchemy.exc.SQLAlchemyError: Quando a consulta falhar.
    """
    # Consulta todos os registros históricos referentes ao produto selecionado.
    #
    # O parâmetro :product_id funciona como um marcador que será preenchido
    # posteriormente pelo SQLAlchemy. Isso evita concatenar diretamente
    # o valor recebido na instrução SQL.
    #
    # execution_date é ordenada de forma crescente para que o gráfico
    # represente a evolução do preço ao longo do tempo.
    query = text("""
        SELECT
            product_id,
            product_title,
            category,
            price,
            execution_date,
            run_id

        FROM shopbrasil_product_price_history

        WHERE product_id = :product_id

        ORDER BY execution_date ASC;
    """)

    # Abre uma conexão com o banco analítico.
    with engine.connect() as connection:
        # Executa a consulta utilizando o identificador recebido pela função.
        # params associa o valor de product_id ao marcador :product_id da SQL.
        df = pd.read_sql(
            query,
            connection,
            params={"product_id": product_id},
        )

    # Retorna o histórico de preços do produto como DataFrame.
    return df


# ============================================================
# 4. CONSULTAS AO BANCO DE METADADOS DO AIRFLOW
# ============================================================


def carregar_execucoes_dag():
    """Consulta o histórico de execução das DAGs."""
    # Consulta a tabela dag_run do banco de metadados do Airflow.
    #
    # dag_run armazena uma linha para cada execução de uma DAG.
    # São recuperados:
    # - dag_id: identificador da DAG.
    # - run_id: identificador único da execução.
    # - state: estado da execução, como success, failed ou running.
    # - execution_date: data lógica da execução.
    # - start_date: horário em que a execução começou.
    # - end_date: horário em que a execução terminou.
    #
    # EXTRACT(EPOCH FROM ...) calcula a diferença entre end_date e start_date
    # em segundos. O resultado é apresentado na coluna duration_seconds.
    #
    # O filtro restringe a consulta à DAG de precificação do ShopBrasil.
    # A ordenação coloca as execuções mais recentes primeiro.
    # LIMIT 100 limita a quantidade de registros retornados.
    query = text("""
        SELECT
            dr.dag_id,
            dr.run_id,
            dr.state,
            dr.execution_date,
            dr.start_date,
            dr.end_date,
            EXTRACT(
                EPOCH FROM (dr.end_date - dr.start_date)
            ) AS duration_seconds

        FROM dag_run AS dr

        WHERE dr.dag_id = 'shopbrasil_precificacao_diaria'

        ORDER BY dr.execution_date DESC

        LIMIT 100;
    """)

    # Utiliza o engine específico do banco de metadados do Airflow.
    with airflow_engine.connect() as connection:
        # Executa a consulta e converte os registros em um DataFrame.
        return pd.read_sql(query, connection)


def carregar_execucoes_tarefas():
    """Consulta o histórico de execução das tarefas."""
    # Consulta a tabela task_instance, que armazena informações
    # sobre a execução individual de cada tarefa de uma DAG.
    #
    # Além do dag_id e run_id, são recuperados:
    # - task_id: identificador da tarefa.
    # - state: estado da tarefa.
    # - try_number: número da tentativa de execução.
    # - start_date e end_date: horários de início e término.
    #
    # O JOIN com dag_run relaciona a tarefa à execução correspondente
    # da DAG. A associação utiliza dag_id e run_id.
    #
    # A duração também é calculada em segundos.
    # NULLS LAST coloca registros sem start_date no final da ordenação.
    # LIMIT 500 limita a quantidade de tarefas consultadas.
    query = text("""
        SELECT
            ti.dag_id,
            ti.run_id,
            ti.task_id,
            ti.state,
            ti.try_number,
            ti.start_date,
            ti.end_date,

            EXTRACT(
                EPOCH FROM (ti.end_date - ti.start_date)
            ) AS duration_seconds

        FROM task_instance AS ti
        JOIN dag_run AS dr
            ON dr.dag_id = ti.dag_id
            AND dr.run_id = ti.run_id

        WHERE ti.dag_id = 'shopbrasil_precificacao_diaria'

        ORDER BY ti.start_date DESC NULLS LAST

        LIMIT 500;
    """)

    # Abre a conexão com o banco de metadados do Airflow.
    with airflow_engine.connect() as connection:
        # Executa a consulta e retorna os registros em um DataFrame.
        return pd.read_sql(query, connection)


def carregar_execucoes_teste():
    """Consulta os marcadores persistidos para execuções de teste."""
    # Consulta a tabela shopbrasil_test_runs, que contém informações
    # adicionais sobre execuções de teste da DAG.
    #
    # São recuperados:
    # - test: indica se a execução foi marcada como teste.
    # - api_scenario: cenário utilizado na simulação da API.
    # - state: estado registrado para o teste.
    # - failed_task_id: tarefa associada à falha, quando existente.
    # - failure_message: mensagem descritiva da falha.
    #
    # state AS test_state cria um alias para diferenciar esse estado
    # do estado principal da execução da DAG, consultado em dag_run.
    query = text("""
        SELECT
            dag_id,
            run_id,
            test,
            api_scenario,
            state AS test_state,
            failed_task_id,
            failure_message
        FROM shopbrasil_test_runs
        WHERE dag_id = 'shopbrasil_precificacao_diaria';
    """)

    # Essa tabela está no banco analítico do ShopBrasil,
    # por isso a conexão utilizada é engine, e não airflow_engine.
    with engine.connect() as connection:
        # Retorna os marcadores de teste em um DataFrame.
        return pd.read_sql(query, connection)


def layout_precos():
    """Constrói o layout da página de panorama de preços.

    Returns:
        dash.html.Div: Estrutura visual da página.
    """
    # html.Div funciona como um contêiner que agrupa os componentes
    # visuais da página. O conteúdo é organizado dentro de children.
    return html.Div(
        # Classe CSS utilizada para aplicar estilos à página.
        className="puc-page",
        children=[
            # =====================================================
            # 1. CABEÇALHO
            # =====================================================
            # Título principal da página.
            # html.H1 representa um cabeçalho HTML de nível 1.
            html.H1(
                "ShopBrasil — Panorama de preços",
                className="puc-page-title",
            ),
            # Texto introdutório exibido logo abaixo do título.
            html.P(
                "Métricas diárias por categoria de produto.",
                className="puc-page-intro",
            ),
            # Botão para solicitar a atualização manual dos dados.
            # O id permite que um callback identifique esse componente.
            # n_clicks começa em zero e é incrementado a cada clique.
            html.Button(
                "Atualizar dados",
                id="refresh",
                n_clicks=0,
                className="puc-button",
            ),
            # Componente responsável por disparar atualizações automáticas.
            # interval=60_000 representa 60.000 milissegundos, ou seja,
            # um intervalo de 60 segundos.
            # n_intervals registra quantos intervalos já ocorreram.
            dcc.Interval(
                id="refresh-interval",
                interval=60_000,
                n_intervals=0,
            ),
            # Contêiner que receberá mensagens de status.
            # Seu conteúdo será atualizado pelo callback do dashboard.
            html.Div(
                id="status",
                className="puc-status",
                style={"margin": "16px 0"},
            ),
            # =====================================================
            # 2. INDICADORES GERAIS
            # =====================================================
            # Contêiner que receberá os cartões de indicadores (KPIs).
            # Os cartões são construídos dinamicamente no callback.
            html.Div(
                id="kpis",
                className="puc-kpi-grid",
                style={
                    "display": "flex",
                    "gap": "16px",
                    "flexWrap": "wrap",
                },
            ),
            # =====================================================
            # 3. GRÁFICO DE PREÇOS POR CATEGORIA
            # =====================================================
            # Título da seção do gráfico.
            html.H2(
                "Panorama de preços por categoria",
                className="puc-section-title",
                style={"marginTop": "35px"},
            ),
            # Componente gráfico do Dash.
            # A propriedade figure será preenchida pelo callback
            # com um gráfico criado utilizando Plotly Express.
            # displayModeBar habilita a barra de ferramentas do Plotly.
            dcc.Graph(
                id="price-chart",
                className="puc-chart",
                config={"displayModeBar": True},
            ),
            # =====================================================
            # 4. TABELA DE CATEGORIAS
            # =====================================================
            # Título da seção de detalhamento.
            html.H3(
                "Detalhamento por categoria",
                className="puc-section-title",
                style={"marginTop": "30px"},
            ),
            # Tabela interativa do Dash.
            # page_size define a quantidade de linhas por página.
            # sort_action="native" habilita ordenação no próprio navegador.
            # filter_action="native" habilita filtros nas colunas.
            # style_table permite configurar o contêiner da tabela.
            # style_cell define o estilo das células.
            # style_header define a aparência do cabeçalho.
            dash_table.DataTable(
                id="price-table",
                page_size=15,
                sort_action="native",
                filter_action="native",
                style_table={
                    "overflowX": "auto",
                },
                style_cell={
                    "padding": "10px",
                    "textAlign": "left",
                },
                style_header={
                    "backgroundColor": "#DDF3F7",
                    "color": PUC_MINAS_NAVY,
                    "fontWeight": "bold",
                },
            ),
            # =====================================================
            # 5. HISTÓRICO DE PREÇOS POR PRODUTO
            # =====================================================
            # Linha horizontal para separar visualmente as seções.
            # As propriedades de style controlam espaçamento e borda.
            html.Hr(
                style={
                    "marginTop": "45px",
                    "marginBottom": "30px",
                    "border": "1px solid #dce1e8",
                }
            ),
            # Título da seção de histórico individual dos produtos.
            html.H2(
                "Evolução histórica dos produtos",
                className="puc-section-title",
            ),
            # Orientação apresentada ao usuário sobre o funcionamento
            # do seletor e do gráfico histórico.
            html.P(
                "Selecione um produto para acompanhar a evolução "
                "do seu preço ao longo das execuções do Airflow.",
                className="puc-page-intro",
            ),
            # Seletor de produtos
            # Contêiner que agrupa o rótulo e o dropdown.
            html.Div(
                className="puc-filter",
                children=[
                    # Rótulo que identifica o campo de seleção.
                    html.Label(
                        "Selecione um produto",
                        className="puc-filter-label",
                        style={
                            "fontWeight": "bold",
                            "marginBottom": "8px",
                            "display": "block",
                        },
                    ),
                    # Dropdown utilizado para selecionar um produto.
                    # options começa vazio e será preenchido pelo callback.
                    # value=None indica que inicialmente não há produto
                    # selecionado.
                    # placeholder apresenta uma orientação no campo.
                    # clearable=True permite limpar a seleção.
                    dcc.Dropdown(
                        id="product-selector",
                        options=[],
                        value=None,
                        placeholder="Escolha um produto...",
                        clearable=True,
                    ),
                ],
                style={
                    "maxWidth": "650px",
                    "marginBottom": "25px",
                },
            ),
            # Indicadores do produto selecionado
            # O callback preencherá esse contêiner com cartões contendo
            # preço atual, preço mínimo e preço máximo do produto.
            html.Div(
                id="product-history-summary",
                className="puc-kpi-grid",
                style={
                    "display": "flex",
                    "gap": "16px",
                    "flexWrap": "wrap",
                    "marginBottom": "25px",
                },
            ),
            # Gráfico histórico
            # Receberá a figura Plotly construída a partir dos registros
            # históricos do produto selecionado.
            # displayModeBar habilita a barra de ferramentas.
            # displaylogo=False oculta a marca do Plotly na barra.
            dcc.Graph(
                id="product-history-chart",
                className="puc-chart",
                config={
                    "displayModeBar": True,
                    "displaylogo": False,
                },
            ),
        ],
    )


def layout_execucoes():
    """Constrói o layout da página de monitoramento.

    Returns:
        dash.html.Div: Estrutura visual da página de execuções.
    """
    # Cria o contêiner principal da página de monitoramento.
    return html.Div(
        className="puc-page",
        children=[
            # Cabeçalho da página de monitoramento.
            html.H1(
                "Monitoramento de execuções",
                className="puc-page-title",
            ),
            # Texto introdutório da página.
            html.P(
                "Acompanhamento operacional das pipelines do ShopBrasil.",
                className="puc-page-intro",
            ),
            # Botão para solicitar manualmente a atualização
            # das informações de execução do Airflow.
            html.Button(
                "Atualizar execuções",
                id="refresh-executions",
                n_clicks=0,
                className="puc-button",
            ),
            # Atualização automática da página de monitoramento.
            # O intervalo está configurado para 60 segundos.
            dcc.Interval(
                id="execution-interval",
                interval=60_000,
                n_intervals=0,
            ),
            # Contêiner que exibirá mensagens de status da consulta.
            html.Div(
                id="execution-status",
                className="puc-status",
                style={"margin": "16px 0"},
            ),
            # Indicadores
            # Espaço reservado para os cartões com o total de execuções,
            # quantidade de sucessos e quantidade de falhas.
            html.Div(
                id="execution-kpis",
                className="puc-kpi-grid",
                style={
                    "display": "flex",
                    "gap": "16px",
                    "flexWrap": "wrap",
                    "marginBottom": "24px",
                },
            ),
            # Histórico das execuções da DAG
            # Título da seção que apresenta o histórico das execuções.
            html.H3(
                "Histórico das DAGs",
                className="puc-section-title",
            ),
            # Gráfico que será preenchido pelo callback com a quantidade
            # de execuções agrupadas por estado.
            dcc.Graph(
                id="dag-execution-chart",
                className="puc-chart",
            ),
            # Tabela com os registros de execução da DAG.
            # Permite paginação, ordenação e filtragem no navegador.
            dash_table.DataTable(
                id="dag-execution-table",
                page_size=10,
                sort_action="native",
                filter_action="native",
                style_table={"overflowX": "auto"},
            ),
            # Histórico das tarefas
            # Título da seção que apresenta as execuções individuais
            # das tarefas pertencentes à DAG.
            html.H3(
                "Histórico das tarefas",
                className="puc-section-title",
            ),
            # Tabela com os dados das tarefas do Airflow.
            # page_size=15 define a quantidade de registros por página.
            # sort_action e filter_action habilitam ordenação e filtros.
            # minWidth estabelece uma largura mínima para as células.
            # whiteSpace="normal" permite que o texto ocupe mais de uma linha.
            dash_table.DataTable(
                id="task-execution-table",
                page_size=15,
                sort_action="native",
                filter_action="native",
                style_table={"overflowX": "auto"},
                style_cell={
                    "padding": "10px",
                    "textAlign": "left",
                    "minWidth": "100px",
                    "whiteSpace": "normal",
                },
                style_header={
                    "backgroundColor": "#DDF3F7",
                    "color": PUC_MINAS_NAVY,
                    "fontWeight": "bold",
                },
            ),
        ],
    )


# ============================================================
# 5. APLICAÇÃO DASH
# ============================================================

# Instancia a aplicação Dash.
# __name__ informa ao Dash o módulo Python que está executando a aplicação.
#
# suppress_callback_exceptions=True permite que callbacks façam referência
# a componentes que não estão presentes em todos os layouts ao mesmo tempo.
# Isso é necessário neste projeto porque as páginas são carregadas
# dinamicamente de acordo com a rota acessada.
app = Dash(
    __name__,
    suppress_callback_exceptions=True,
)

# Define o título exibido na aba do navegador.
app.title = "ShopBrasil | Dashboard"


# Define o layout global da aplicação.
# Esse é o contêiner que permanece como estrutura principal enquanto
# o conteúdo interno das páginas é alterado pela navegação.
app.layout = html.Div(
    className="puc-app-shell",
    children=[
        # ----------------------------------------------------
        # MENU DE NAVEGAÇÃO
        # ----------------------------------------------------
        # Barra de navegação que contém o nome do projeto e os links
        # para as duas páginas disponíveis no dashboard.
        html.Div(
            className="puc-navbar",
            children=[
                # Nome/identificação visual da aplicação.
                html.H2(
                    "ShopBrasil",
                    className="puc-brand",
                ),
                # Link para a página principal de panorama de preços.
                # href="/" representa a rota raiz da aplicação.
                dcc.Link(
                    "Panorama de preços",
                    href="/",
                    className="puc-nav-link",
                ),
                # Link para a página de monitoramento das execuções.
                # href="/execucoes" representa a rota dessa página.
                dcc.Link(
                    "Monitoramento de execuções",
                    href="/execucoes",
                    className="puc-nav-link",
                ),
            ],
        ),
        # ----------------------------------------------------
        # CONTROLE DE NAVEGAÇÃO
        # ----------------------------------------------------
        # dcc.Location acompanha a URL atual do navegador.
        # O callback de navegação utiliza a propriedade pathname
        # para identificar qual página deve ser apresentada.
        #
        # refresh=False evita uma recarga completa do navegador
        # durante a navegação entre as páginas do Dash.
        dcc.Location(
            id="url",
            refresh=False,
        ),
        # ----------------------------------------------------
        # CONTEÚDO DINÂMICO
        # ----------------------------------------------------
        # Contêiner que receberá o layout da página selecionada.
        # O callback navegar_paginas atualiza sua propriedade children
        # conforme o pathname informado pelo componente dcc.Location.
        html.Div(
            id="page-content",
            className="puc-content",
        ),
    ],
)


# ============================================================
# 6. CALLBACK DE NAVEGAÇÃO
# ============================================================


# @app.callback registra uma função como callback do Dash.
#
# Output define o componente e a propriedade que serão atualizados:
# - page-content: id do contêiner que recebe o conteúdo da página.
# - children: propriedade que contém os componentes filhos.
#
# Input define o componente que dispara a execução:
# - url: id do dcc.Location.
# - pathname: caminho atual da URL.
@app.callback(
    Output("page-content", "children"),
    Input("url", "pathname"),
)
def navegar_paginas(pathname):
    """Seleciona o layout correspondente à rota acessada.

    Args:
        pathname: Caminho informado pelo componente ``dcc.Location``.

    Returns:
        dash.html.Div: Layout de preços ou de monitoramento.
    """
    # Quando a URL for /execucoes, apresenta o layout de monitoramento.
    if pathname == "/execucoes":
        return layout_execucoes()

    # Para qualquer outra rota, apresenta o panorama de preços.
    return layout_precos()


# Registra o callback responsável por atualizar a página de monitoramento.
#
# Um callback conecta componentes da interface às funções Python.
# Quando uma propriedade definida como Input muda, o Dash executa a função
# e utiliza os valores retornados para atualizar os componentes definidos
# em Output.
@app.callback(
    # Mensagem de status apresentada na página.
    Output("execution-status", "children"),
    # Contêiner que receberá os cartões de indicadores.
    Output("execution-kpis", "children"),
    # Figura Plotly exibida no gráfico de execuções.
    Output("dag-execution-chart", "figure"),
    # Registros apresentados na tabela de execuções das DAGs.
    Output("dag-execution-table", "data"),
    # Definição das colunas da tabela de execuções das DAGs.
    Output("dag-execution-table", "columns"),
    # Registros apresentados na tabela de tarefas.
    Output("task-execution-table", "data"),
    # Definição das colunas da tabela de tarefas.
    Output("task-execution-table", "columns"),
    # O clique no botão de atualização dispara o callback.
    Input("refresh-executions", "n_clicks"),
    # A passagem de cada intervalo também dispara o callback.
    Input("execution-interval", "n_intervals"),
)
def atualizar_monitoramento(_clicks, _interval):
    """Atualiza os indicadores e tabelas das execuções do Airflow.

    Args:
        _clicks: Número de cliques no botão de atualização.
        _interval: Contagem atual do intervalo automático.

    Returns:
        tuple: Status, KPIs, gráfico e dados das duas tabelas.
    """
    # O bloco try permite tratar erros que possam ocorrer durante
    # as consultas, o processamento dos dados ou a criação dos gráficos.
    try:
        # Consulta o histórico de execuções da DAG.
        # O resultado contém os estados, datas e duração das execuções.
        df_dag = carregar_execucoes_dag()

        # Consulta o histórico de execução das tarefas individuais.
        df_tasks = carregar_execucoes_tarefas()

        # Consulta os marcadores adicionais das execuções de teste.
        # Esses registros permitem identificar testes e cenários simulados.
        df_test_runs = carregar_execucoes_teste()

        # Verifica se a consulta de execuções da DAG retornou algum registro.
        # Se o DataFrame estiver vazio, não há dados para montar os indicadores,
        # o gráfico ou as tabelas.
        if df_dag.empty:
            return (
                "Nenhuma execução encontrada.",
                [],
                px.bar(title="Sem execuções"),
                [],
                [],
                [],
                [],
            )

        # Seleciona da tabela de testes apenas as colunas necessárias
        # para identificar se uma execução é teste e qual cenário foi usado.
        test_labels = df_test_runs[["dag_id", "run_id", "test", "api_scenario"]]

        # Relaciona os marcadores de teste às execuções da DAG.
        #
        # merge() realiza uma junção entre DataFrames.
        # on define as colunas utilizadas para relacionar os registros.
        # how="left" preserva todas as execuções da DAG, mesmo quando
        # não existe um marcador correspondente na tabela de testes.
        df_dag = df_dag.merge(
            test_labels,
            on=["dag_id", "run_id"],
            how="left",
        )

        # Aplica a mesma associação às tarefas.
        # Assim, cada tarefa também passa a carregar a informação
        # de teste e o cenário associado à execução da DAG.
        df_tasks = df_tasks.merge(
            test_labels,
            on=["dag_id", "run_id"],
            how="left",
        )

        # Percorre os dois DataFrames para padronizar os campos
        # relacionados à identificação de execuções de teste.
        for df in [df_dag, df_tasks]:
            # Converte a coluna test para o tipo boolean do Pandas.
            # fillna(False) transforma valores ausentes em False.
            # astype(bool) converte o resultado para o booleano convencional.
            #
            # Dessa forma, execuções sem marcador de teste são tratadas
            # como execuções que não foram identificadas como teste.
            df["test"] = df["test"].astype("boolean").fillna(False).astype(bool)

            # Preenche cenários ausentes com o texto "normal".
            # Isso permite apresentar um valor padronizado quando
            # a execução não possui um cenário de teste registrado.
            df["api_scenario"] = df["api_scenario"].fillna("normal")

        # Seleciona os detalhes adicionais das execuções de teste.
        # Esses campos ajudam a identificar o estado do teste,
        # a tarefa que falhou e a mensagem associada à falha.
        test_details = df_test_runs[
            [
                "dag_id",
                "run_id",
                "test_state",
                "failed_task_id",
                "failure_message",
            ]
        ]

        # Adiciona os detalhes de teste ao DataFrame das execuções da DAG.
        # A associação utiliza dag_id e run_id para identificar a execução.
        # how="left" mantém todas as execuções, mesmo que não tenham
        # informações adicionais de teste.
        df_dag = df_dag.merge(
            test_details,
            on=["dag_id", "run_id"],
            how="left",
        )

        # Calcula o total de execuções retornadas pela consulta.
        # len(df_dag) representa a quantidade de linhas do DataFrame.
        total = len(df_dag)

        # Conta quantas execuções possuem state igual a "success".
        # A comparação gera uma série booleana e sum() contabiliza os True.
        # int() converte o resultado para um inteiro convencional.
        sucessos = int((df_dag["state"] == "success").sum())

        # Conta quantas execuções possuem state igual a "failed".
        falhas = int((df_dag["state"] == "failed").sum())

        # Monta os cartões de indicadores que serão apresentados na página.
        # Cada html.Div representa um cartão visual.
        # html.H4 apresenta o rótulo e html.H2 apresenta o valor.
        # str() converte os valores numéricos para texto.
        # As propriedades de style definem fundo, espaçamento e flexibilidade.
        cards = [
            html.Div(
                [html.H4("Execuções"), html.H2(str(total))],
                style={"background": "white", "padding": "18px", "flex": "1"},
            ),
            html.Div(
                [html.H4("Sucessos"), html.H2(str(sucessos))],
                style={"background": "white", "padding": "18px", "flex": "1"},
            ),
            html.Div(
                [html.H4("Falhas"), html.H2(str(falhas))],
                style={"background": "white", "padding": "18px", "flex": "1"},
            ),
        ]

        # Agrupa as execuções pela coluna state e contabiliza
        # quantas execuções existem em cada estado.
        #
        # fillna("desconhecido") substitui estados ausentes.
        # value_counts() contabiliza as ocorrências de cada estado.
        # rename_axis() define o nome da coluna de agrupamento.
        # reset_index(name="quantidade") transforma o resultado em DataFrame,
        # criando a coluna quantidade com o total de execuções por estado.
        status_df = (
            df_dag["state"]
            .fillna("desconhecido")
            .value_counts()
            .rename_axis("status")
            .reset_index(name="quantidade")
        )

        # Cria um gráfico de barras com Plotly Express.
        # status_df é a origem dos dados.
        # x="status" define os estados no eixo horizontal.
        # y="quantidade" define o total de execuções no eixo vertical.
        # text="quantidade" apresenta o valor sobre as barras.
        # labels personaliza os nomes exibidos nos eixos.
        figure = px.bar(
            status_df,
            x="status",
            y="quantidade",
            title="Execuções por status",
            text="quantidade",
            labels={"status": "Status", "quantidade": "Execuções"},
        )

        # Percorre os DataFrames que serão enviados para as tabelas.
        for df in [df_dag, df_tasks]:
            # Percorre as colunas que armazenam datas e horários.
            for column in ["execution_date", "start_date", "end_date"]:
                # Verifica se a coluna existe no DataFrame atual.
                # Essa verificação evita tentar acessar uma coluna ausente.
                if column in df.columns:
                    # Converte os valores de data/hora para texto.
                    # Isso facilita a serialização dos registros para o Dash,
                    # que precisa receber valores compatíveis com JSON.
                    df[column] = df[column].astype(str)

        # Monta a definição das colunas da tabela de execuções.
        #
        # Cada coluna é representada por um dicionário com:
        # - name: nome apresentado no cabeçalho.
        # - id: identificador utilizado para acessar o campo nos registros.
        dag_columns = [{"name": col, "id": col} for col in df_dag.columns]

        # Monta a definição das colunas da tabela de tarefas.
        task_columns = [{"name": col, "id": col} for col in df_tasks.columns]

        # Retorna os sete valores na mesma ordem dos Outputs definidos
        # no início do callback.
        #
        # to_dict("records") converte cada DataFrame em uma lista de
        # dicionários, formato utilizado pela propriedade data do DataTable.
        return (
            f"{total} execuções encontradas no Airflow.",
            cards,
            figure,
            df_dag.to_dict("records"),
            dag_columns,
            df_tasks.to_dict("records"),
            task_columns,
        )

    # Captura qualquer exceção que ocorra durante a execução do callback.
    except Exception as error:
        # Retorna uma mensagem de erro e valores vazios para os componentes.
        # O gráfico recebe uma figura de falha, evitando deixar a propriedade
        # figure sem um objeto gráfico válido.
        return (
            f"Erro ao consultar metadados do Airflow: {error}",
            [],
            px.bar(title="Falha ao carregar dados"),
            [],
            [],
            [],
            [],
        )


# CALLBACK DE ATUALIZAÇÃO DO DASHBOARD DE PREÇOS


# Registra o callback responsável por atualizar a página de panorama de preços.
@app.callback(
    # Mensagem que informa o resultado da atualização.
    Output("status", "children"),
    # Contêiner dos cartões de indicadores gerais.
    Output("kpis", "children"),
    # Figura do gráfico de preços por categoria.
    Output("price-chart", "figure"),
    # Dados apresentados na tabela de categorias.
    Output("price-table", "data"),
    # Configuração das colunas da tabela.
    Output("price-table", "columns"),
    # Atualização manual pelo botão.
    Input("refresh", "n_clicks"),
    # Atualização automática pelo intervalo configurado no layout.
    Input("refresh-interval", "n_intervals"),
)
def atualizar_dashboard(_clicks, _interval):
    """Atualiza o panorama atual de preços por categoria.

    Args:
        _clicks: Número de cliques no botão de atualização.
        _interval: Contagem atual do intervalo automático.

    Returns:
        tuple: Status, KPIs, gráfico e dados da tabela de categorias.
    """
    # Trata possíveis erros de consulta ou processamento dos dados.
    try:
        # Recupera o snapshot mais recente de preços por categoria.
        # A função carregar_snapshot() consulta a tabela
        # shopbrasil_price_snapshot e retorna os dados em um DataFrame.
        df = carregar_snapshot()

        # Verifica se existem registros no snapshot.
        # Quando não existem dados, retorna uma mensagem orientativa,
        # uma lista vazia de cartões, um gráfico sem dados e tabelas vazias.
        if df.empty:
            return (
                "Ainda não existem métricas. Execute a DAG no Airflow.",
                [],
                px.bar(title="Sem dados disponíveis"),
                [],
                [],
            )

        # Soma a quantidade de produtos de todas as categorias.
        # O resultado representa o total de produtos considerados
        # no panorama de preços.
        total_produtos = int(df["product_count"].sum())

        # Calcula o preço médio geral ponderado pela quantidade de produtos.
        #
        # A multiplicação de average_price por product_count pondera
        # o preço médio de cada categoria pelo número de produtos nela.
        # sum() soma os valores ponderados de todas as categorias.
        # A divisão pelo total de produtos produz a média ponderada geral.
        #
        # A condição evita uma divisão por zero:
        # se total_produtos for zero, o resultado será 0.
        preco_medio_geral = (
            (df["average_price"] * df["product_count"]).sum() / total_produtos
            if total_produtos
            else 0
        )

        # Monta os cartões de indicadores gerais.
        #
        # O primeiro cartão apresenta a quantidade de categorias.
        # len(df) contabiliza quantas linhas existem no snapshot.
        #
        # O segundo cartão apresenta o total de produtos.
        # A formatação com :, utiliza separador de milhar.
        #
        # O terceiro cartão apresenta o preço médio ponderado.
        # :.2f formata o valor com duas casas decimais.
        cards = [
            html.Div(
                [html.H4("Categorias"), html.H2(str(len(df)))],
                style={"background": "white", "padding": "18px", "flex": "1"},
            ),
            html.Div(
                [html.H4("Produtos"), html.H2(f"{total_produtos:,}")],
                style={"background": "white", "padding": "18px", "flex": "1"},
            ),
            html.Div(
                [
                    html.H4("Preço médio ponderado"),
                    html.H2(f"$ {preco_medio_geral:.2f}"),
                ],
                style={"background": "white", "padding": "18px", "flex": "1"},
            ),
        ]

        # Cria o gráfico de barras com o preço médio de cada categoria.
        #
        # df é o DataFrame que contém os dados do snapshot.
        # x="category" define as categorias no eixo horizontal.
        # y="average_price" define o preço médio no eixo vertical.
        # title define o título do gráfico.
        # labels permite personalizar os nomes dos campos exibidos.
        # hover_data define informações adicionais apresentadas
        # quando o usuário posiciona o cursor sobre uma barra.
        figure = px.bar(
            df,
            x="category",
            y="average_price",
            title="Preço médio por categoria",
            labels={
                "category": "Categoria",
                "average_price": "Preço médio",
            },
            hover_data=[
                "product_count",
                "minimum_price",
                "maximum_price",
            ],
        )

        # Cria uma cópia do DataFrame original para preparar
        # os dados que serão enviados à tabela.
        # A cópia evita modificar diretamente o DataFrame utilizado no gráfico.
        display_df = df.copy()

        # Percorre as colunas que contêm datas.
        for column in ["execution_date", "updated_at"]:
            # Converte os valores de data/hora para texto.
            # Essa conversão facilita a serialização dos registros
            # para o formato esperado pelo componente DataTable.
            display_df[column] = display_df[column].astype(str)

        # Cria a configuração das colunas da tabela.
        #
        # Para cada coluna do DataFrame, cria um dicionário:
        # - name: texto apresentado no cabeçalho.
        # - id: identificador da coluna utilizado pelo DataTable.
        columns = [{"name": col, "id": col} for col in display_df.columns]

        # Retorna os cinco valores na mesma ordem dos Outputs do callback.
        #
        # to_dict("records") transforma o DataFrame em uma lista de
        # dicionários, formato esperado pela propriedade data da tabela.
        return (
            f"PostgreSQL conectado — {len(df)} categorias carregadas.",
            cards,
            figure,
            display_df.to_dict("records"),
            columns,
        )

    # Captura erros ocorridos durante a consulta ou montagem do dashboard.
    except Exception as error:
        # Retorna uma mensagem com a descrição do erro.
        # Os demais componentes recebem valores vazios ou um gráfico
        # indicando que ocorreu uma falha no carregamento.
        return (
            f"Erro ao consultar PostgreSQL: {error}",
            [],
            px.bar(title="Falha ao carregar dados"),
            [],
            [],
        )


# ============================================================
# CALLBACK DE ATUALIZAÇÃO DO HISTÓRICO DE PREÇOS POR PRODUTO
# ============================================================


# Registra o callback responsável por atualizar o seletor de produtos,
# os indicadores do produto escolhido e o gráfico de histórico.
@app.callback(
    # Opções disponíveis no dropdown.
    Output("product-selector", "options"),
    # Valor atualmente selecionado no dropdown.
    Output("product-selector", "value"),
    # Cartões com os indicadores do produto selecionado.
    Output("product-history-summary", "children"),
    # Figura do gráfico histórico.
    Output("product-history-chart", "figure"),
    # O clique no botão de atualização também atualiza os produtos.
    Input("refresh", "n_clicks"),
    # O intervalo automático também atualiza a lista e o histórico.
    Input("refresh-interval", "n_intervals"),
    # A mudança do produto selecionado dispara novamente o callback.
    Input("product-selector", "value"),
)
def atualizar_historico_produto(_clicks, _interval, product_id):
    """Atualiza os produtos disponíveis e o histórico do produto escolhido.

    Args:
        _clicks: Número de cliques no botão de atualização.
        _interval: Contagem atual do intervalo automático.
        product_id: Identificador selecionado no dropdown.

    Returns:
        tuple: Opções do seletor, valor selecionado, KPIs e gráfico.
    """
    # Trata erros de consulta, processamento ou construção do gráfico.
    try:
        # Consulta os produtos distintos disponíveis no histórico.
        # O retorno é um DataFrame com identificador, título e categoria.
        produtos = carregar_produtos_disponiveis()

        # Transforma os registros do DataFrame no formato de opções
        # esperado pelo componente dcc.Dropdown.
        #
        # Cada opção possui:
        # - label: texto apresentado ao usuário.
        # - value: valor interno associado à opção.
        #
        # itertuples(index=False) percorre as linhas do DataFrame
        # sem incluir o índice como parte de cada registro.
        #
        # int() converte product_id para inteiro.
        options = [
            {
                "label": f"{row.product_title} ({row.category})",
                "value": int(row.product_id),
            }
            for row in produtos.itertuples(index=False)
        ]

        # Se não houver produtos disponíveis, retorna:
        # - options: lista vazia de opções.
        # - None: nenhum produto selecionado.
        # - []: nenhum cartão de indicador.
        # - um gráfico de linha informando que não existem produtos.
        if produtos.empty:
            return options, None, [], px.line(title="Nenhum produto disponível")

        # Se nenhum produto tiver sido selecionado, define como padrão
        # o primeiro produto disponível no dropdown.
        #
        # options[0] acessa a primeira opção da lista.
        # ["value"] recupera o identificador interno desse produto.
        if product_id is None:
            product_id = options[0]["value"]

        # Consulta o histórico de preços do produto selecionado.
        # A função recebe o product_id e retorna os registros ordenados
        # pela data de execução.
        historico = carregar_historico_produto(product_id)

        # Verifica se a consulta retornou algum registro histórico.
        # Caso não exista histórico, mantém as opções e a seleção,
        # mas apresenta um gráfico informando a ausência de dados.
        if historico.empty:
            return (
                options,
                product_id,
                [],
                px.line(title="Sem histórico para o produto"),
            )

        # Recupera o preço atual a partir do último registro do histórico.
        #
        # iloc[-1] acessa a última linha do DataFrame.
        # ["price"] acessa o valor da coluna de preço.
        # float() converte o valor para número decimal.
        preco_atual = float(historico.iloc[-1]["price"])

        # Calcula o menor preço registrado para o produto.
        # min() retorna o menor valor da coluna price.
        preco_minimo = float(historico["price"].min())

        # Calcula o maior preço registrado para o produto.
        # max() retorna o maior valor da coluna price.
        preco_maximo = float(historico["price"].max())

        # Monta os três cartões de indicadores do produto selecionado.
        #
        # O primeiro apresenta o último preço registrado.
        # O segundo apresenta o menor preço histórico.
        # O terceiro apresenta o maior preço histórico.
        #
        # :.2f formata os valores com duas casas decimais.
        cards = [
            html.Div(
                [html.H4("Preço atual"), html.H2(f"$ {preco_atual:.2f}")],
                style={"background": "white", "padding": "18px", "flex": "1"},
            ),
            html.Div(
                [html.H4("Preço mínimo"), html.H2(f"$ {preco_minimo:.2f}")],
                style={"background": "white", "padding": "18px", "flex": "1"},
            ),
            html.Div(
                [html.H4("Preço máximo"), html.H2(f"$ {preco_maximo:.2f}")],
                style={"background": "white", "padding": "18px", "flex": "1"},
            ),
        ]

        # Cria um gráfico de linhas para apresentar a evolução do preço.
        #
        # historico é o DataFrame utilizado como fonte dos dados.
        # x="execution_date" posiciona as datas das execuções no eixo horizontal.
        # y="price" posiciona os preços no eixo vertical.
        # title utiliza o título do produto presente na última linha.
        # markers=True adiciona marcadores nos pontos de cada registro.
        # labels personaliza os nomes apresentados nos eixos.
        figura = px.line(
            historico,
            x="execution_date",
            y="price",
            title=f"Evolução de {historico.iloc[-1]['product_title']}",
            markers=True,
            labels={"execution_date": "Execução", "price": "Preço"},
        )

        # Retorna os quatro valores na ordem dos Outputs definidos:
        # opções do dropdown, produto selecionado, cartões e gráfico.
        return options, product_id, cards, figura

    # Captura erros durante a consulta ou montagem do histórico.
    except Exception as error:
        # Em caso de falha, retorna uma lista vazia de opções,
        # limpa a seleção, apresenta a mensagem de erro e disponibiliza
        # uma figura informando que houve falha no carregamento.
        return (
            [],
            None,
            [html.P(f"Erro ao carregar histórico: {error}")],
            px.line(title="Falha ao carregar histórico"),
        )


# ============================================================
# EXECUÇÃO DA APLICAÇÃO
# ============================================================

# Verifica se este arquivo Python está sendo executado diretamente.
# Isso evita iniciar o servidor automaticamente quando o módulo
# for importado por outro arquivo Python.
if __name__ == "__main__":
    # Inicia o servidor web do Dash.
    #
    # host="0.0.0.0" permite que a aplicação seja acessada de fora
    # do próprio container, por exemplo, por meio do mapeamento de portas
    # configurado no Docker Compose.
    #
    # port=8050 define a porta utilizada pelo servidor Dash.
    #
    # debug=False desativa o modo de depuração.
    app.run(host="0.0.0.0", port=8050, debug=False)
