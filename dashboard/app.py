"""Dashboard de monitoramento da arquitetura distribuída Calango."""

import os
from pathlib import Path
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parents[1] / ".env", override=False)

from datetime import datetime

import pandas as pd
import plotly.express as px
from dash import Dash, Input, Output, dash_table, dcc, html, no_update

from dashboard.services.airflow_monitor import (
    carregar_dags,
    carregar_distribuicao_workers,
    carregar_execucoes,
    carregar_falhas_recentes,
    carregar_resumo,
    carregar_tarefas,
    carregar_tendencia_execucoes,
    carregar_ultima_atualizacao,
)
from dashboard.services.celery_monitor import carregar_status_workers
from dashboard.services.health_monitor import (
    carregar_saude_airflow,
    carregar_saude_postgres,
    carregar_saude_redis,
)
from dashboard.services.marketplace_database import test_marketplace_connection
from dashboard.services.marketplace_monitor import (
    carregar_marketplace_carrinhos,
    carregar_marketplace_categorias,
    carregar_marketplace_produtos,
    carregar_marketplace_resumo,
    carregar_marketplace_usuarios,
)


VERDE = "#27845c"
VERDE_ESCURO = "#176342"
CINZA = "#6b7771"
FUNDO = "#f4f6f5"

CORES_ESTADO = {
    "success": "#27845c",
    "running": "#3182ce",
    "queued": "#b7791f",
    "failed": "#c43d4b",
    "scheduled": "#718096",
    "up_for_retry": "#805ad5",
}

px.defaults.template = "plotly_white"
px.defaults.color_discrete_sequence = [
    VERDE,
    "#3182ce",
    "#b7791f",
    "#c43d4b",
    "#805ad5",
]

# DASH_REFRESH_INTERVAL é definido em milissegundos no .env.
INTERVALO_MS = max(5_000, int(os.getenv("DASH_REFRESH_INTERVAL", "10000")))
INTERVALO_SEGUNDOS = INTERVALO_MS / 1000


def formatar_data(valor):
    """Formata datas para apresentação na interface."""
    if valor is None or pd.isna(valor):
        return "—"
    if isinstance(valor, str):
        return valor
    if isinstance(valor, (datetime, pd.Timestamp)):
        return valor.strftime("%d/%m/%Y %H:%M:%S")
    return str(valor)


def formatar_duracao(valor):
    """Converte duração em segundos para formato legível."""
    if valor is None or pd.isna(valor):
        return "—"

    segundos = max(0, int(float(valor)))
    horas, resto = divmod(segundos, 3600)
    minutos, segundos = divmod(resto, 60)

    if horas:
        return f"{horas}h {minutos:02d}min"
    if minutos:
        return f"{minutos}min {segundos:02d}s"
    return f"{segundos}s"


def obter_status(status):
    """Traduz estados técnicos para rótulos da interface."""
    mapa = {
        "healthy": "Saudável",
        "unhealthy": "Indisponível",
        "warning": "Atenção",
        "unknown": "Sem informação",
        "success": "Sucesso",
        "running": "Executando",
        "queued": "Na fila",
        "failed": "Falha",
        "scheduled": "Agendada",
        "up_for_retry": "Nova tentativa",
    }
    return mapa.get(str(status).lower(), str(status) if status else "Desconhecido")


def cartao(titulo, valor, descricao="", cor=VERDE):
    """Cria um cartão de indicador."""
    return html.Div(
        [
            html.P(titulo, className="calango-card-title"),
            html.P(str(valor), className="calango-metric", style={"color": cor}),
            html.P(descricao, className="calango-muted"),
        ],
        className="calango-card",
    )


def cartao_servico(nome, status, detalhe=""):
    """Cria um cartão de saúde de serviço."""
    classes = {
        "healthy": "calango-status-healthy",
        "warning": "calango-status-warning",
        "unhealthy": "calango-status-unhealthy",
    }
    classe = classes.get(status, "calango-status-warning")

    return html.Div(
        [
            html.Div(
                [
                    html.H3(nome, style={"margin": "0", "fontSize": "1rem"}),
                    html.Span(
                        obter_status(status),
                        className=f"calango-status {classe}",
                    ),
                ],
                style={
                    "display": "flex",
                    "justifyContent": "space-between",
                    "alignItems": "center",
                    "gap": "0.5rem",
                },
            ),
            html.P(
                detalhe or "Nenhum detalhe disponível.",
                className="calango-muted",
                style={"marginBottom": 0},
            ),
        ],
        className="calango-card",
    )


def criar_tabela(dados, colunas, id_tabela, altura="420px"):
    """Cria tabela interativa com ordenação e paginação."""
    if isinstance(dados, pd.DataFrame):
        registros = dados.copy()
    else:
        registros = pd.DataFrame(dados or [])

    if registros.empty:
        registros = pd.DataFrame(columns=colunas)

    registros = registros.replace({pd.NaT: None})
    registros = registros.astype(object).where(pd.notna(registros), None)

    for coluna in registros.columns:
        registros[coluna] = registros[coluna].map(
            lambda valor: formatar_data(valor)
            if isinstance(valor, (datetime, pd.Timestamp))
            else valor
        )

    return dash_table.DataTable(
        id=id_tabela,
        columns=[
            {"name": coluna.replace("_", " ").title(), "id": coluna}
            for coluna in colunas
        ],
        data=registros.to_dict("records"),
        page_size=12,
        sort_action="native",
        filter_action="native",
        style_table={"overflowX": "auto", "maxHeight": altura},
        style_cell={
            "textAlign": "left",
            "padding": "10px",
            "fontFamily": "Inter, Segoe UI, Arial",
            "fontSize": "0.82rem",
            "minWidth": "100px",
            "maxWidth": "280px",
            "whiteSpace": "normal",
        },
        style_header={
            "fontWeight": "700",
            "backgroundColor": "#e8f4ed",
            "border": "1px solid #dfe6e1",
        },
        style_data={
            "border": "1px solid #edf0ed",
            "backgroundColor": "#ffffff",
        },
        style_data_conditional=[
            {
                "if": {"filter_query": '{state} = "failed"'},
                "color": "#a52e3b",
                "fontWeight": "700",
            },
            {
                "if": {"filter_query": '{state} = "success"'},
                "color": VERDE_ESCURO,
            },
        ],
    )


def grafico_vazio(mensagem):
    """Retorna um gráfico informativo quando não há dados."""
    figura = px.scatter(title=mensagem)
    figura.update_layout(
        template="plotly_white",
        xaxis={"visible": False},
        yaxis={"visible": False},
    )
    return figura


def grafico_tendencia(dados):
    """Monta gráfico de execuções diárias por estado."""
    if dados.empty:
        return grafico_vazio("Sem execuções no período.")

    figura = px.bar(
        dados,
        x="dia",
        y="total",
        color="state",
        barmode="stack",
        color_discrete_map=CORES_ESTADO,
        labels={
            "dia": "Data",
            "total": "Execuções",
            "state": "Estado",
        },
        title="Execuções por dia",
    )
    figura.update_layout(margin={"l": 20, "r": 20, "t": 55, "b": 20})
    return figura


def grafico_workers(dados):
    """Monta gráfico da distribuição histórica de tarefas."""
    if dados.empty:
        return grafico_vazio("Sem histórico de workers.")

    figura = px.bar(
        dados.head(15),
        x="worker",
        y="total_tarefas",
        color="total_tarefas",
        labels={
            "worker": "Worker",
            "total_tarefas": "Tarefas registradas",
        },
        title="Tarefas históricas por worker",
    )
    figura.update_layout(
        showlegend=False,
        margin={"l": 20, "r": 20, "t": 55, "b": 20},
    )
    return figura


def construir_layout():
    """Define a estrutura principal da aplicação."""
    return html.Div(
        [
            html.Header(
                [
                    html.Div(
                        [
                            html.H1("CALANGO", className="calango-brand"),
                            html.P(
                                "Monitoramento de Airflow distribuído",
                                className="calango-subtitle",
                            ),
                        ]
                    ),
                    html.Div(
                        [
                            html.P("Atividade 02 · Arquitetura distribuída"),
                            html.P(
                                f"Atualização automática a cada {INTERVALO_SEGUNDOS:g} s",
                                style={"margin": 0},
                            ),
                        ],
                        className="calango-header-meta",
                    ),
                ],
                className="calango-header",
            ),
            html.Main(
                [
                    html.H2("Painel operacional", className="calango-page-title"),
                    html.P(
                        "Monitoramento do Airflow distribuído e dos dados do Marketplace.",
                        className="calango-page-description",
                    ),
                    dcc.Tabs(
                        id="abas-dashboard",
                        value="visao-geral",
                        children=[
                            dcc.Tab(label="Visão geral", value="visao-geral"),
                            dcc.Tab(label="DAGs e tarefas", value="dags-tarefas"),
                            dcc.Tab(label="Workers e filas", value="workers-filas"),
                            dcc.Tab(label="Infraestrutura", value="infraestrutura"),
                            dcc.Tab(label="Marketplace", value="marketplace"),
                        ],
                    ),
                    html.Div(id="conteudo-dashboard"),
                    html.Div(id="ultima-atualizacao", className="calango-footer"),
                    dcc.Interval(
                        id="intervalo-atualizacao",
                        interval=INTERVALO_MS,
                        n_intervals=0,
                    ),
                ],
                className="calango-content",
            ),
        ],
        className="calango-app",
    )


app = Dash(
    __name__,
    title="Calango | Monitoramento",
    update_title="Atualizando Calango...",
    suppress_callback_exceptions=True,
)
server = app.server
app.layout = construir_layout()
layout = app.layout


@app.callback(
    Output("conteudo-dashboard", "children"),
    Output("ultima-atualizacao", "children"),
    Input("abas-dashboard", "value"),
    Input("intervalo-atualizacao", "n_intervals"),
)
def atualizar_dashboard(aba, _intervalo):
    """Atualiza somente o conteúdo da aba selecionada."""
    montadores = {
        "visao-geral": montar_visao_geral,
        "dags-tarefas": montar_dags_tarefas,
        "workers-filas": montar_workers_filas,
        "infraestrutura": montar_infraestrutura,
        "marketplace": montar_marketplace,
    }

    montador = montadores.get(aba)
    agora = carregar_ultima_atualizacao()
    horario = agora.strftime("%d/%m/%Y %H:%M:%S UTC")

    if montador is None:
        conteudo = html.Div(
            [
                html.H3("Página não encontrada", className="calango-section-title"),
                html.P(f"A aba '{aba}' não possui uma página associada."),
            ],
            className="calango-card",
        )
        return conteudo, f"Última atualização: {horario}"

    try:
        conteudo = montador()
    except Exception:
        app.logger.exception("Falha ao atualizar a aba %s", aba)
        conteudo = html.Div(
            [
                html.H3(
                    "Não foi possível carregar esta página",
                    className="calango-section-title",
                ),
                html.P(
                    "Ocorreu um erro ao consultar os dados desta seção. "
                    "Verifique os logs do Dashboard para identificar a causa.",
                    className="calango-muted",
                ),
            ],
            className="calango-card",
        )

    return conteudo, f"Última atualização: {horario}"



@app.callback(
    Output("celery-status-visao-geral", "children"),
    Output("celery-metricas-workers", "children"),
    Output("celery-tabela-workers", "children"),
    Output("celery-status-infraestrutura", "children"),
    Input("abas-dashboard", "value"),
    Input("intervalo-atualizacao", "n_intervals"),
)
def atualizar_visualizacoes_celery(aba, _intervalo):
    """Atualiza apenas os componentes que dependem da inspeção remota do Celery."""
    saidas = [no_update, no_update, no_update, no_update]

    if aba not in {"visao-geral", "workers-filas", "infraestrutura"}:
        return tuple(saidas)

    try:
        celery = carregar_status_workers()
    except Exception:
        app.logger.exception("Falha ao consultar o estado dos workers Celery.")
        mensagem = cartao_servico(
            "Celery",
            "warning",
            "Não foi possível consultar os workers. A próxima atualização tentará novamente.",
        )
        if aba == "visao-geral":
            saidas[0] = mensagem
        elif aba == "workers-filas":
            saidas[1] = html.Div(
                [
                    cartao("Workers online", "—"),
                    cartao("Tarefas ativas", "—"),
                    cartao("Tarefas reservadas", "—"),
                ],
                className="calango-grid",
            )
            saidas[2] = mensagem
        elif aba == "infraestrutura":
            saidas[3] = mensagem
        return tuple(saidas)

    if aba == "visao-geral":
        saidas[0] = cartao_servico(
            "Workers Celery",
            celery.get("status", "unknown"),
            f"{celery.get('total_workers', 0)} workers respondendo",
        )

    elif aba == "workers-filas":
        saidas[1] = html.Div(
            [
                cartao("Workers online", celery.get("total_workers", 0)),
                cartao(
                    "Tarefas ativas",
                    celery.get("total_tarefas_ativas", 0),
                    cor="#3182ce",
                ),
                cartao(
                    "Tarefas reservadas",
                    celery.get("total_tarefas_reservadas", 0),
                    cor="#b7791f",
                ),
            ],
            className="calango-grid",
        )
        saidas[2] = criar_tabela(
            pd.DataFrame(celery.get("workers", [])),
            [
                "worker",
                "status",
                "tarefas_ativas",
                "tarefas_reservadas",
                "concorrencia",
            ],
            "tabela-workers",
        )

    elif aba == "infraestrutura":
        saidas[3] = cartao_servico(
            "Celery",
            celery.get("status", "unknown"),
            celery.get("mensagem", ""),
        )

    return tuple(saidas)


def montar_visao_geral():
    """Monta a aba de indicadores gerais."""
    resumo = carregar_resumo()
    airflow = carregar_saude_airflow()
    redis = carregar_saude_redis()
    postgres = carregar_saude_postgres()
    execucoes = carregar_execucoes(10)
    tendencia = carregar_tendencia_execucoes(7)

    indicadores = html.Div(
        [
            cartao("DAGs ativas", resumo.get("total_dags", 0)),
            cartao(
                "Execuções em andamento",
                resumo.get("execucoes_ativas", 0),
                cor="#3182ce",
            ),
            cartao(
                "Tarefas em execução",
                resumo.get("tarefas_ativas", 0),
                cor="#3182ce",
            ),
            cartao(
                "Tarefas na fila",
                resumo.get("tarefas_fila", 0),
                cor="#b7791f",
            ),
            cartao("Execuções com sucesso", resumo.get("execucoes_sucesso", 0)),
            cartao(
                "Falhas de tarefas",
                resumo.get("tarefas_falha", 0),
                cor="#c43d4b",
            ),
        ],
        className="calango-grid",
    )

    servicos = html.Div(
        [
            cartao_servico(
                "Airflow API",
                airflow.get("status", "unknown"),
                airflow.get("mensagem", ""),
            ),
            cartao_servico(
                "PostgreSQL",
                postgres.get("status", "unknown"),
                postgres.get("mensagem", ""),
            ),
            cartao_servico(
                "Redis",
                redis.get("status", "unknown"),
                f"Fila {redis.get('fila')}: "
                f"{redis.get('mensagens_na_fila')} mensagens",
            ),
            dcc.Loading(
                id="loading-celery-visao-geral",
                type="circle",
                custom_spinner=html.Div(
                    "Aguarde: atualizando status do Celery...",
                    className="calango-muted",
                    style={"padding": "1rem", "fontWeight": "600"},
                ),
                children=html.Div(
                    id="celery-status-visao-geral",
                    children=cartao_servico(
                        "Workers Celery",
                        "unknown",
                        "Aguardando atualização...",
                    ),
                ),
            ),
        ],
        className="calango-grid",
    )

    graficos = html.Div(
        [
            html.Div(
                [
                    dcc.Graph(
                        figure=grafico_tendencia(tendencia),
                        config={"displayModeBar": False},
                    )
                ],
                className="calango-card",
            ),
            html.Div(
                [
                    html.H3(
                        "Execuções recentes",
                        className="calango-card-title",
                    ),
                    criar_tabela(
                        execucoes,
                        [
                            "dag_id",
                            "run_id",
                            "state",
                            "start_date",
                            "duracao_segundos",
                        ],
                        "tabela-execucoes-geral",
                    ),
                ],
                className="calango-card",
            ),
        ],
        style={
            "display": "grid",
            "gridTemplateColumns": "repeat(auto-fit, minmax(320px, 1fr))",
            "gap": "1rem",
        },
    )

    return html.Div(
        [
            html.H3("Indicadores", className="calango-section-title"),
            indicadores,
            html.H3("Saúde dos serviços", className="calango-section-title"),
            servicos,
            graficos,
        ]
    )




def montar_dags_tarefas():
    """Monta a aba de DAGs, execuções e tarefas."""
    dags = carregar_dags()
    execucoes = carregar_execucoes(100)
    tarefas = carregar_tarefas(limite=100)
    falhas = carregar_falhas_recentes(20)

    dags_exibicao = dags.rename(
        columns={
            "dag_id": "dag_id",
            "nome": "nome",
            "pausada": "pausada",
            "ativa": "ativa",
            "proprietarios": "proprietarios",
            "max_active_runs": "max_active_runs",
            "max_active_tasks": "max_active_tasks",
        }
    )

    return html.Div(
        [
            html.H3("Linha do tempo das execuções", className="calango-section-title"),
            html.Div(
                [
                    dcc.Graph(
                        figure=grafico_gantt_execucoes(execucoes),
                        config={"displayModeBar": True, "scrollZoom": True},
                    )
                ],
                className="calango-card",
            ),
            html.H3("DAGs cadastradas", className="calango-section-title"),
            criar_tabela(
                dags_exibicao,
                [
                    "dag_id", "nome", "ativa", "pausada", "proprietarios",
                    "max_active_runs", "max_active_tasks",
                ],
                "tabela-dags",
            ),
            html.H3("Histórico de execuções", className="calango-section-title"),
            criar_tabela(
                execucoes,
                [
                    "dag_id", "run_id", "run_type", "state", "queued_at",
                    "start_date", "end_date", "duracao_segundos",
                ],
                "tabela-execucoes",
            ),
            html.H3("Instâncias de tarefas", className="calango-section-title"),
            criar_tabela(
                tarefas,
                [
                    "dag_id", "task_id", "state", "start_date", "end_date",
                    "duracao_segundos", "tentativas", "worker", "queue", "operator",
                ],
                "tabela-tarefas",
            ),
            html.H3("Falhas recentes", className="calango-section-title"),
            criar_tabela(
                falhas,
                [
                    "dag_id", "task_id", "run_id", "start_date", "end_date",
                    "duracao_segundos",
                ],
                "tabela-falhas",
            ),
        ]
    )

def grafico_gantt_execucoes(dados):
    if dados.empty:
        return grafico_vazio("Sem execuções com datas disponíveis.")

    grafico = dados.copy()
    grafico["inicio_gantt"] = pd.to_datetime(
        grafico["start_date"], errors="coerce", utc=True
    )
    grafico["fim_gantt"] = pd.to_datetime(
        grafico["end_date"], errors="coerce", utc=True
    )
    grafico["fim_gantt"] = grafico["fim_gantt"].fillna(
        pd.Timestamp.now(tz="UTC")
    )
    grafico = grafico.dropna(subset=["inicio_gantt"])
    grafico = grafico[grafico["fim_gantt"] >= grafico["inicio_gantt"]]

    if grafico.empty:
        return grafico_vazio("Sem execuções com datas válidas.")

    grafico["identificacao"] = (
        grafico["dag_id"].astype(str)
        + " | "
        + grafico["run_id"].astype(str)
    )

    figura = px.timeline(
        grafico,
        x_start="inicio_gantt",
        x_end="fim_gantt",
        y="dag_id",
        color="state",
        hover_name="identificacao",
        hover_data={
            "inicio_gantt": True,
            "fim_gantt": True,
            "duracao_segundos": True,
            "state": True,
            "dag_id": False,
        },
        color_discrete_map=CORES_ESTADO,
        labels={
            "dag_id": "DAG",
            "state": "Estado",
            "inicio_gantt": "Início",
            "fim_gantt": "Fim",
            "duracao_segundos": "Duração (s)",
        },
        title="Linha do tempo das execuções das DAGs",
    )
    figura.update_layout(
        template="plotly_white",
        xaxis_title="Período",
        yaxis_title="DAG",
        margin={"l": 20, "r": 20, "t": 55, "b": 20},
        legend_title="Estado",
    )
    figura.update_yaxes(autorange="reversed")
    return figura


def grafico_gantt_workers(dados):
    if dados.empty:
        return grafico_vazio("Sem tarefas com datas disponíveis.")

    grafico = dados.copy()
    grafico["inicio_gantt"] = pd.to_datetime(
        grafico["start_date"], errors="coerce", utc=True
    )
    grafico["fim_gantt"] = pd.to_datetime(
        grafico["end_date"], errors="coerce", utc=True
    )
    grafico["fim_gantt"] = grafico["fim_gantt"].fillna(
        pd.Timestamp.now(tz="UTC")
    )
    grafico = grafico.dropna(subset=["inicio_gantt", "worker"])
    grafico = grafico[grafico["fim_gantt"] >= grafico["inicio_gantt"]]

    if grafico.empty:
        return grafico_vazio("Sem tarefas com datas e workers identificados.")

    grafico["tarefa"] = (
        grafico["dag_id"].astype(str)
        + " / "
        + grafico["task_id"].astype(str)
    )

    figura = px.timeline(
        grafico,
        x_start="inicio_gantt",
        x_end="fim_gantt",
        y="worker",
        color="state",
        hover_name="tarefa",
        hover_data={
            "inicio_gantt": True,
            "fim_gantt": True,
            "duracao_segundos": True,
            "dag_id": True,
            "task_id": True,
            "worker": True,
            "state": True,
        },
        color_discrete_map=CORES_ESTADO,
        labels={
            "worker": "Worker",
            "state": "Estado",
            "inicio_gantt": "Início",
            "fim_gantt": "Fim",
            "duracao_segundos": "Duração (s)",
            "dag_id": "DAG",
            "task_id": "Tarefa",
        },
        title="Linha do tempo de tarefas por worker",
    )
    figura.update_layout(
        template="plotly_white",
        xaxis_title="Período",
        yaxis_title="Worker",
        margin={"l": 20, "r": 20, "t": 55, "b": 20},
        legend_title="Estado",
    )
    figura.update_yaxes(autorange="reversed")
    return figura


def montar_workers_filas():
    """Monta a aba de workers, filas e parâmetros do autoscaler."""
    redis = carregar_saude_redis()
    historico = carregar_distribuicao_workers()
    tarefas = carregar_tarefas(limite=200)

    parametros = {
        "Mínimo de workers": os.getenv("AUTOSCALER_MIN_WORKERS", "1"),
        "Workers iniciais": os.getenv("AUTOSCALER_INITIAL_WORKERS", "3"),
        "Máximo de workers": os.getenv("AUTOSCALER_MAX_WORKERS", "5"),
        "Concorrência por worker": os.getenv("CELERY_WORKER_CONCURRENCY", "2"),
        "Intervalo de verificação": (
            f"{os.getenv('AUTOSCALER_CHECK_INTERVAL', '10')} s"
        ),
        "Limite para escalar para cima": os.getenv(
            "AUTOSCALER_SCALE_UP_THRESHOLD", "2"
        ),
        "Limite para escalar para baixo": os.getenv(
            "AUTOSCALER_SCALE_DOWN_THRESHOLD", "0"
        ),
        "Cooldown": f"{os.getenv('AUTOSCALER_COOLDOWN', '30')} s",
        "Estabilização de redução": os.getenv(
            "AUTOSCALER_SCALE_DOWN_STABILIZATION", "3"
        ),
    }

    tabela_parametros = pd.DataFrame(
        [{"parametro": chave, "valor": valor}
         for chave, valor in parametros.items()]
    )

    return html.Div(
        [
            html.H3("Estado atual do Celery", className="calango-section-title"),
            html.Div(
                [
                    dcc.Loading(
                        id="loading-celery-metricas-workers",
                        type="circle",
                        custom_spinner=html.Div(
                            "Aguarde: atualizando métricas dos workers...",
                            className="calango-muted",
                            style={"padding": "1rem", "fontWeight": "600"},
                        ),
                        children=html.Div(
                            id="celery-metricas-workers",
                            children=html.Div(
                                "Aguardando atualização das métricas do Celery...",
                                className="calango-card calango-muted",
                            ),
                        ),
                    ),
                    cartao(
                        "Mensagens na fila",
                        redis.get("mensagens_na_fila", "—"),
                        descricao=f"Fila: {redis.get('fila', 'default')}",
                    ),
                ],
                className="calango-grid",
            ),
            html.H3(
                "Linha do tempo de tarefas por worker",
                className="calango-section-title",
            ),
            html.Div(
                [
                    dcc.Graph(
                        figure=grafico_gantt_workers(tarefas),
                        config={"displayModeBar": True, "scrollZoom": True},
                    )
                ],
                className="calango-card",
            ),
            html.H3("Workers respondendo", className="calango-section-title"),
            dcc.Loading(
                id="loading-celery-tabela-workers",
                type="circle",
                custom_spinner=html.Div(
                    "Aguarde: consultando workers...",
                    className="calango-muted",
                    style={"padding": "1rem", "fontWeight": "600"},
                ),
                children=html.Div(
                    id="celery-tabela-workers",
                    children=html.Div(
                        "Aguardando atualização da lista de workers...",
                        className="calango-card calango-muted",
                    ),
                ),
            ),
            html.H3(
                "Distribuição histórica de tarefas",
                className="calango-section-title",
            ),
            html.Div(
                [
                    dcc.Graph(
                        figure=grafico_workers(historico),
                        config={"displayModeBar": False},
                    )
                ],
                className="calango-card",
            ),
            html.H3(
                "Parâmetros do autoscaler",
                className="calango-section-title",
            ),
            criar_tabela(
                tabela_parametros,
                ["parametro", "valor"],
                "tabela-autoscaler",
                altura="500px",
            ),
            html.P(
                "Os parâmetros são apenas informativos. O dashboard não "
                "executa operações de escalabilidade.",
                className="calango-muted",
            ),
        ]
    )


def montar_infraestrutura():
    """Monta a aba de saúde da infraestrutura."""
    airflow = carregar_saude_airflow()
    postgres = carregar_saude_postgres()
    redis = carregar_saude_redis()

    componentes = [
        ("Airflow API", airflow.get("status", "unknown")),
        ("Metadatabase", airflow.get("metadatabase", "unknown")),
        ("Scheduler", airflow.get("scheduler", "unknown")),
        ("Triggerer", airflow.get("triggerer", "unknown")),
        ("DAG Processor", airflow.get("dag_processor", "unknown")),
    ]

    tabela_componentes = pd.DataFrame(
        [
            {"componente": nome, "status": obter_status(status)}
            for nome, status in componentes
        ]
    )

    detalhes_postgres = (
        f"Banco: {postgres.get('banco') or '—'} | "
        f"Usuário: {postgres.get('usuario') or '—'} | "
        f"Somente leitura: {postgres.get('somente_leitura')}"
    )

    detalhes_redis = (
        f"Fila: {redis.get('fila', 'default')} | "
        f"Mensagens: {redis.get('mensagens_na_fila', '—')}"
    )

    servicos = html.Div(
        [
            cartao_servico(
                "Airflow API",
                airflow.get("status", "unknown"),
                airflow.get("mensagem", ""),
            ),
            cartao_servico(
                "PostgreSQL",
                postgres.get("status", "unknown"),
                detalhes_postgres,
            ),
            cartao_servico(
                "Redis",
                redis.get("status", "unknown"),
                detalhes_redis,
            ),
            dcc.Loading(
                id="loading-celery-infraestrutura",
                type="circle",
                custom_spinner=html.Div(
                    "Aguarde: verificando Celery...",
                    className="calango-muted",
                    style={"padding": "1rem", "fontWeight": "600"},
                ),
                children=html.Div(
                    id="celery-status-infraestrutura",
                    children=cartao_servico(
                        "Celery",
                        "unknown",
                        "Aguardando verificação...",
                    ),
                ),
            ),
        ],
        className="calango-grid",
    )

    seguranca = html.Div(
        [
            cartao(
                "Transação somente leitura",
                "Sim" if postgres.get("somente_leitura") else "Não",
                "Conta dedicada de monitoramento",
                cor=VERDE if postgres.get("somente_leitura") else "#c43d4b",
            ),
            cartao(
                "Superusuário",
                obter_status(
                    "healthy"
                    if postgres.get("superusuario") == "off"
                    else "warning"
                ),
                "A conta do dashboard não deve ser superusuária.",
            ),
        ],
        className="calango-grid",
    )

    return html.Div(
        [
            html.H3("Saúde dos serviços", className="calango-section-title"),
            servicos,
            html.H3(
                "Componentes internos do Airflow",
                className="calango-section-title",
            ),
            criar_tabela(
                tabela_componentes,
                ["componente", "status"],
                "tabela-saude-airflow",
            ),
            html.H3(
                "Segurança da conexão PostgreSQL",
                className="calango-section-title",
            ),
            seguranca,
            html.P(
                "O FakeStore API não está integrado ao monitoramento da "
                "infraestrutura atual e, por isso, não é apresentado como "
                "serviço ativo.",
                className="calango-muted",
            ),
        ]
    )



def montar_marketplace():
    """Monta a página de indicadores e dados persistidos do Marketplace."""
    conexao = test_marketplace_connection()
    resumo = carregar_marketplace_resumo()
    usuarios = carregar_marketplace_usuarios(limite=100)
    produtos = carregar_marketplace_produtos(limite=100)
    carrinhos = carregar_marketplace_carrinhos(limite=100)
    categorias = carregar_marketplace_categorias()

    indicadores = html.Div(
        [
            cartao("Usuários", resumo.get("total_usuarios", 0)),
            cartao("Produtos", resumo.get("total_produtos", 0)),
            cartao("Carrinhos", resumo.get("total_carrinhos", 0)),
            cartao(
                "Unidades em carrinhos",
                resumo.get("unidades_em_carrinhos", 0),
                cor="#3182ce",
            ),
        ],
        className="calango-grid",
    )

    if categorias.empty:
        grafico_categorias = grafico_vazio(
            "Ainda não existem produtos para agrupar por categoria."
        )
    else:
        grafico_categorias = px.bar(
            categorias,
            x="categoria",
            y="quantidade",
            color="categoria",
            labels={
                "categoria": "Categoria",
                "quantidade": "Quantidade de produtos",
            },
            title="Produtos por categoria",
        )
        grafico_categorias.update_layout(
            showlegend=False,
            margin={"l": 20, "r": 20, "t": 55, "b": 20},
        )

    detalhes_conexao = (
        f"Banco: {conexao.get('database_name', '—')} | "
        f"Usuário: {conexao.get('database_user', '—')} | "
        f"Somente leitura: "
        f"{'Sim' if conexao.get('read_only') == 'on' else 'Não'}"
    )

    ultima_ingestao = formatar_data(resumo.get("ultima_ingestao"))

    return html.Div(
        [
            html.H3("Resumo do Marketplace", className="calango-section-title"),
            cartao_servico(
                "PostgreSQL Calango",
                "healthy" if conexao.get("read_only") == "on" else "warning",
                detalhes_conexao,
            ),
            indicadores,
            html.Div(
                [
                    cartao(
                        "Última ingestão",
                        ultima_ingestao,
                        "Horário registrado no banco de dados",
                    )
                ],
                className="calango-grid",
            ),
            html.H3(
                "Distribuição por categoria",
                className="calango-section-title",
            ),
            html.Div(
                [
                    dcc.Graph(
                        figure=grafico_categorias,
                        config={"displayModeBar": False},
                    )
                ],
                className="calango-card",
            ),
            html.H3("Produtos", className="calango-section-title"),
            criar_tabela(
                produtos,
                [
                    "id", "title", "category", "price",
                    "rating_rate", "rating_count", "ingested_at",
                ],
                "tabela-marketplace-produtos",
            ),
            html.H3("Usuários", className="calango-section-title"),
            criar_tabela(
                usuarios,
                [
                    "id", "username", "email", "first_name",
                    "last_name", "city", "zipcode",
                ],
                "tabela-marketplace-usuarios",
            ),
            html.H3("Carrinhos", className="calango-section-title"),
            criar_tabela(
                carrinhos,
                [
                    "id", "user_id", "cart_date", "tipos_produtos",
                    "total_unidades", "ingested_at",
                ],
                "tabela-marketplace-carrinhos",
            ),
            html.P(
                "Os dados desta página são consultados no banco calango_api. "
                "A conexão é configurada separadamente do banco de metadados "
                "do Airflow e opera em modo somente leitura.",
                className="calango-muted",
            ),
        ]
    )


if __name__ == "__main__":
    porta = int(os.getenv("DASH_PORT", "8050"))
    app.run(host="0.0.0.0", port=porta, debug=False)
