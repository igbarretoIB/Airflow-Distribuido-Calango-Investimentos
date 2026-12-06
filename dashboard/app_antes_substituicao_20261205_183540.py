"""Dashboard de monitoramento da arquitetura distribuÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â­da Calango."""

import os
from pathlib import Path
from datetime import datetime
from dotenv import load_dotenv

import pandas as pd
import plotly.express as px
from dash import Dash, Input, Output, dash_table, dcc, html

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

load_dotenv(Path(__file__).resolve().parents[1] / ".env", override=False)

# Identidade visual.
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

INTERVALO = max(10, int(os.getenv("DASH_REFRESH_INTERVAL", "30")))


def formatar_data(valor):
    """Formata datas para apresentaÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£o na interface."""
    if valor is None or pd.isna(valor):
        return "ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€šÃ‚Â"

    if isinstance(valor, str):
        return valor

    if isinstance(valor, (datetime, pd.Timestamp)):
        return valor.strftime("%d/%m/%Y %H:%M:%S")

    return str(valor)


def formatar_duracao(valor):
    """Converte duraÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£o em segundos para formato legÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â­vel."""
    if valor is None or pd.isna(valor):
        return "ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€šÃ‚Â"

    segundos = max(0, int(float(valor)))
    horas, resto = divmod(segundos, 3600)
    minutos, segundos = divmod(resto, 60)

    if horas:
        return f"{horas}h {minutos:02d}min"
    if minutos:
        return f"{minutos}min {segundos:02d}s"

    return f"{segundos}s"


def obter_status(status):
    """Traduz estados tÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â©cnicos para rÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â³tulos da interface."""
    return {
        "healthy": "SaudÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¡vel",
        "unhealthy": "IndisponÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â­vel",
        "warning": "AtenÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£o",
        "unknown": "Sem informaÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£o",
        "success": "Sucesso",
        "running": "Executando",
        "queued": "Na fila",
        "failed": "Falha",
        "scheduled": "Agendada",
        "up_for_retry": "Nova tentativa",
    }.get(str(status).lower(), str(status or "Desconhecido"))


def cartao(titulo, valor, descricao="", cor=VERDE):
    """Cria um cartÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£o de indicador."""
    return html.Div(
        [
            html.P(titulo, className="calango-card-title"),
            html.P(
                str(valor),
                className="calango-metric",
                style={"color": cor},
            ),
            html.P(descricao, className="calango-muted"),
        ],
        className="calango-card",
    )


def cartao_servico(nome, status, detalhe=""):
    """Cria um cartÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£o de saÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Âºde de serviÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§o."""
    classe = {
        "healthy": "calango-status-healthy",
        "warning": "calango-status-warning",
        "unhealthy": "calango-status-unhealthy",
    }.get(status, "calango-status-warning")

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
                detalhe or "Nenhum detalhe disponÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â­vel.",
                className="calango-muted",
                style={"marginBottom": 0},
            ),
        ],
        className="calango-card",
    )


def criar_tabela(dados, colunas, id_tabela, altura="420px"):
    """Cria tabela interativa com ordenaÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£o e paginaÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£o."""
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
            lambda valor: (
                formatar_data(valor)
                if isinstance(valor, (datetime, pd.Timestamp))
                else valor
            )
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
    """Retorna um grÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¡fico informativo quando nÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£o hÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¡ dados."""
    figura = px.scatter(title=mensagem)
    figura.update_layout(
        template="plotly_white",
        xaxis={"visible": False},
        yaxis={"visible": False},
    )
    return figura


def grafico_tendencia(dados):
    """Monta grÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¡fico de execuÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Âµes diÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¡rias por estado."""
    if dados.empty:
        return grafico_vazio("Sem execuÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Âµes no perÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â­odo.")

    figura = px.bar(
        dados,
        x="dia",
        y="total",
        color="state",
        barmode="stack",
        color_discrete_map=CORES_ESTADO,
        labels={
            "dia": "Data",
            "total": "ExecuÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Âµes",
            "state": "Estado",
        },
        title="ExecuÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Âµes por dia",
    )
    figura.update_layout(margin={"l": 20, "r": 20, "t": 55, "b": 20})
    return figura


def grafico_workers(dados):
    """Monta grÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¡fico da distribuiÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£o histÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â³rica de tarefas."""
    if dados.empty:
        return grafico_vazio("Sem histÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â³rico de workers.")

    figura = px.bar(
        dados.head(15),
        x="worker",
        y="total_tarefas",
        color="total_tarefas",
        labels={
            "worker": "Worker",
            "total_tarefas": "Tarefas registradas",
        },
        title="Tarefas histÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â³ricas por worker",
    )
    figura.update_layout(
        showlegend=False,
        margin={"l": 20, "r": 20, "t": 55, "b": 20},
    )
    return figura


def construir_layout():
    """Define a estrutura principal da aplicaÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£o."""
    return html.Div(
        [
            html.Header(
                [
                    html.Div(
                        [
                            html.H1("CALANGO", className="calango-brand"),
                            html.P(
                                "Monitoramento de Airflow distribuÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â­do",
                                className="calango-subtitle",
                            ),
                        ]
                    ),
                    html.Div(
                        [
                            html.P("Atividade 02 ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â· Arquitetura distribuÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â­da"),
                            html.P(
                                f"AtualizaÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£o automÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¡tica a cada {INTERVALO}s",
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
                    html.H2(
                        "Painel operacional",
                        className="calango-page-title",
                    ),
                    html.P(
                        "VisÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£o consolidada das DAGs, tarefas, workers Celery "
                        "e serviÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§os da infraestrutura.",
                        className="calango-page-description",
                    ),
                    dcc.Tabs(
                        id="abas-dashboard",
                        value="visao-geral",
                        children=[
                            dcc.Tab(
                                label="VisÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£o geral",
                                value="visao-geral",
                            ),
                            dcc.Tab(
                                label="DAGs e tarefas",
                                value="dags-tarefas",
                            ),
                            dcc.Tab(
                                label="Workers e filas",
                                value="workers-filas",
                            ),
                            dcc.Tab(
                                label="Infraestrutura",
                                value="infraestrutura",
                            ),
                        ],
                    ),
                    html.Div(id="conteudo-dashboard"),
                    html.Div(
                        id="ultima-atualizacao",
                        className="calango-footer",
                    ),
                    dcc.Interval(
                        id="intervalo-atualizacao",
                        interval=INTERVALO * 1000,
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
)
server = app.server
app.layout = construir_layout()


@app.callback(
    Output("conteudo-dashboard", "children"),
    Output("ultima-atualizacao", "children"),
    Input("abas-dashboard", "value"),
    Input("intervalo-atualizacao", "n_intervals"),
)
def atualizar_dashboard(aba, _intervalo):
    """Atualiza a aba selecionada usando os serviÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§os de monitoramento."""
    agora = carregar_ultima_atualizacao()
    horario = agora.strftime("%d/%m/%Y %H:%M:%S UTC")

    if aba == "visao-geral":
        return montar_visao_geral(), f"ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â¦Ãƒâ€šÃ‚Â¡ltima atualizaÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£o: {horario}"

    if aba == "dags-tarefas":
        return montar_dags_tarefas(), f"ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â¦Ãƒâ€šÃ‚Â¡ltima atualizaÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£o: {horario}"

    if aba == "workers-filas":
        return montar_workers_filas(), f"ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â¦Ãƒâ€šÃ‚Â¡ltima atualizaÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£o: {horario}"

    return montar_infraestrutura(), f"ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â¦Ãƒâ€šÃ‚Â¡ltima atualizaÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£o: {horario}"


def montar_visao_geral():
    """Monta a aba de indicadores gerais."""
    resumo = carregar_resumo()
    airflow = carregar_saude_airflow()
    redis = carregar_saude_redis()
    postgres = carregar_saude_postgres()
    celery = carregar_status_workers()
    execucoes = carregar_execucoes(10)
    tendencia = carregar_tendencia_execucoes(7)

    indicadores = html.Div(
        [
            cartao("DAGs ativas", resumo.get("total_dags", 0)),
            cartao(
                "ExecuÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Âµes em andamento",
                resumo.get("execucoes_ativas", 0),
                cor="#3182ce",
            ),
            cartao(
                "Tarefas em execuÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£o",
                resumo.get("tarefas_ativas", 0),
                cor="#3182ce",
            ),
            cartao(
                "Tarefas na fila",
                resumo.get("tarefas_fila", 0),
                cor="#b7791f",
            ),
            cartao(
                "ExecuÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Âµes com sucesso",
                resumo.get("execucoes_sucesso", 0),
            ),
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
                airflow.get("mensagem"),
            ),
            cartao_servico(
                "PostgreSQL",
                postgres.get("status", "unknown"),
                postgres.get("mensagem"),
            ),
            cartao_servico(
                "Redis",
                redis.get("status", "unknown"),
                (
                    f"Fila {redis.get('fila')}: "
                    f"{redis.get('mensagens_na_fila')} mensagens"
                ),
            ),
            cartao_servico(
                "Workers Celery",
                celery.get("status", "unknown"),
                (f"{celery.get('total_workers', 0)} workers respondendo"),
            ),
        ],
        className="calango-grid",
    )

    return html.Div(
        [
            html.H3("Indicadores", className="calango-section-title"),
            indicadores,
            html.H3("SaÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Âºde dos serviÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§os", className="calango-section-title"),
            servicos,
            html.Div(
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
                                "ExecuÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Âµes recentes",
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
            ),
        ]
    )


def montar_dags_tarefas():
    """Monta a aba de DAGs, execuÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Âµes e tarefas."""
    dags = carregar_dags()
    execucoes = carregar_execucoes(50)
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
            html.H3("DAGs cadastradas", className="calango-section-title"),
            criar_tabela(
                dags_exibicao,
                [
                    "dag_id",
                    "nome",
                    "ativa",
                    "pausada",
                    "proprietarios",
                    "max_active_runs",
                    "max_active_tasks",
                ],
                "tabela-dags",
            ),
            html.H3("HistÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â³rico de execuÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Âµes", className="calango-section-title"),
            criar_tabela(
                execucoes,
                [
                    "dag_id",
                    "run_id",
                    "run_type",
                    "state",
                    "queued_at",
                    "start_date",
                    "end_date",
                    "duracao_segundos",
                ],
                "tabela-execucoes",
            ),
            html.H3("InstÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¢ncias de tarefas", className="calango-section-title"),
            criar_tabela(
                tarefas,
                [
                    "dag_id",
                    "task_id",
                    "state",
                    "start_date",
                    "end_date",
                    "duracao_segundos",
                    "tentativas",
                    "worker",
                    "queue",
                    "operator",
                ],
                "tabela-tarefas",
            ),
            html.H3("Falhas recentes", className="calango-section-title"),
            criar_tabela(
                falhas,
                [
                    "dag_id",
                    "task_id",
                    "run_id",
                    "start_date",
                    "end_date",
                    "duracao_segundos",
                ],
                "tabela-falhas",
            ),
        ]
    )


def montar_workers_filas():
    """Monta a aba de workers, filas e parÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¢metros do autoscaler."""
    celery = carregar_status_workers()
    redis = carregar_saude_redis()
    historico = carregar_distribuicao_workers()

    workers = pd.DataFrame(celery.get("workers", []))
    parametros = {
        "MÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â­nimo de workers": os.getenv("AUTOSCALER_MIN_WORKERS", "1"),
        "Workers iniciais": os.getenv("AUTOSCALER_INITIAL_WORKERS", "3"),
        "MÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¡ximo de workers": os.getenv("AUTOSCALER_MAX_WORKERS", "5"),
        "ConcorrÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Âªncia por worker": os.getenv("CELERY_WORKER_CONCURRENCY", "2"),
        "Intervalo de verificaÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£o": (
            f"{os.getenv('AUTOSCALER_CHECK_INTERVAL', '10')} s"
        ),
        "Limite para escalar para cima": os.getenv(
            "AUTOSCALER_SCALE_UP_THRESHOLD", "2"
        ),
        "Limite para escalar para baixo": os.getenv(
            "AUTOSCALER_SCALE_DOWN_THRESHOLD", "0"
        ),
        "Cooldown": f"{os.getenv('AUTOSCALER_COOLDOWN', '30')} s",
        "EstabilizaÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£o de reduÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£o": os.getenv(
            "AUTOSCALER_SCALE_DOWN_STABILIZATION", "3"
        ),
    }

    tabela_parametros = pd.DataFrame(
        [{"parametro": chave, "valor": valor} for chave, valor in parametros.items()]
    )

    return html.Div(
        [
            html.H3("Estado atual do Celery", className="calango-section-title"),
            html.Div(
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
                    cartao(
                        "Mensagens na fila",
                        redis.get("mensagens_na_fila", "ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€šÃ‚Â"),
                        descricao=f"Fila: {redis.get('fila', 'default')}",
                    ),
                ],
                className="calango-grid",
            ),
            html.H3("Workers respondendo", className="calango-section-title"),
            criar_tabela(
                workers,
                [
                    "worker",
                    "status",
                    "tarefas_ativas",
                    "tarefas_reservadas",
                    "concorrencia",
                ],
                "tabela-workers",
            ),
            html.H3(
                "DistribuiÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£o histÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â³rica de tarefas",
                className="calango-section-title",
            ),
            html.Div(
                dcc.Graph(
                    figure=grafico_workers(historico),
                    config={"displayModeBar": False},
                ),
                className="calango-card",
            ),
            html.H3(
                "ParÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¢metros do autoscaler",
                className="calango-section-title",
            ),
            criar_tabela(
                tabela_parametros,
                ["parametro", "valor"],
                "tabela-autoscaler",
                altura="500px",
            ),
            html.P(
                "Os parÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¢metros sÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£o apenas informativos. "
                "O dashboard nÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£o executa operaÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Âµes de escalabilidade.",
                className="calango-muted",
            ),
        ]
    )


def montar_infraestrutura():
    """Monta a aba de saÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Âºde da infraestrutura."""
    airflow = carregar_saude_airflow()
    postgres = carregar_saude_postgres()
    redis = carregar_saude_redis()
    celery = carregar_status_workers()

    componentes_airflow = [
        ("Airflow API", airflow.get("status", "unknown")),
        ("Metadatabase", airflow.get("metadatabase", "unknown")),
        ("Scheduler", airflow.get("scheduler", "unknown")),
        ("Triggerer", airflow.get("triggerer", "unknown")),
        ("DAG Processor", airflow.get("dag_processor", "unknown")),
    ]

    tabela = pd.DataFrame(
        [
            {"componente": nome, "status": obter_status(status)}
            for nome, status in componentes_airflow
        ]
    )

    detalhes_postgres = (
        f"Banco: {postgres.get('banco') or 'ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€šÃ‚Â'} | "
        f"UsuÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¡rio: {postgres.get('usuario') or 'ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€šÃ‚Â'} | "
        f"Somente leitura: {postgres.get('somente_leitura')}"
    )

    detalhes_redis = (
        f"Fila: {redis.get('fila', 'default')} | "
        f"Mensagens: {redis.get('mensagens_na_fila', 'ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€šÃ‚Â')}"
    )

    return html.Div(
        [
            html.H3(
                "SaÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Âºde dos serviÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§os",
                className="calango-section-title",
            ),
            html.Div(
                [
                    cartao_servico(
                        "Airflow",
                        airflow.get("status", "unknown"),
                        airflow.get("mensagem"),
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
                    cartao_servico(
                        "Celery",
                        celery.get("status", "unknown"),
                        celery.get("mensagem"),
                    ),
                ],
                className="calango-grid",
            ),
            html.H3(
                "Componentes internos do Airflow",
                className="calango-section-title",
            ),
            criar_tabela(
                tabela,
                ["componente", "status"],
                "tabela-saude-airflow",
            ),
            html.H3(
                "SeguranÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§a da conexÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£o PostgreSQL",
                className="calango-section-title",
            ),
            html.Div(
                [
                    cartao(
                        "TransaÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£o somente leitura",
                        "Sim" if postgres.get("somente_leitura") else "NÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£o",
                        "Conta dedicada de monitoramento",
                        cor=(VERDE if postgres.get("somente_leitura") else "#c43d4b"),
                    ),
                    cartao(
                        "SuperusuÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¡rio",
                        obter_status(
                            "healthy"
                            if postgres.get("superusuario") == "off"
                            else "warning"
                        ),
                        "A conta do dashboard nÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£o deve ser superusuÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¡ria.",
                    ),
                ],
                className="calango-grid",
            ),
            html.P(
                "O FakeStore API nÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£o estÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¡ integrado ao monitoramento "
                "da infraestrutura atual e, por isso, nÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â£o ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â© apresentado "
                "como serviÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â§o ativo.",
                className="calango-muted",
            ),
        ]
    )


if __name__ == "__main__":
    porta = int(os.getenv("DASH_PORT", "8050"))
    app.run(host="0.0.0.0", port=porta, debug=False)
