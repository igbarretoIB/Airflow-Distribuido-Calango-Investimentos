"""Consultas operacionais somente leitura do banco de metadados Airflow."""

from datetime import UTC, datetime

import pandas as pd

from dashboard.services.database import fetch_all, fetch_one


def carregar_resumo() -> dict:
    """Retorna indicadores gerais das DAGs e execuÃ§Ãµes."""
    query = """
        SELECT
            (SELECT COUNT(*) FROM dag
             WHERE is_active = TRUE AND is_subdag = FALSE) AS total_dags,

            (SELECT COUNT(*) FROM dag
             WHERE is_active = TRUE AND is_paused = TRUE
             AND is_subdag = FALSE) AS dags_pausadas,

            (SELECT COUNT(*) FROM dag_run
             WHERE state = 'running') AS execucoes_ativas,

            (SELECT COUNT(*) FROM dag_run
             WHERE state = 'success') AS execucoes_sucesso,

            (SELECT COUNT(*) FROM dag_run
             WHERE state = 'failed') AS execucoes_falha,

            (SELECT COUNT(*) FROM task_instance
             WHERE state = 'running') AS tarefas_ativas,

            (SELECT COUNT(*) FROM task_instance
             WHERE state = 'queued') AS tarefas_fila,

            (SELECT COUNT(*) FROM task_instance
             WHERE state = 'failed') AS tarefas_falha
    """

    return fetch_one(query) or {}


def carregar_dags() -> pd.DataFrame:
    """Lista as DAGs cadastradas e seus principais atributos."""
    query = """
        SELECT
            dag_id,
            COALESCE(dag_display_name, dag_id) AS nome,
            is_paused AS pausada,
            is_active AS ativa,
            is_subdag AS subdag,
            owners AS proprietarios,
            max_active_runs,
            max_active_tasks,
            last_parsed_time AS ultima_leitura,
            next_dagrun AS proxima_execucao
        FROM dag
        WHERE is_subdag = FALSE
        ORDER BY dag_id
    """

    return pd.DataFrame(fetch_all(query))


def carregar_execucoes(limite: int = 30) -> pd.DataFrame:
    """Lista as execuÃ§Ãµes mais recentes das DAGs."""
    query = """
        SELECT
            dr.dag_id,
            dr.run_id,
            dr.run_type,
            dr.state,
            dr.queued_at,
            dr.start_date,
            dr.end_date,
            CASE
                WHEN dr.start_date IS NOT NULL
                THEN ROUND(
                    EXTRACT(EPOCH FROM (
                        COALESCE(dr.end_date, NOW()) - dr.start_date
                    ))::numeric,
                    2
                )
                ELSE NULL
            END AS duracao_segundos
        FROM dag_run dr
        ORDER BY COALESCE(dr.start_date, dr.queued_at) DESC NULLS LAST
        LIMIT :limite
    """

    return pd.DataFrame(fetch_all(query, {"limite": limite}))


def carregar_tarefas(
    dag_id: str | None = None,
    limite: int = 100,
) -> pd.DataFrame:
    """Lista instÃ¢ncias recentes de tarefas, opcionalmente por DAG."""
    query = """
        SELECT
            ti.dag_id,
            ti.task_id,
            ti.run_id,
            ti.state,
            ti.start_date,
            ti.end_date,
            ROUND(ti.duration::numeric, 2) AS duracao_segundos,
            ti.try_number AS tentativas,
            ti.hostname AS worker,
            ti.queue,
            ti.operator
        FROM task_instance ti
        WHERE (:dag_id IS NULL OR ti.dag_id = :dag_id)
        ORDER BY COALESCE(ti.start_date, ti.queued_dttm) DESC NULLS LAST
        LIMIT :limite
    """

    return pd.DataFrame(
        fetch_all(
            query,
            {"dag_id": dag_id or None, "limite": limite},
        )
    )


def carregar_distribuicao_workers() -> pd.DataFrame:
    """Agrupa tarefas por hostname do worker."""
    query = """
        SELECT
            COALESCE(hostname, 'NÃ£o identificado') AS worker,
            COUNT(*) AS total_tarefas,
            COUNT(*) FILTER (WHERE state = 'success') AS sucesso,
            COUNT(*) FILTER (WHERE state = 'failed') AS falha,
            COUNT(*) FILTER (WHERE state = 'running') AS executando,
            COUNT(*) FILTER (WHERE state = 'queued') AS aguardando
        FROM task_instance
        WHERE hostname IS NOT NULL
        GROUP BY hostname
        ORDER BY total_tarefas DESC
    """

    return pd.DataFrame(fetch_all(query))


def carregar_falhas_recentes(limite: int = 20) -> pd.DataFrame:
    """Lista falhas recentes sem expor conteÃºdo de logs."""
    query = """
        SELECT
            dag_id,
            task_id,
            run_id,
            start_date,
            end_date,
            ROUND(duration::numeric, 2) AS duracao_segundos
        FROM task_fail
        ORDER BY start_date DESC NULLS LAST
        LIMIT :limite
    """

    return pd.DataFrame(fetch_all(query, {"limite": limite}))


def carregar_tendencia_execucoes(dias: int = 7) -> pd.DataFrame:
    """Agrupa execuÃ§Ãµes por dia e estado no perÃ­odo solicitado."""
    query = """
        SELECT
            DATE_TRUNC('day', start_date)::date AS dia,
            state,
            COUNT(*) AS total
        FROM dag_run
        WHERE start_date >= NOW() - (:dias * INTERVAL '1 day')
        GROUP BY DATE_TRUNC('day', start_date)::date, state
        ORDER BY dia
    """

    return pd.DataFrame(fetch_all(query, {"dias": dias}))


def carregar_ultima_atualizacao() -> datetime:
    """Retorna o horÃ¡rio UTC atual para identificar a atualizaÃ§Ã£o do painel."""
    return datetime.now(UTC)
