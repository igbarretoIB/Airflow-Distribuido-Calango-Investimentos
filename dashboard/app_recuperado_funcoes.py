"""Fun??es recuperadas do bytecode original do dashboard."""

def formatar_data(valor):
    if valor is not None:
        if pd.isna(valor):
            return 'â€”'
    else:
        return 'â€”'
    if isinstance(valor, str):
        return valor
    if isinstance(valor, (datetime, pd.Timestamp)):
        return valor.strftime('%d/%m/%Y %H:%M:%S')
    return str(valor)


def formatar_duracao(valor):
    if valor is not None:
        if pd.isna(valor):
            return 'â€”'
    else:
        return 'â€”'
    segundos = max(0, int(float(valor)))
    __temp_11, __temp_12 = divmod(segundos, 3600)
    horas = __temp_11
    resto = __temp_12
    __temp_14, __temp_15 = divmod(resto, 60)
    minutos = __temp_14
    segundos = __temp_15
    if horas:
        return str(horas) + 'h ' + format(minutos, '02d') + 'min'
    if minutos:
        return str(minutos) + 'min ' + format(segundos, '02d') + 's'
    return str(segundos) + 's'


def obter_status(status):
    __temp_16 = {healthy: 'SaudÃ¡vel', unhealthy: 'IndisponÃ\xadvel', warning:
        'AtenÃ§Ã£o', unknown: 'Sem informaÃ§Ã£o', success: 'Sucesso', running:
        'Executando', queued: 'Na fila', failed: 'Falha', scheduled: 'Agendada',
        up_for_retry: 'Nova tentativa'}
    __temp_18 = str(status).lower()
    if not status:
        return __temp_16.get(__temp_18, str('Desconhecido'))
    else:
        return __temp_16.get(__temp_18, str(status))


def cartao(titulo, valor, descricao, cor):
    return html.Div([html.P(titulo, className='calango-card-title'), html.P(str
        (valor), className='calango-metric', style={'color': cor}), html.P(
        descricao, className='calango-muted')], className='calango-card')


def cartao_servico(nome, status, detalhe):
    classe = {healthy: 'calango-status-healthy', warning:
        'calango-status-warning', unhealthy: 'calango-status-unhealthy'}.get(status
        , 'calango-status-warning')
    __temp_38 = html.Div([html.H3(nome, style={margin: '0', fontSize: '1rem'}),
        html.Span(obter_status(status), className='calango-status ' + str(
        classe))], style={display: 'flex', justifyContent: 'space-between',
        alignItems: 'center', gap: '0.5rem'})
    if not detalhe:
        return html.Div([__temp_38, html.P('Nenhum detalhe disponÃ\xadvel.',
            className='calango-muted', style={'marginBottom': 0})], className=
            'calango-card')
    else:
        return html.Div([__temp_38, html.P(detalhe, className='calango-muted',
            style={'marginBottom': 0})], className='calango-card')


def grafico_vazio(mensagem):
    figura = px.scatter(title=mensagem)
    figura.update_layout(template='plotly_white', xaxis={'visible': False},
        yaxis={'visible': False})
    return figura


def grafico_tendencia(dados):
    if dados.empty:
        return grafico_vazio('Sem execuÃ§Ãµes no perÃ\xadodo.')
    figura = px.bar(dados, x='dia', y='total', color='state', barmode='stack',
        color_discrete_map=CORES_ESTADO, labels={dia: 'Data', total:
        'ExecuÃ§Ãµes', state: 'Estado'}, title='ExecuÃ§Ãµes por dia')
    figura.update_layout(margin={l: 20, r: 20, t: 55, b: 20})
    return figura


def grafico_workers(dados):
    if dados.empty:
        return grafico_vazio('Sem histÃ³rico de workers.')
    figura = px.bar(dados.head(15), x='worker', y='total_tarefas', color=
        'total_tarefas', labels={worker: 'Worker', total_tarefas:
        'Tarefas registradas'}, title='Tarefas histÃ³ricas por worker')
    figura.update_layout(showlegend=False, margin={l: 20, r: 20, t: 55, b: 20})
    return figura


def construir_layout():
    return html.Div([html.Header([html.Div([html.H1('CALANGO', className=
        'calango-brand'), html.P('Monitoramento de Airflow distribuÃ\xaddo',
        className='calango-subtitle')]), html.Div([html.P(
        'Atividade 02 Â· Arquitetura distribuÃ\xadda'), html.P(
        'AtualizaÃ§Ã£o automÃ¡tica a cada ' + str(INTERVALO) + 's', style={
        'margin': 0})], className='calango-header-meta')], className=
        'calango-header'), html.Main([html.H2('Painel operacional', className=
        'calango-page-title'), html.P(
        'VisÃ£o consolidada das DAGs, tarefas, workers Celery e serviÃ§os da infraestrutura.'
        , className='calango-page-description'), dcc.Tabs(id='abas-dashboard',
        value='visao-geral', children=[dcc.Tab(label='VisÃ£o geral', value=
        'visao-geral'), dcc.Tab(label='DAGs e tarefas', value='dags-tarefas'),
        dcc.Tab(label='Workers e filas', value='workers-filas'), dcc.Tab(label=
        'Infraestrutura', value='infraestrutura')]), html.Div(id=
        'conteudo-dashboard'), html.Div(id='ultima-atualizacao', className=
        'calango-footer'), dcc.Interval(id='intervalo-atualizacao', interval=
        INTERVALO * 1000, n_intervals=0)], className='calango-content')],
        className='calango-app')


def atualizar_dashboard(aba, _intervalo):
    agora = carregar_ultima_atualizacao()
    horario = agora.strftime('%d/%m/%Y %H:%M:%S UTC')
    if aba == 'visao-geral':
        return montar_visao_geral(), 'Ãšltima atualizaÃ§Ã£o: ' + str(horario)
    if aba == 'dags-tarefas':
        return montar_dags_tarefas(), 'Ãšltima atualizaÃ§Ã£o: ' + str(horario)
    if aba == 'workers-filas':
        return montar_workers_filas(), 'Ãšltima atualizaÃ§Ã£o: ' + str(horario)
    return montar_infraestrutura(), 'Ãšltima atualizaÃ§Ã£o: ' + str(horario)


def montar_visao_geral():
    resumo = carregar_resumo()
    airflow = carregar_saude_airflow()
    redis = carregar_saude_redis()
    postgres = carregar_saude_postgres()
    celery = carregar_status_workers()
    execucoes = carregar_execucoes(10)
    tendencia = carregar_tendencia_execucoes(7)
    indicadores = html.Div([cartao('DAGs ativas', resumo.get('total_dags', 0)),
        cartao('ExecuÃ§Ãµes em andamento', resumo.get('execucoes_ativas', 0),
        cor='#3182ce'), cartao('Tarefas em execuÃ§Ã£o', resumo.get(
        'tarefas_ativas', 0), cor='#3182ce'), cartao('Tarefas na fila', resumo.
        get('tarefas_fila', 0), cor='#b7791f'), cartao(
        'ExecuÃ§Ãµes com sucesso', resumo.get('execucoes_sucesso', 0)), cartao(
        'Falhas de tarefas', resumo.get('tarefas_falha', 0), cor='#c43d4b')],
        className='calango-grid')
    servicos = html.Div([cartao_servico('Airflow API', airflow.get('status',
        'unknown'), airflow.get('mensagem')), cartao_servico('PostgreSQL',
        postgres.get('status', 'unknown'), postgres.get('mensagem')),
        cartao_servico('Redis', redis.get('status', 'unknown'), 'Fila ' + str(
        redis.get('fila')) + ': ' + str(redis.get('mensagens_na_fila')) +
        ' mensagens'), cartao_servico('Workers Celery', celery.get('status',
        'unknown'), str(celery.get('total_workers', 0)) +
        ' workers respondendo')], className='calango-grid')
    __temp_173 = []
    __temp_173.extend(('dag_id', 'run_id', 'state', 'start_date',
        'duracao_segundos'))
    return html.Div([html.H3('Indicadores', className='calango-section-title'),
        indicadores, html.H3('SaÃºde dos serviÃ§os', className=
        'calango-section-title'), servicos, html.Div([html.Div([dcc.Graph(
        figure=grafico_tendencia(tendencia), config={'displayModeBar': False})],
        className='calango-card'), html.Div([html.H3('ExecuÃ§Ãµes recentes',
        className='calango-card-title'), criar_tabela(execucoes, __temp_173,
        'tabela-execucoes-geral')], className='calango-card')], style={display:
        'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(320px, 1fr))',
        gap: '1rem'})])


def montar_dags_tarefas():
    dags = carregar_dags()
    execucoes = carregar_execucoes(50)
    tarefas = carregar_tarefas(limite=100)
    falhas = carregar_falhas_recentes(20)
    dags_exibicao = dags.rename(columns={dag_id: 'dag_id', nome: 'nome',
        pausada: 'pausada', ativa: 'ativa', proprietarios: 'proprietarios',
        max_active_runs: 'max_active_runs', max_active_tasks: 'max_active_tasks'})
    __temp_190 = []
    __temp_190.extend(('dag_id', 'nome', 'ativa', 'pausada', 'proprietarios',
        'max_active_runs', 'max_active_tasks'))
    __temp_194 = []
    __temp_194.extend(('dag_id', 'run_id', 'run_type', 'state', 'queued_at',
        'start_date', 'end_date', 'duracao_segundos'))
    __temp_198 = []
    __temp_198.extend(('dag_id', 'task_id', 'state', 'start_date', 'end_date',
        'duracao_segundos', 'tentativas', 'worker', 'queue', 'operator'))
    __temp_202 = []
    __temp_202.extend(('dag_id', 'task_id', 'run_id', 'start_date', 'end_date',
        'duracao_segundos'))
    return html.Div([html.H3('DAGs cadastradas', className=
        'calango-section-title'), criar_tabela(dags_exibicao, __temp_190,
        'tabela-dags'), html.H3('HistÃ³rico de execuÃ§Ãµes', className=
        'calango-section-title'), criar_tabela(execucoes, __temp_194,
        'tabela-execucoes'), html.H3('InstÃ¢ncias de tarefas', className=
        'calango-section-title'), criar_tabela(tarefas, __temp_198,
        'tabela-tarefas'), html.H3('Falhas recentes', className=
        'calango-section-title'), criar_tabela(falhas, __temp_202,
        'tabela-falhas')])


def montar_infraestrutura():
    airflow = carregar_saude_airflow()
    postgres = carregar_saude_postgres()
    redis = carregar_saude_redis()
    celery = carregar_status_workers()
    componentes_airflow = [('Airflow API', airflow.get('status', 'unknown')), (
        'Metadatabase', airflow.get('metadatabase', 'unknown')), ('Scheduler',
        airflow.get('scheduler', 'unknown')), ('Triggerer', airflow.get(
        'triggerer', 'unknown')), ('DAG Processor', airflow.get('dag_processor',
        'unknown'))]
    
    
    def __temp_268(comp_arg_0):
        __temp_269 = []
        for __temp_270 in comp_arg_0:
            __temp_271, __temp_272 = __temp_270
            nome = __temp_271
            status = __temp_272
            __temp_269.append({componente: nome, status: obter_status(status)})
            continue
        return __temp_269
    
    
    tabela = pd.DataFrame(__temp_268(iter(componentes_airflow)))
    if not postgres.get('banco'):
        __temp_278 = postgres.get('usuario')
    else:
        postgres.get('usuario')
    if not __temp_278:
        detalhes_postgres = 'Banco: ' + str('â€”') + ' | UsuÃ¡rio: ' + str('â€”'
            ) + ' | Somente leitura: ' + str(postgres.get('somente_leitura'))
    else:
        detalhes_postgres = 'Banco: ' + str('â€”') + ' | UsuÃ¡rio: ' + str(
            __temp_278) + ' | Somente leitura: ' + str(postgres.get(
            'somente_leitura'))
    detalhes_redis = 'Fila: ' + str(redis.get('fila', 'default')
        ) + ' | Mensagens: ' + str(redis.get('mensagens_na_fila', 'â€”'))
    __temp_284 = html.H3('SaÃºde dos serviÃ§os', className='calango-section-title')
    __temp_296 = html.Div([cartao_servico('Airflow', airflow.get('status',
        'unknown'), airflow.get('mensagem')), cartao_servico('PostgreSQL',
        postgres.get('status', 'unknown'), detalhes_postgres), cartao_servico(
        'Redis', redis.get('status', 'unknown'), detalhes_redis),
        cartao_servico('Celery', celery.get('status', 'unknown'), celery.get(
        'mensagem'))], className='calango-grid')
    __temp_297 = html.H3('Componentes internos do Airflow', className=
        'calango-section-title')
    __temp_299 = criar_tabela(tabela, ['componente', 'status'],
        'tabela-saude-airflow')
    __temp_300 = html.H3('SeguranÃ§a da conexÃ£o PostgreSQL', className=
        'calango-section-title')
    if postgres.get('somente_leitura'):
        __temp_302 = postgres.get('somente_leitura')
    else:
        postgres.get('somente_leitura')
    if __temp_302:
        __temp_304 = cartao('TransaÃ§Ã£o somente leitura', 'Sim',
            'Conta dedicada de monitoramento', cor=VERDE)
        __temp_305 = postgres.get('superusuario')
    else:
        cartao('TransaÃ§Ã£o somente leitura', 'Sim',
            'Conta dedicada de monitoramento', cor='#c43d4b')
        postgres.get('superusuario')
    if __temp_305 == 'off':
        return html.Div([__temp_284, __temp_296, __temp_297, __temp_299,
            __temp_300, html.Div([__temp_304, cartao('SuperusuÃ¡rio',
            obter_status('healthy'),
            'A conta do dashboard nÃ£o deve ser superusuÃ¡ria.')], className=
            'calango-grid'), html.P(
            'O FakeStore API nÃ£o estÃ¡ integrado ao monitoramento da infraestrutura atual e, por isso, nÃ£o Ã© apresentado como serviÃ§o ativo.'
            , className='calango-muted')])
    else:
        return html.Div([__temp_284, __temp_296, __temp_297, __temp_299,
            __temp_300, html.Div([__temp_304, cartao('SuperusuÃ¡rio',
            obter_status('warning'),
            'A conta do dashboard nÃ£o deve ser superusuÃ¡ria.')], className=
            'calango-grid'), html.P(
            'O FakeStore API nÃ£o estÃ¡ integrado ao monitoramento da infraestrutura atual e, por isso, nÃ£o Ã© apresentado como serviÃ§o ativo.'
            , className='calango-muted')])
