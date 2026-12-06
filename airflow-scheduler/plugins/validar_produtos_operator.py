"""Operador customizado opcional para validação do schema de produtos.

O pipeline principal utiliza uma task TaskFlow para manter o encadeamento
de XComs simples. Este operador fica disponível como extensão demonstrativa
para cenários em que a equipe prefira encapsular a validação em um Operator.
"""

# Importa a classe BaseOperator do Apache Airflow.
#
# BaseOperator é a classe fundamental para criação de operadores customizados.
# Um operador representa uma unidade de trabalho executada pelo Airflow,
# como consultar uma API, validar dados ou executar uma transformação.
#
# Ao herdar de BaseOperator, a classe ValidarProdutosOperator passa a
# integrar a estrutura de execução e gerenciamento de tarefas do Airflow.
from airflow.models import BaseOperator

# =============================================================================
# OPERADOR CUSTOMIZADO — VALIDAR PRODUTOS
# =============================================================================


# Define um operador customizado chamado ValidarProdutosOperator.
#
# A herança de BaseOperator permite que essa classe seja utilizada
# como uma task dentro de uma DAG do Airflow.
#
# Sua responsabilidade é validar a estrutura dos produtos recebidos,
# verificando campos obrigatórios e tipos básicos dos valores.
class ValidarProdutosOperator(BaseOperator):
    """Valida campos obrigatórios e tipos básicos dos produtos.

    A validação é deliberadamente independente da fonte de dados para que o
    operador possa ser reutilizado em diferentes tarefas do pipeline.
    """

    # Define os campos que podem receber renderização de templates do Airflow.
    #
    # template_fields é um atributo reconhecido pelo mecanismo de templates
    # do Airflow, baseado no Jinja.
    #
    # Ao declarar "produtos", permitimos que o conteúdo desse atributo
    # seja processado como template antes da execução do operador.
    #
    # Isso possibilita, por exemplo, utilizar expressões Jinja
    # para obter valores de outras tarefas ou do contexto da DAG.
    template_fields = ("produtos",)

    # -------------------------------------------------------------------------
    # CONSTRUTOR — INICIALIZAÇÃO DO OPERADOR
    # -------------------------------------------------------------------------

    # Define o método construtor da classe.
    #
    # produtos:
    #   Recebe a lista de produtos que será validada.
    #
    # **kwargs:
    #   Recebe argumentos adicionais destinados ao BaseOperator.
    #
    # Entre os argumentos normalmente utilizados pelo Airflow estão:
    #   - task_id: identificador único da tarefa na DAG.
    #   - dag: referência à DAG à qual a tarefa pertence.
    #   - retries: quantidade de tentativas adicionais.
    #   - retry_delay: intervalo entre tentativas.
    #   - execution_timeout: tempo máximo permitido para execução.
    def __init__(self, produtos, **kwargs):
        """Inicializa o operador.

        Args:
            produtos: Lista de produtos recebida pela task anterior.
            **kwargs: Argumentos padrão aceitos por ``BaseOperator``.
        """
        # Executa o construtor da classe pai, BaseOperator.
        #
        # super() permite acessar os métodos da classe herdada.
        #
        # **kwargs encaminha os parâmetros recebidos para o Airflow,
        # permitindo que o operador utilize os recursos nativos
        # de configuração e gerenciamento de tarefas.
        super().__init__(**kwargs)

        # Armazena a lista de produtos recebida na instância do operador.
        #
        # O atributo self.produtos poderá ser acessado posteriormente
        # pelo método execute() durante a execução da task.
        self.produtos = produtos

    # -------------------------------------------------------------------------
    # EXECUÇÃO — VALIDAÇÃO DOS PRODUTOS
    # -------------------------------------------------------------------------

    # Método responsável por executar a lógica principal do operador.
    #
    # O Airflow chama execute() quando a task é efetivamente executada.
    #
    # context:
    #   Dicionário com informações do contexto de execução da tarefa.
    #
    # Esse contexto pode conter informações como:
    #   - dag: DAG em execução.
    #   - task: objeto da tarefa atual.
    #   - ti: instância da tarefa (TaskInstance).
    #   - execution_date/logical_date: referência temporal da execução.
    #   - params: parâmetros definidos para a execução.
    def execute(self, context):
        """Executa a validação dos produtos.

        Args:
            context: Dicionário de contexto fornecido pelo Airflow.

        Returns:
            list: Os mesmos produtos, quando todos forem válidos.

        Raises:
            ValueError: Quando a entrada não for uma lista ou contiver um
                produto inválido.
        """
        # ---------------------------------------------------------------------
        # 1. VALIDAÇÃO DA ENTRADA
        # ---------------------------------------------------------------------

        # Verifica duas condições:
        #
        # 1. Se self.produtos não é uma lista.
        # 2. Se a lista está vazia.
        #
        # isinstance() verifica se o objeto pertence ao tipo esperado.
        #
        # not self.produtos:
        #   Avalia como True quando a lista está vazia.
        #
        # O operador or significa que basta uma das condições
        # ser verdadeira para interromper a execução.
        #
        # Uma lista válida precisa conter pelo menos um produto.
        if not isinstance(self.produtos, list) or not self.produtos:
            # Levanta uma exceção ValueError quando a entrada não atende
            # ao formato esperado.
            #
            # O Airflow identificará a exceção como falha da task.
            # Caso existam retries configurados, poderá tentar novamente
            # conforme a política de execução definida na DAG.
            raise ValueError("A entrada precisa ser uma lista não vazia.")

        # ---------------------------------------------------------------------
        # 2. DEFINIÇÃO DOS CAMPOS OBRIGATÓRIOS
        # ---------------------------------------------------------------------

        # Define um conjunto (set) com os campos que todos os produtos
        # precisam possuir.
        #
        # Campos obrigatórios:
        #   id:
        #       Identificador do produto.
        #
        #   title:
        #       Nome ou título do produto.
        #
        #   price:
        #       Preço do produto.
        #
        #   category:
        #       Categoria à qual o produto pertence.
        #
        # O uso de set facilita operações de comparação entre conjuntos,
        # como a identificação de campos ausentes.
        obrigatorios = {"id", "title", "price", "category"}

        # ---------------------------------------------------------------------
        # 3. VALIDAÇÃO INDIVIDUAL DOS PRODUTOS
        # ---------------------------------------------------------------------

        # Percorre todos os produtos recebidos.
        #
        # enumerate() retorna dois valores em cada iteração:
        #
        # indice:
        #   Posição do produto na lista, começando em zero.
        #
        # produto:
        #   Conteúdo do produto na posição atual.
        #
        # Exemplo:
        #   índice 0 → primeiro produto.
        #   índice 1 → segundo produto.
        #   índice 2 → terceiro produto.
        #
        # Isso permite identificar exatamente qual registro
        # apresentou algum problema durante a validação.
        for indice, produto in enumerate(self.produtos):
            # -----------------------------------------------------------------
            # 3.1. VERIFICAÇÃO DO TIPO DO PRODUTO
            # -----------------------------------------------------------------

            # Verifica se cada produto é um dicionário Python.
            #
            # O formato esperado é:
            #
            # {
            #     "id": 1,
            #     "title": "Produto",
            #     "price": 100.0,
            #     "category": "Categoria"
            # }
            #
            # Caso o elemento não seja um dicionário, não será possível
            # acessar seus campos utilizando as respectivas chaves.
            if not isinstance(produto, dict):
                # Interrompe a execução informando a posição do elemento
                # que apresenta uma estrutura inválida.
                #
                # f-string permite inserir o valor de indice
                # diretamente na mensagem.
                raise ValueError(f"Produto na posição {indice} não é um objeto.")

            # -----------------------------------------------------------------
            # 3.2. VERIFICAÇÃO DOS CAMPOS OBRIGATÓRIOS
            # -----------------------------------------------------------------

            # Identifica quais campos obrigatórios não estão presentes
            # no dicionário do produto.
            #
            # A operação de diferença entre conjuntos (-) compara:
            #
            # obrigatorios:
            #   Conjunto com todos os campos exigidos.
            #
            # produto.keys():
            #   Conjunto de chaves existentes no dicionário do produto.
            #
            # O resultado contém apenas os campos que estão em obrigatorios,
            # mas não aparecem nas chaves do produto.
            #
            # Exemplo:
            #
            # obrigatorios = {"id", "title", "price", "category"}
            #
            # produto.keys() = {"id", "title", "price"}
            #
            # ausentes = {"category"}
            ausentes = obrigatorios - produto.keys()

            # Verifica se existe pelo menos um campo obrigatório ausente.
            #
            # Um conjunto vazio é avaliado como False.
            # Um conjunto com um ou mais elementos é avaliado como True.
            if ausentes:
                # Interrompe a execução e informa:
                #   - A posição do produto inválido.
                #   - Os campos obrigatórios que não foram encontrados.
                #
                # sorted() organiza os campos em ordem alfabética,
                # facilitando a leitura e a identificação do problema.
                raise ValueError(
                    f"Produto na posição {indice} sem campos: {sorted(ausentes)}"
                )

            # -----------------------------------------------------------------
            # 3.3. VALIDAÇÃO DO TIPO DO PREÇO
            # -----------------------------------------------------------------

            # Verifica se o campo price contém um número inteiro ou decimal.
            #
            # isinstance() permite informar uma tupla de tipos aceitos.
            #
            # Neste caso:
            #   int:
            #       Aceita valores inteiros, como 100.
            #
            #   float:
            #       Aceita valores decimais, como 99.90.
            #
            # Outros tipos, como str, list ou dict, serão rejeitados.
            #
            # Exemplo inválido:
            #   "price": "99.90"
            #
            # Exemplo válido:
            #   "price": 99.90
            if not isinstance(produto["price"], (int, float)):
                # Interrompe a execução quando o preço não é numérico.
                #
                # A mensagem identifica o produto pelo seu campo id.
                raise ValueError(f"Preço inválido no produto de id={produto['id']}.")

            # -----------------------------------------------------------------
            # 3.4. VALIDAÇÃO DO VALOR DO PREÇO
            # -----------------------------------------------------------------

            # Verifica se o preço é negativo.
            #
            # Mesmo que o valor seja numericamente válido, preços negativos
            # não são aceitos pela regra de validação deste operador.
            #
            # Exemplos:
            #   100.00 → válido.
            #   0.00   → válido.
            #   -10.00 → inválido.
            if produto["price"] < 0:
                # Interrompe a execução caso o preço seja inferior a zero.
                #
                # A mensagem identifica o produto que apresenta
                # o valor negativo.
                raise ValueError(f"Preço negativo no produto de id={produto['id']}.")

        # ---------------------------------------------------------------------
        # 4. REGISTRO DA VALIDAÇÃO NO LOG
        # ---------------------------------------------------------------------

        # Registra uma mensagem informativa no log da task.
        #
        # self.log:
        #   Logger disponibilizado pelo BaseOperator do Airflow.
        #
        # len(self.produtos):
        #   Retorna a quantidade de produtos que passaram pelas validações.
        #
        # Essa mensagem poderá ser visualizada nos logs da execução
        # da tarefa pela interface do Airflow.
        self.log.info("Schema validado para %s produtos.", len(self.produtos))

        # ---------------------------------------------------------------------
        # 5. RETORNO DOS DADOS VALIDADOS
        # ---------------------------------------------------------------------

        # Retorna a mesma lista de produtos recebida pelo operador.
        #
        # Nenhum produto é modificado ou transformado.
        #
        # O retorno pode ser utilizado pelo mecanismo de XCom do Airflow
        # para disponibilizar o resultado a tarefas posteriores,
        # desde que a configuração de execução permita esse retorno.
        #
        # Como a execução só chega até aqui quando todas as verificações
        # são aprovadas, o retorno representa uma lista validada.
        return self.produtos
