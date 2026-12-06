# Guia do Usuário — Guess Game

## 1. Apresentação

O **Guess Game** é uma aplicação web de adivinhação desenvolvida a partir do projeto-base disponibilizado pelo professor no GitHub.

O objetivo do jogo é permitir que um jogador crie uma partida definindo uma senha secreta e que outro jogador tente descobrir essa senha por meio de tentativas.

A cada tentativa, o sistema compara a sequência informada com a senha original e fornece informações sobre a quantidade de caracteres que estão nas posições corretas e a quantidade de caracteres que pertencem à senha, mas aparecem em posições diferentes.

A aplicação utiliza uma arquitetura composta por:

- **Frontend:** interface web desenvolvida com React e TypeScript.
- **Backend:** API desenvolvida com Python e Flask.
- **Banco de dados:** PostgreSQL para persistência das partidas na configuração Docker.
- **NGINX:** servidor web responsável por disponibilizar o frontend e encaminhar as chamadas da API para o backend.
- **Docker Compose:** ferramenta utilizada para construir e executar os serviços da aplicação.
- **MkDocs:** ferramenta utilizada para gerar a documentação técnica do projeto.

Este guia apresenta os procedimentos necessários para preparar o ambiente, executar o sistema, acessar suas funcionalidades, criar uma partida e jogar.

---

## 2. Origem e desenvolvimento do projeto

### 2.1. Projeto-base do professor

O desenvolvimento começou a partir do repositório disponibilizado pelo professor:

**Repositório original:**

https://github.com/fams/guess_game

O projeto original apresenta uma implementação de um jogo de adivinhação utilizando Flask. Sua proposta é permitir a criação de partidas e a realização de tentativas para descobrir uma senha.

O README original descreve funcionalidades como:

- Criação de um novo jogo com uma senha definida pelo usuário.
- Geração de um identificador para a partida (`game_id`).
- Armazenamento da senha codificada em Base64.
- Comparação entre a senha e as tentativas realizadas.
- Retorno de dicas sobre os caracteres corretos e suas posições.

### 2.2. Evolução da aplicação

A partir do código-base, o projeto foi organizado e ampliado para oferecer uma aplicação web com frontend e backend independentes.

As principais tecnologias e responsabilidades da versão desenvolvida são:

| Tecnologia | Responsabilidade |
|---|---|
| Python | Linguagem utilizada no backend |
| Flask | Construção da API |
| React | Construção da interface web |
| TypeScript | Tipagem estática no frontend |
| PostgreSQL | Persistência de dados na configuração Docker |
| NGINX | Disponibilização do frontend e proxy reverso da API |
| Docker | Empacotamento dos serviços em containers |
| Docker Compose | Orquestração dos serviços |
| MkDocs | Geração do site de documentação |

A aplicação também possui estrutura de testes automatizados e documentação técnica.

### 2.3. Arquitetura de execução

Na configuração Docker Compose, os serviços principais da aplicação são:

1. **database:** disponibiliza o PostgreSQL.
2. **backend:** executa a API Flask e acessa o banco de dados.
3. **frontend:** executa o NGINX, disponibiliza os arquivos da aplicação React e encaminha as requisições da API ao backend.
4. **docs:** constrói a documentação com MkDocs e disponibiliza os arquivos gerados por meio de outro servidor NGINX.

O fluxo simplificado de comunicação da aplicação é:

```mermaid
flowchart TD
    A["Usuário"] --> B["Navegador"]
    B --> C["NGINX - Frontend"]
    C --> D["Aplicação React"]
    C --> E["API Flask - Backend"]
    E --> F["PostgreSQL"]
```

O navegador acessa o frontend por meio do NGINX. Quando a interface precisa criar uma partida ou realizar uma tentativa, a requisição é encaminhada pelo NGINX para a API Flask. O backend processa a operação e utiliza o banco de dados para persistir e recuperar as informações.

A documentação possui um fluxo de execução separado:

```mermaid
flowchart TD
    A["Arquivos Markdown"] --> B["MkDocs"]
    B --> C["Site HTML estático"]
    C --> D["NGINX - Documentação"]
    D --> E["Navegador"]
```

O serviço `docs` não participa da lógica do jogo. Sua função é gerar e disponibilizar a documentação técnica.

---

## 3. Executando a aplicação com Docker

A maneira recomendada de executar o Guess Game é utilizando Docker Compose.

Com essa abordagem, não é necessário instalar manualmente Python, Flask, Node.js, React ou PostgreSQL na máquina do usuário. As dependências necessárias para executar os serviços ficam organizadas nos respectivos containers.

### 3.1. Requisitos

Antes de iniciar, verifique se os seguintes programas estão instalados:

- Docker Desktop, no Windows ou macOS; ou Docker Engine em distribuições Linux.
- Docker Compose, disponibilizado pelo Docker Desktop ou pelo plugin Docker Compose.
- Navegador web atualizado.
- Git, caso seja necessário clonar o repositório.

No Windows, recomenda-se utilizar o Docker Desktop com suporte ao WSL 2.

### 3.2. Verificando a instalação

Abra um terminal e execute:

```bash
docker --version
```

Esse comando apresenta a versão instalada do Docker.

Em seguida, verifique o Docker Compose:

```bash
docker compose version
```

Para confirmar se o Docker está funcionando:

```bash
docker info
```

Se os comandos forem executados corretamente e o serviço Docker estiver ativo, o ambiente estará preparado para iniciar a aplicação.

### 3.3. Obtendo o projeto

Caso ainda não tenha o código-fonte, clone o repositório que contém a versão desenvolvida do Guess Game.

```bash
git clone <URL_DO_REPOSITORIO_DO_PROJETO>
```

Entre no diretório do projeto:

```bash
cd guess_game-main
```

**Importante:** substitua `<URL_DO_REPOSITORIO_DO_PROJETO>` pelo endereço real do repositório utilizado para disponibilizar a versão desenvolvida. O repositório do professor é a origem do projeto, mas não necessariamente o endereço da versão final.

Se o projeto já estiver disponível na máquina, basta abrir um terminal na pasta que contém o arquivo `docker-compose.yml`.

### 3.4. Conferindo a estrutura dos arquivos

Na raiz do projeto, devem estar disponíveis os arquivos necessários para a construção e execução dos serviços.

A estrutura simplificada dos arquivos relevantes é:

```text
guess_game-main/
│
├── backend/
│   └── Dockerfile
│
├── frontend/
│   ├── Dockerfile
│   └── ...
│
├── guess/
├── repository/
├── tests/
│
├── docs/
│   ├── Dockerfile
│   ├── docs-nginx.conf
│   ├── docs-requirements.txt
│   ├── mkdocs.yml
│   ├── guia_do_usuario.md
│   ├── assets/
│   │   ├── home.png
│   │   ├── maker.png
│   │   └── breaker.png
│   └── ...
│
├── docker-compose.yml
└── requirements.txt
```

Observe alguns detalhes importantes:

- `docker-compose.yml` está na raiz do projeto.
- O Dockerfile do backend está em `backend/Dockerfile`.
- O Dockerfile do frontend está dentro de `frontend/`.
- O Dockerfile da documentação está em `docs/Dockerfile`.
- A configuração do MkDocs está em `docs/mkdocs.yml`.
- Os arquivos de configuração e dependências específicos da documentação também ficam em `docs/`.

Os caminhos acima são relativos à raiz do projeto.

### 3.5. Construindo e iniciando os containers

No terminal, dentro da pasta raiz do projeto, execute:

```bash
docker compose up --build -d
```

Esse comando realiza três operações:

- `up`: cria e inicia os serviços definidos no Docker Compose.
- `--build`: constrói ou atualiza as imagens antes de iniciar os containers.
- `-d`: executa os containers em segundo plano, liberando o terminal.

Na primeira execução, o Docker poderá precisar baixar imagens-base e instalar dependências. O tempo necessário depende da conexão com a internet e do desempenho do computador.

O comando solicita a inicialização dos serviços definidos no arquivo `docker-compose.yml`, incluindo:

- `database`;
- `backend`;
- `frontend`;
- `docs`.

Caso queira executar somente os serviços necessários para jogar, sem construir ou iniciar a documentação, utilize:

```bash
docker compose up --build -d database backend frontend
```

Essa alternativa inicia o banco de dados, o backend e o frontend, respeitando as dependências configuradas no Compose.

### 3.6. Verificando os containers

Depois de iniciar os serviços, execute:

```bash
docker compose ps
```

O comando apresenta os containers e seus estados.

Os serviços esperados são:

| Serviço | Função |
|---|---|
| `database` | Banco de dados PostgreSQL |
| `backend` | API Flask |
| `frontend` | Interface React servida pelo NGINX |
| `docs` | Documentação MkDocs servida pelo NGINX |

Aguarde até que os serviços estejam inicializados. Os quatro serviços (`database`, `backend`, `frontend` e `docs`) possuem verificações de saúde (`healthcheck`) configuradas no Compose.

Para visualizar também os containers que foram encerrados ou que apresentaram falhas, utilize:

```bash
docker compose ps -a
```

### 3.7. Consultando os logs

Se algum serviço apresentar problemas, consulte os logs:

```bash
docker compose logs
```

Para acompanhar os logs continuamente:

```bash
docker compose logs -f
```

Para consultar somente o backend:

```bash
docker compose logs -f backend
```

Para consultar o frontend:

```bash
docker compose logs -f frontend
```

Para consultar o banco de dados:

```bash
docker compose logs -f database
```

Para consultar a documentação:

```bash
docker compose logs -f docs
```

Pressione `Ctrl + C` para interromper a visualização dos logs. Isso não encerra os containers.

### 3.8. Acessando a aplicação

Após a inicialização dos serviços, abra o navegador e acesse:

**Aplicação Guess Game:**

http://localhost:8080

O NGINX do frontend recebe a conexão pela porta `8080` da máquina e disponibiliza a interface web.

A comunicação com a API Flask é encaminhada internamente pelo NGINX para o serviço `backend`, na porta `5000` do ambiente Docker.

Não é necessário acessar diretamente o endereço interno `backend:5000` pelo navegador. Esse nome é utilizado na comunicação entre containers conectados à rede Docker.

### 3.9. Acessando a documentação

A documentação técnica também é disponibilizada por um serviço próprio.

Depois de iniciar o serviço `docs`, abra:

**Documentação Guess Game:**

http://localhost:8081

Nesse serviço, o MkDocs gera os arquivos estáticos do site e o NGINX os disponibiliza ao navegador.

Se o endereço não abrir, verifique se o container está em execução:

```bash
docker compose ps docs
```

Consulte os logs do serviço:

```bash
docker compose logs -f docs
```

Lembre-se de que a documentação é um serviço independente do frontend do jogo. Assim, a aplicação pode estar disponível em `localhost:8080` mesmo que o serviço de documentação apresente algum problema.

### 3.10. Encerrando a aplicação

Para interromper os serviços, execute na pasta do projeto:

```bash
docker compose down
```

Esse comando encerra e remove os containers e a rede criada pelo Compose.

Os dados persistidos em volumes nomeados, como o volume do PostgreSQL, são preservados.

**Atenção:** não utilize `docker compose down -v` se desejar manter os dados armazenados no volume do banco de dados. A opção `-v` também remove os volumes associados.

---

## 4. Conhecendo a interface do Guess Game

Ao acessar a aplicação pelo navegador, o usuário encontra a interface web do Guess Game.

A navegação é organizada em três páginas principais:

- **Home:** página inicial da aplicação.
- **Maker:** página responsável pela criação de uma partida.
- **Breaker:** página utilizada para realizar tentativas e descobrir a senha de uma partida existente.

### 4.1. Página Home

A página Home é a entrada da aplicação.

Nela, o usuário encontra a interface inicial e pode navegar para as funcionalidades de criação e adivinhação de partidas.

![Página inicial Home do Guess Game](assets/home.png)

<em>Figura 1 — Página Home do Guess Game.</em>

A partir da página inicial, o usuário pode escolher a funcionalidade desejada:

1. Acessar a página Maker para criar uma nova partida.
2. Acessar a página Breaker para participar de uma partida existente.
3. Utilizar a navegação disponibilizada pela aplicação para alternar entre as páginas.

### 4.2. Página Maker — Criação de partidas

A página Maker é utilizada para criar uma nova partida.

O usuário informa a senha secreta que deverá ser descoberta durante o jogo. Após o envio, a aplicação solicita ao backend a criação da partida.

O backend processa a solicitação e retorna um identificador para a partida, que será utilizado posteriormente para acessá-la.

![Página Maker para criação de partidas](assets/maker.png)

<em>Figura 2 — Página Maker do Guess Game.</em>

O procedimento é:

1. Acessar a página Maker.
2. Informar a senha que será utilizada na partida.
3. Enviar os dados para criar o jogo.
4. Receber o identificador `game_id` gerado pelo backend.

**Importante:** guarde o identificador da partida. Ele será necessário para que outro jogador consiga acessar o jogo na página Breaker.

### 4.3. Página Breaker — Adivinhação da senha

A página Breaker é utilizada para participar de uma partida que já foi criada.

Para jogar, o usuário precisa informar:

- **Game ID:** identificador da partida criada anteriormente.
- **Your Guess:** palavra ou sequência de caracteres que deseja testar.

Depois de informar esses dados, o jogador pode enviar tentativas para descobrir a senha secreta.

![Página Breaker para adivinhar a senha](assets/breaker.png)

<em>Figura 3 — Página Breaker do Guess Game.</em>

A página Breaker permite:

1. Informar o identificador da partida que deseja jogar.
2. Enviar uma tentativa de adivinhação.
3. Visualizar o feedback retornado pelo sistema para avaliar cada tentativa.

---

## 5. Como jogar

O Guess Game utiliza duas etapas principais: primeiro, uma partida é criada por meio da página Maker; depois, um jogador utiliza a página Breaker para tentar descobrir a senha.

### 5.1. Etapa 1 — Criando uma partida

Abra o navegador e acesse:

http://localhost:8080

Na interface da aplicação, navegue até a página Maker.

Siga os passos:

1. Localize o campo destinado à senha secreta.
2. Digite a senha que deverá ser descoberta pelo outro jogador.
3. Envie a solicitação para criar a partida.
4. Aguarde a resposta da aplicação.
5. Guarde o `game_id` retornado pelo sistema.

O `game_id` identifica a partida criada e será utilizado para que o jogador possa realizar suas tentativas.

**Exemplo ilustrativo:**

```text
Senha secreta: CASA

Identificador retornado:
game_id: A1B2C3D4
```

O identificador acima é apenas um exemplo. O valor real é gerado pela aplicação.

### 5.2. Etapa 2 — Acessando uma partida

Com o `game_id` em mãos, acesse a página Breaker.

Informe o identificador da partida criada anteriormente.

A aplicação utilizará esse identificador para encaminhar as tentativas ao jogo correspondente.

### 5.3. Etapa 3 — Realizando uma tentativa

Digite uma palavra ou sequência de caracteres no campo de tentativa e envie a resposta.

O backend compara a tentativa com a senha armazenada para aquela partida.

O sistema retorna informações que ajudam o jogador a entender o resultado da tentativa.

**Exemplo didático:**

Considere a senha secreta:

```text
CASA
```

O jogador realiza a seguinte tentativa:

```text
CAMA
```

O sistema compara os caracteres e suas posições e retorna o feedback previsto pela lógica do jogo.

O feedback considera:

- A quantidade de caracteres que estão nas posições corretas.
- A quantidade de caracteres que existem na senha, mas aparecem em posições diferentes.

O objetivo é utilizar as informações para ajustar as próximas tentativas até descobrir a senha.

### 5.4. Etapa 4 — Descobrindo a senha

Continue enviando tentativas e analisando as dicas apresentadas pela aplicação.

Quando a senha correta for informada, o backend retorna a mensagem:

```text
Correct
```

Essa resposta indica que o palpite corresponde à senha secreta.

**Importante:** a resposta `Correct` indica que a senha foi descoberta. Ela não deve ser interpretada, por si só, como confirmação de que o identificador da partida foi automaticamente invalidado ou removido.

**Dica:** observe não apenas quais caracteres estão corretos, mas também se eles aparecem nas posições esperadas. Isso ajuda a reduzir as possibilidades nas próximas tentativas.

### 5.5. Resumo do fluxo de uma partida

```mermaid
flowchart TD
    A["Acessar o Guess Game"] --> B["Abrir Maker"]
    B --> C["Informar senha secreta"]
    C --> D["Criar partida"]
    D --> E["Receber game_id"]
    E --> F["Compartilhar game_id"]
    F --> G["Abrir Breaker"]
    G --> H["Informar game_id"]
    H --> I["Enviar tentativa"]
    I --> J["Receber feedback"]
    J --> K{"Senha correta?"}
    K -->|Não| I
    K -->|Sim| L["Exibir resultado: Correct"]
```

---


---

## 6. Testes de validação dos requisitos do trabalho

Esta seção reúne os testes manuais e automatizados que o usuário deve executar para verificar a aplicação e os requisitos de infraestrutura do trabalho. Execute os comandos na ordem apresentada, a partir da raiz do projeto, salvo quando a instrução indicar outro diretório.

Os testes de infraestrutura devem ser realizados com Docker Desktop/Docker Engine em execução. Os testes automatizados de backend e frontend são executados no ambiente de desenvolvimento local.

> **Importante:** os resultados mostrados são exemplos esperados. IDs de partidas, IPs, nomes de containers, contagens de reinicialização e tempos variam conforme o ambiente. Registre as saídas reais dos comandos e, se necessário, capture telas para comprovar a execução. Não execute `docker compose down -v` durante os testes de persistência.

### 6.1. Validar a configuração e iniciar os serviços

Na raiz do projeto, valide a sintaxe e a resolução das variáveis do Compose:

```powershell
docker compose config --quiet
```

Se o comando terminar sem erro, a configuração foi interpretada corretamente.

Construa as imagens e inicie os serviços, solicitando três réplicas do backend:

```powershell
docker compose up --build -d --scale backend=3
```

Confira os containers:

```powershell
docker compose ps
```

Devem existir:

- Um serviço `database`;
- Três containers do serviço `backend`;
- Um container `frontend`;
- Um container `docs`.

Aguarde os healthchecks. O estado esperado dos quatro serviços é `healthy`. Para consultar também containers encerrados:

```powershell
docker compose ps -a
```

### 6.2. Verificar os endereços e a saúde da aplicação

Abra os endereços no navegador:

| Serviço | Endereço |
|---|---|
| Aplicação Guess Game | `http://localhost:8080` |
| Documentação | `http://localhost:8081` |
| Healthcheck da API via NGINX | `http://localhost:8080/health` |

No PowerShell, consulte a API pelo endereço público do NGINX:

```powershell
Invoke-RestMethod -Uri "http://localhost:8080/health"
```

A resposta esperada contém:

```text
status
------
ok
```

Confira também o estado dos serviços:

```powershell
docker compose ps
```

Se algum serviço não ficar saudável, consulte os logs correspondentes:

```powershell
docker compose logs --tail 80 database
docker compose logs --tail 80 backend
docker compose logs --tail 80 frontend
docker compose logs --tail 80 docs
```

### 6.3. Testar o fluxo funcional do jogo

Este teste cria uma partida, guarda o identificador retornado e envia palpites pela porta pública do NGINX. Mantenha o mesmo terminal PowerShell aberto durante esta seção, pois as variáveis serão reutilizadas nos testes seguintes.

```powershell
$baseUrl = "http://localhost:8080"
$password = "CASA"

$createBody = @{
    password = $password
} | ConvertTo-Json

$createdGame = Invoke-RestMethod `
    -Uri "$baseUrl/create" `
    -Method Post `
    -ContentType "application/json" `
    -Body $createBody

$gameId = $createdGame.game_id

[PSCustomObject]@{
    GameId = $gameId
    Length = $gameId.Length
}
```

A resposta deve conter um `game_id` com oito caracteres. O identificador será aleatório.

Envie o palpite correto:

```powershell
$correctGuessBody = @{
    guess = $password
} | ConvertTo-Json

$correctResult = Invoke-RestMethod `
    -Uri "$baseUrl/guess/$gameId" `
    -Method Post `
    -ContentType "application/json" `
    -Body $correctGuessBody

$correctResult
```

A resposta esperada contém `Correct`.

Envie também um palpite incorreto:

```powershell
$wrongGuessBody = @{
    guess = "XXXX"
} | ConvertTo-Json

$wrongResult = Invoke-RestMethod `
    -Uri "$baseUrl/guess/$gameId" `
    -Method Post `
    -ContentType "application/json" `
    -Body $wrongGuessBody

$wrongResult
```

A resposta deve indicar que o palpite está incorreto. O texto exato do feedback é produzido pela lógica do jogo.

Por fim, teste um palpite menor que a senha:

```powershell
$shortGuessBody = @{
    guess = "C"
} | ConvertTo-Json

$shortResult = Invoke-RestMethod `
    -Uri "$baseUrl/guess/$gameId" `
    -Method Post `
    -ContentType "application/json" `
    -Body $shortGuessBody

$shortResult
```

A aplicação deve informar que a tentativa é muito curta.

Como verificação complementar, repita o fluxo pela interface web: abra `http://localhost:8080`, crie uma partida na página Maker, copie o `game_id`, acesse Breaker, informe o identificador e envie tentativas. Confirme que a interface apresenta os resultados recebidos da API.

### 6.4. Testar três réplicas e o balanceamento de carga

Solicite três instâncias do backend e confira os containers:

```powershell
docker compose up -d --scale backend=3
docker compose ps backend
```

Devem aparecer três containers do serviço `backend`, em estado `Up` e, após os healthchecks, `healthy`.

Gere 30 requisições ao endpoint de saúde por meio do NGINX:

```powershell
$jobs = 1..30 | ForEach-Object {
    Start-Job -ScriptBlock {
        try {
            $response = Invoke-RestMethod `
                -Uri "http://localhost:8080/health" `
                -TimeoutSec 15

            if ($response.status -eq "ok") {
                "OK"
            }
            else {
                "RESPOSTA INESPERADA"
            }
        }
        catch {
            "ERRO"
        }
    }
}

$jobs | Wait-Job | Out-Null
$results = $jobs | Receive-Job
$results | Group-Object | Select-Object Name, Count
$jobs | Remove-Job
```

O resultado esperado é que as 30 requisições retornem `OK`.

Para verificar quais réplicas receberam as requisições, consulte o log de acesso configurado no NGINX:

```powershell
docker compose exec frontend sh -c "grep 'upstream=' /var/log/nginx/backend_access.log | tail -n 40"
```

Observe o campo `upstream`. Ele registra o IP e a porta do backend selecionado. Para relacionar os IPs aos containers:

```powershell
docker compose ps -q backend | ForEach-Object {
    docker inspect $_ --format '{{.Name}} {{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}'
}
```

**Critério de aprovação:** devem existir três réplicas saudáveis; as requisições devem responder com sucesso; e os logs do NGINX devem mostrar encaminhamento para as três instâncias. A distribuição numérica não precisa ser exatamente igual, pois depende das conexões e dos tempos de resposta.

### 6.5. Testar a política de reinicialização automática

Os serviços possuem `restart: unless-stopped`. Essa política reinicia um container quando seu processo principal termina inesperadamente. Um healthcheck que apenas muda para `unhealthy` não provoca, sozinho, a reinicialização.

O teste abaixo encerra o processo Flask de uma única réplica, sem solicitar uma parada manual do container. Isso permite observar a política de reinício do Docker. Execute-o somente se estiver confortável em interromper brevemente uma réplica do backend.

Primeiro, selecione uma réplica e registre seu PID no host Docker e o contador atual:

```powershell
$backendId = (docker compose ps -q backend | Select-Object -First 1).Trim()
$hostPid = docker inspect $backendId --format '{{.State.Pid}}'

docker inspect $backendId --format 'Container={{.Name}} | Status={{.State.Status}} | Restart={{.HostConfig.RestartPolicy.Name}} | RestartCount={{.RestartCount}} | HostPID={{.State.Pid}}'
```

Confirme que o PID corresponde ao processo Flask:

```powershell
docker run --rm --pid=host --entrypoint sh guessgame-backend:1.0.0 -c "cat /proc/$hostPid/comm"
```

A saída esperada identifica o processo Flask. Em seguida, encerre esse processo:

```powershell
docker run --rm --pid=host --entrypoint sh guessgame-backend:1.0.0 -c "kill -9 $hostPid"
```

Aguarde e consulte novamente o container:

```powershell
Start-Sleep -Seconds 10

docker inspect $backendId --format 'Container={{.Name}} | Status={{.State.Status}} | ExitCode={{.State.ExitCode}} | Restart={{.HostConfig.RestartPolicy.Name}} | RestartCount={{.RestartCount}}'

docker compose ps backend
```

**Critério de aprovação:** o `RestartCount` da réplica testada deve aumentar e o serviço deve voltar a `running`/`healthy`. Se a imagem tiver uma tag diferente de `guessgame-backend:1.0.0`, substitua essa referência nos dois comandos `docker run` pela imagem efetivamente construída, que pode ser conferida com:

```powershell
docker compose images backend
```

### 6.6. Testar a persistência do PostgreSQL

O Compose monta o volume nomeado `postgres_data` em `/var/lib/postgresql/data`. Este teste verifica se os registros continuam disponíveis após reiniciar o banco e recriar os containers sem remover o volume.

Primeiro, confirme que a variável `$gameId` ainda existe no mesmo terminal PowerShell e consulte a quantidade de partidas:

```powershell
docker compose exec database psql -U guessuser -d guessgame -c "SELECT COUNT(*) AS total_partidas FROM game;"
```

Anote o número retornado. Reinicie somente o PostgreSQL:

```powershell
docker compose restart database
```

Aguarde o estado saudável:

```powershell
docker compose ps database
```

Quando o estado estiver `Up (healthy)`, repita a consulta:

```powershell
docker compose exec database psql -U guessuser -d guessgame -c "SELECT COUNT(*) AS total_partidas FROM game;"
```

A contagem deve permanecer igual.

Para validar também a persistência após a remoção e recriação dos containers, execute:

```powershell
# Remove containers e rede, mas preserva o volume nomeado.
docker compose down

# Recria os serviços e mantém as três réplicas do backend.
docker compose up -d --build --scale backend=3
```

Aguarde os serviços ficarem saudáveis:

```powershell
docker compose ps
```

Repita a consulta SQL e compare a contagem:

```powershell
docker compose exec database psql -U guessuser -d guessgame -c "SELECT COUNT(*) AS total_partidas FROM game;"
```

Como verificação adicional, tente acessar a partida criada anteriormente usando as variáveis `$gameId` e `$password`:

```powershell
$persistedGuessBody = @{
    guess = $password
} | ConvertTo-Json

Invoke-RestMethod `
    -Uri "http://localhost:8080/guess/$gameId" `
    -Method Post `
    -ContentType "application/json" `
    -Body $persistedGuessBody
```

A resposta esperada para a senha correta é `Correct`.

**Critério de aprovação:** a contagem de partidas deve permanecer igual e a partida criada antes da recriação dos containers deve continuar acessível. Nunca use `docker compose down -v` neste teste, pois `-v` remove o volume e os dados persistidos.

> **Resultado observado durante a validação deste projeto:** havia 8 partidas antes do reinício do container PostgreSQL. Após `docker compose restart database`, o container voltou a `healthy` e a consulta continuou retornando 8 partidas. Esse resultado comprova a persistência após reiniciar o banco; execute também o teste de `down`/`up` acima para validar a preservação do volume durante a recriação dos containers.

### 6.7. Testar a atualização independente das imagens

As imagens dos serviços são parametrizadas por nome e tag no `docker-compose.yml`. Os valores padrão são:

- Backend: `guessgame-backend:1.0.0`;
- Frontend: `guessgame-frontend:1.0.0`;
- Documentação: `guessgame-docs:1.0.0`;
- PostgreSQL: `postgres:16-alpine`.

Para testar a atualização do backend, altere `BACKEND_TAG` no arquivo `.env` para uma nova versão, por exemplo `1.0.1`. Se ainda não existir um `.env`, crie-o a partir do `.env.example` antes de editar.

```powershell
docker compose build backend
docker compose up -d --no-deps --scale backend=3 backend
docker compose images backend
```

Para o frontend, altere `FRONTEND_TAG` no `.env` e execute:

```powershell
docker compose build frontend
docker compose up -d --no-deps frontend
docker compose images frontend
```

Para a documentação, altere `DOCS_TAG` e execute:

```powershell
docker compose build docs
docker compose up -d --no-deps docs
docker compose images docs
```

**Critério de aprovação:** a imagem do serviço deve ser construída com a tag escolhida e o serviço deve ser recriado sem exigir alteração no código dos outros componentes. Após cada atualização, confira `docker compose ps` e acesse a aplicação ou documentação correspondente.

O PostgreSQL é diferente dos serviços da aplicação: uma atualização de versão principal pode exigir migração de dados. Faça backup e siga a documentação oficial do PostgreSQL antes de alterar `POSTGRES_IMAGE`. Não trate a simples troca da tag como um procedimento de migração.

### 6.8. Executar os testes automatizados do backend

Os testes do Flask usam `TESTING=True` e o `HashRepository`, mantendo os dados em memória. Eles verificam o comportamento dos endpoints, mas não substituem o teste de persistência PostgreSQL.

Na raiz do projeto, instale as dependências de desenvolvimento e execute o Pytest:

```powershell
python -m pip install -r requirements-dev.txt
python -m pytest tests/test_app.py -v
```

Na versão original do projeto, `tests/test_app.py` contém dois testes:

- `test_create_game`: verifica a criação de uma partida e o identificador de oito caracteres.
- `test_guess`: verifica palpites corretos e incorretos e o tratamento de uma partida inexistente.

A saída deve indicar que os dois testes passaram:

```text
tests/test_app.py::test_create_game PASSED
tests/test_app.py::test_guess PASSED

========================= 2 passed =========================
```

Se o ambiente já estiver configurado, não é necessário reinstalar as dependências a cada execução.

### 6.9. Executar os testes automatizados do frontend

Entre na pasta do frontend e instale as dependências exatamente conforme o `package-lock.json`:

```powershell
Set-Location frontend
npm ci
```

Execute os testes Jest e React Testing Library:

```powershell
npm test -- --watchAll=false
```

Os testes existentes verificam a navegação e os componentes do frontend. A saída resumida esperada é:

```text
PASS src/App.test.tsx
PASS src/components/Breaker.test.tsx

Test Suites: 2 passed, 2 total
Tests:       6 passed, 6 total
```

A quantidade e o nome dos testes podem mudar caso o projeto receba novos testes.

### 6.10. Executar o teste End-to-End com Cypress

Mantenha os containers em execução e confirme que `http://localhost:8080` está acessível. Ainda dentro da pasta `frontend`, execute:

```powershell
npx cypress run `
    --config baseUrl=http://localhost:8080 `
    --spec cypress/e2e/fulltest.cy.ts
```

O teste percorre o fluxo principal pelo navegador, incluindo a criação de partida e o envio de tentativas.

A saída esperada indica dois cenários aprovados:

```text
Running:  fulltest.cy.ts

  TestApp
    ✓ Full Program
    ✓ Same URL Post

  2 passing
```

Ao terminar, retorne à raiz do projeto:

```powershell
Set-Location ..
```

### 6.11. Verificar os arquivos e as políticas de reinicialização

Confira a configuração final do Compose:

```powershell
docker compose config
```

Para conferir a política de reinicialização aplicada aos containers em execução:

```powershell
docker compose ps -q | ForEach-Object {
    docker inspect $_ --format '{{.Name}} | Restart={{.HostConfig.RestartPolicy.Name}} | Status={{.State.Status}}'
}
```

Os serviços devem apresentar a política `unless-stopped`. O Compose deve continuar declarando o volume `postgres_data` e a rede `guessgame-network`.

### 6.12. Encerrar os serviços sem apagar os dados

Depois de concluir os testes, encerre os containers:

```powershell
docker compose down
```

Esse comando remove os containers e a rede do projeto, mas preserva o volume nomeado do PostgreSQL.

Não execute `docker compose down -v` se quiser manter os dados armazenados.

### 6.13. Checklist de validação do usuário

Use esta lista para acompanhar a execução e registrar os resultados:

- [ ] `docker compose config --quiet` terminou sem erro.
- [ ] Os quatro serviços iniciaram e ficaram saudáveis.
- [ ] A aplicação abriu em `http://localhost:8080`.
- [ ] A documentação abriu em `http://localhost:8081`.
- [ ] O endpoint `/health` retornou `ok`.
- [ ] Foi possível criar uma partida e obter `game_id`.
- [ ] Um palpite correto retornou `Correct`.
- [ ] Um palpite incorreto retornou feedback de erro.
- [ ] A interface Maker/Breaker foi testada no navegador.
- [ ] Três réplicas do backend ficaram saudáveis.
- [ ] As requisições foram atendidas e o log NGINX mostrou as três réplicas.
- [ ] O teste de falha do processo aumentou o `RestartCount` e o backend voltou a ficar saudável.
- [ ] A contagem de partidas no PostgreSQL permaneceu igual após reiniciar o banco.
- [ ] Os dados permaneceram após `docker compose down` e `docker compose up`.
- [ ] A atualização versionada de pelo menos um serviço foi testada.
- [ ] Os testes automatizados do backend passaram.
- [ ] Os testes automatizados do frontend passaram.
- [ ] O teste E2E do Cypress passou.
- [ ] A política `unless-stopped` e o volume `postgres_data` foram conferidos.

### 6.14. Resumo dos requisitos e evidências

| Requisito | Teste | Evidência |
|---|---|---|
| Aplicação funcional | 6.2 e 6.3 | Interface e API respondendo |
| Comunicação entre frontend, backend e banco | 6.3 | Criação e consulta de partida |
| Balanceamento entre múltiplos backends | 6.4 | Três réplicas e IPs distintos no log `upstream` |
| Reinicialização automática | 6.5 | `RestartCount` aumenta e réplica retorna a `healthy` |
| Persistência em volume separado | 6.6 | Contagem e partida preservadas após reinício e recriação |
| Atualização independente por imagem/tag | 6.7 | Serviço atualizado com imagem versionada |
| Testes automatizados do backend | 6.8 | Pytest aprovado |
| Testes automatizados do frontend | 6.9 | Jest aprovado |
| Teste integrado no navegador | 6.10 | Cypress aprovado |

A execução desses procedimentos fornece evidências práticas para a avaliação. Guarde as saídas do terminal e capturas de tela relevantes para anexar à entrega, se solicitado.

## 7. Documentação técnica do projeto

Além da aplicação web, o projeto possui uma documentação técnica desenvolvida com MkDocs e o tema Material.

A documentação apresenta informações sobre a arquitetura, tecnologias utilizadas, implementação, configurações, testes e execução do sistema.

### 7.1. Acessando a documentação pelo navegador

A documentação está organizada no diretório `docs/` do projeto.

Sua configuração principal está no arquivo:

```text
docs/mkdocs.yml
```

O projeto declara um serviço `docs` no Docker Compose, responsável por construir o site estático com MkDocs e disponibilizá-lo por meio do NGINX.

Para acessar a documentação:

1. Abra um terminal na raiz do projeto.
2. Execute o comando de inicialização dos serviços:

```bash
docker compose up --build -d
```

3. Aguarde a construção e inicialização do serviço `docs`.
4. Abra o navegador.
5. Acesse:

http://localhost:8081

O serviço utiliza o Dockerfile localizado em `docs/Dockerfile`, as dependências de `docs/docs-requirements.txt` e a configuração do NGINX em `docs/docs-nginx.conf`.

### 7.2. Organização das páginas

Os arquivos Markdown da documentação estão organizados em seções temáticas para facilitar a consulta.

As principais categorias são:

| Categoria | Conteúdo |
|---|---|
| Início | Apresentação, problema e arquitetura |
| Guia do usuário | Instruções para executar e utilizar o jogo |
| Backend | Implementação Flask e persistência |
| Frontend | React, TypeScript, componentes, HTML, CSS e JavaScript |
| Testes | Pytest, Jest e Cypress |
| Docker | Dockerfiles, Docker Compose e comandos |
| API | Visão geral, endpoints e Flask |
| NGINX | Configuração do servidor web e proxy reverso |
| Documentação | MkDocs, configurações, JavaScript e CSS da documentação |
| GitHub | GitHub CLI, repositórios e GitHub Actions |
| Referência técnica | Código Python e módulos |

**Observação:** a presença de um arquivo Markdown no diretório não garante que ele esteja disponível no menu do site. A navegação depende dos caminhos configurados no arquivo `docs/mkdocs.yml`.

### 7.3. Consultando os arquivos diretamente

Os arquivos Markdown também podem ser consultados diretamente no código-fonte do projeto, dentro do diretório `docs/`.

Essa alternativa é útil quando o serviço de documentação não estiver disponível ou quando for necessário editar os conteúdos.

---

## 8. Solução de problemas

Esta seção apresenta algumas verificações básicas para situações em que a aplicação não inicia ou não pode ser acessada.

### 8.1. A aplicação não abre no navegador

Verifique se os containers estão em execução:

```bash
docker compose ps
```

Se o frontend não estiver ativo, consulte os logs:

```bash
docker compose logs frontend
```

Confirme também se a porta `8080` está disponível na máquina e se o Docker está em execução.

### 8.2. O jogo não consegue criar uma partida

Verifique o estado do backend:

```bash
docker compose logs backend
```

Confira também se o banco de dados está funcionando:

```bash
docker compose logs database
```

O backend depende da disponibilidade do banco de dados para executar corretamente a configuração Docker do projeto.

### 8.3. O frontend abre, mas as operações não funcionam

Se a interface abrir normalmente, mas a criação de partidas ou o envio de tentativas apresentar falhas, verifique os logs do backend e do frontend:

```bash
docker compose logs -f backend frontend
```

O NGINX do frontend também é responsável por encaminhar as requisições da API. Problemas de configuração do proxy podem impedir a comunicação entre a interface e o backend.

### 8.4. A documentação não abre

Verifique se o serviço `docs` está em execução:

```bash
docker compose ps docs
```

Consulte os logs:

```bash
docker compose logs -f docs
```

Se o container não tiver sido criado ou estiver encerrado, tente reconstruir o serviço:

```bash
docker compose up --build -d docs
```

Se a construção falhar, examine a mensagem de erro apresentada no terminal. Ela pode indicar problemas com dependências, arquivos de configuração ou referências utilizadas durante o build.

Confirme também se a porta `8081` não está sendo utilizada por outro programa.

### 8.5. Reiniciando os serviços

Para reiniciar os serviços:

```bash
docker compose restart
```

Para reconstruir as imagens e iniciar novamente os serviços principais do jogo:

```bash
docker compose up --build -d database backend frontend
```

Para reconstruir e iniciar todos os serviços, incluindo a documentação:

```bash
docker compose up --build -d
```

---

## 9. Considerações finais

O Guess Game foi desenvolvido a partir de um projeto-base em Flask e evoluiu para uma aplicação web organizada em serviços independentes.

A utilização do Docker Compose simplifica a execução do ambiente, pois permite construir e iniciar o frontend, backend, banco de dados e documentação por meio de comandos centralizados.

Para utilizar o sistema, basta acessar a página Home, criar uma partida na página Maker, compartilhar o identificador `game_id` e realizar as tentativas na página Breaker.

A documentação técnica complementa este guia e apresenta os detalhes de implementação, arquitetura, tecnologias e procedimentos utilizados no desenvolvimento do projeto.

**Endereços locais principais:**

| Serviço | Endereço |
|---|---|
| Aplicação Guess Game | http://localhost:8080 |
| Documentação técnica | http://localhost:8081 |
