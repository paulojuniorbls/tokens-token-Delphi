# TokensToken Integra IA — Demo Delphi (LLM + Firebird, SqlServer, MariaDb, Postgre + API HTTP)

Aplicação **Demo em Delphi VCL** (`TokensTokenIntegraIADemo`) para integração direta de Inteligência Artificial (LLMs com *Tool Calling* e *Streaming SSE*) a bancos de dados **Firebird (2.5, 3.0, 4.0 e 5.0+) / MariaDB / Postgre / SqlServer** via **FireDAC**. Este documento também especifica a extensão para **PostgreSQL**, **Microsoft SQL Server** e **MySQL**. O fluxo Firebird é o descrito na demo original. Os outros três drivers dependem de integração e validação no executável Delphi.

O Demo combina em um único executável:
1. **Console Desktop VCL** com chat em tempo real, inspetor de raciocínio/ferramentas (Modo Debug) e gerenciamento de conexão Firebird;
2. **Cliente Web Localhost integrado (`TEdgeBrowser` / WebView2)** aberto lado a lado, com renderização de **gráficos interativos (Chart.js)** e **exportação em PDF (Completo e Executivo)**;
3. **Servidor HTTP REST embutido (Indy)** com suporte síncrono/assíncrono, memória persistente de sessões e diagnóstico automático de Firewall do Windows.

---

## Sumário

- [Principais Recursos](#principais-recursos)
- [Arquitetura do Demo](#arquitetura-do-demo)
- [Perfil Padrão e Regras de Negócio (`regras_empresa.json`)](#perfil-padrão-e-regras-de-negócio-regras_empresajson)
- [Conexão e consultas por banco](#conexão-e-consultas-por-banco)
- [Integração Inteligente e Segura com Firebird](#integração-inteligente-e-segura-com-firebird)
- [Interface Desktop VCL (`TFrmMainDemo`)](#interface-desktop-vcl-tfrmmaindemo)
- [Cliente Web Localhost (`TEdgeBrowser`)](#cliente-web-localhost-tedgebrowser)
- [Servidor HTTP REST Embutido](#servidor-http-rest-embutido)
- [Configuração Persistente (`.ini`)](#configuração-persistente-ini)
- [Estrutura do Projeto](#estrutura-do-projeto)
- [Requisitos e Como Compilar / Executar](#requisitos-e-como-compilar--executar)

---

## Principais Recursos

- **Gerente Geral Virtual Out-of-the-Box**: quando iniciado sem um arquivo `regras_empresa.json`, o Demo cria automaticamente um perfil básico de **Gerente Geral de empresa do comércio varejista**, pronto para pesquisar dados reais no banco e montar gráficos, comparativos, balanços e análises de fluxos.
- **Compatibilidade Multi-Versão Firebird (2.5 a 5.0+)**: detecta automaticamente a versão do servidor Firebird conectado e o `Charset` padrão do banco, adaptando a sintaxe SQL Dialect 3 às capacidades exatas do motor (`FIRST/SKIP` no FB 2.5; CTEs, `FETCH FIRST` e *Window Functions* `OVER / ROW_NUMBER / DENSE_RANK` no FB 3.0+).
- **100% Somente Leitura (`READ-ONLY`)**: todas as consultas rodam em transações FireDAC `READ-ONLY` isoladas por requisição (*thread-safe*), com bloqueio rigoroso contra comandos `INSERT`, `UPDATE`, `DELETE`, `DROP`, `ALTER` ou `EXECUTE BLOCK`.
- **Inspeção Real de Dicionário, Views e Stored Procedures**: antes de executar qualquer `SELECT`, o agente inspeciona colunas, chaves primárias, parâmetros e até o **código-fonte SQL interno (`fonte_sql`)** de Views e Stored Procedures do banco, evitando adivinhação de campos.
- **Visualização Gráfica e Relatórios em PDF**: janela `TEdgeBrowser` integrada com gráficos dinâmicos (Colunas, Barras Horizontais, Linha, Rosca e Pizza), download de gráfico em PNG e impressão/exportação vetorial em **PDF Completo** ou **PDF Executivo**.
- **Operação Contínua na Bandeja do Windows (`System Tray`)**: mantém a API HTTP respondendo em segundo plano ao fechar a janela principal, com menu rápido na bandeja do sistema.

---

## Arquitetura do Demo

```mermaid
flowchart LR
    subgraph Demo["TokensTokenIntegraIADemo.exe (Delphi VCL)"]
        UI["Janela Principal VCL<br/>(Chat + Console Debug + Tray)"]
        WEB["Cliente Web Localhost<br/>(TEdgeBrowser + Chart.js + PDF)"]
        HTTP["Servidor HTTP REST<br/>(Indy TIdHTTPServer)"]
        AGENT["Agente Especialista Firebird<br/>(Tool Calling em Etapas)"]
        LLM["Cliente LLM<br/>(SSE Streaming + Compactação)"]
    end

    RULES[("regras_empresa.json<br/>(Prompt System + Artigos)")]
    SESS[("sessoes_ativas.json<br/>(Memória e Resumos)")]
    INI[("TokensTokenIntegraIADemo.ini<br/>(Configurações Locais)")]
    FB[("Banco Firebird<br/>2.5 / 3.0 / 4.0 / 5.0+")]
    API_EXT["Clientes HTTP Externos<br/>(ERP, Mobile, Automação)"]
    PROVIDER["API LLM<br/>(OpenAI-Compatible /v1)"]

    WEB -->|"HTTP 127.0.0.1:Porta"| HTTP
    API_EXT -->|"REST Sync / Async"| HTTP
    UI --> AGENT
    HTTP --> AGENT
    HTTP <--> RULES
    HTTP <--> SESS
    UI <--> INI
    AGENT -->|"FireDAC READ-ONLY"| FB
    AGENT --> LLM
    LLM -->|"HTTPS Streaming SSE"| PROVIDER
```

---

## Perfil Padrão e Regras de Negócio (`regras_empresa.json`)

O Demo lê automaticamente o arquivo `regras_empresa.json` localizado na mesma pasta do executável:

### 1. Criação Automática do Perfil Básico
Se `regras_empresa.json` **não existir** ao iniciar o Demo (ou se for removido para resetar as regras), o aplicativo cria automaticamente um arquivo UTF-8 básico configurando o agente como um **Gerente Geral do comércio varejista**, instruído a:
- Pesquisar e cruzar dados reais diretamente no banco de dados conectado;
- Montar **gráficos**, **comparativos** entre períodos, **balanços** e análises de **fluxos** (fluxo de caixa, vendas, faturamento, estoque, compras, contas a pagar e a receber);
- Apresentar análises executivas claras, objetivas e orientadas à tomada de decisão no varejo.

```json
{
  "atualizado_em": "2026-12-08 08:00:00",
  "origem_ip": "local-default",
  "promptsystem": "Você é um agente inteligente de gestão empresarial que atua como um verdadeiro Gerente Geral de uma empresa do comércio varejista. Sua função é pesquisar e cruzar dados reais diretamente no banco de dados da empresa para responder consultas gerenciais e montar gráficos, comparativos entre períodos, balanços e análises de fluxos (fluxo de caixa, vendas, faturamento, estoque, compras, contas a pagar e a receber). Apresente sempre respostas claras, objetivas e orientadas à tomada de decisão no varejo, destacando indicadores relevantes, variações e oportunidades para o negócio.",
  "artigos": []
}
```

### 2. Base de Conhecimento Sob Demanda (`artigos`)
Você pode enriquecer o `regras_empresa.json` com artigos específicos do seu ERP (regras de cálculo, séries fiscais, status de documentos e tabelas vinculadas). Para economizar tokens, o agente injeta apenas o **índice resumido** no prompt e carrega o conteúdo completo sob demanda:

```json
{
  "atualizado_em": "2026-12-08 08:30:00",
  "origem_ip": "local",
  "promptsystem": "Instruções gerais fixas da empresa...",
  "artigos": [
    {
      "codigo": "VENDAS",
      "titulo": "Regras de Vendas e Orçamentos",
      "resumo": "Consultar sempre que a pergunta envolver faturamento, notas ou orçamentos",
      "tabelas_vinculadas": "VENDDEVO, VENDITEM",
      "conteudo": "Para vendas efetivadas considerar SER_NOTA IN ('NF', 'NP')..."
    }
  ]
}
```

- **Hot-Reload em Disco**: qualquer edição salva em `regras_empresa.json` é recarregada automaticamente na próxima pergunta, sem reiniciar o `.exe`.
- **Proteção Localhost**: requisições feitas pelo Cliente Web Localhost (`127.0.0.1`) preservam integralmente o `regras_empresa.json` local, apenas concatenando em memória a diretiva visual de gráficos.

---

## Conexão e consultas por banco

Na extensão proposta, o usuário escolhe um banco por conexão. O chat VCL e a API usam o mesmo driver, catálogo de metadados e dialeto SQL. O botão **Testar Banco** deve informar o motor, a versão e os objetos visíveis ao usuário conectado. O cliente web e a rota `/api/status` devem identificar esse mesmo motor e versão.

| Banco | DriverID FireDAC | Cliente Windows | Catálogo para inspeção | Paginação com ordenação estável |
| --- | --- | --- | --- | --- |
| Firebird | `FB` | `fbclient.dll` | Tabelas de sistema `RDB$` | `FIRST n SKIP m` |
| PostgreSQL | `PG` | `libpq.dll` | `information_schema` e `pg_catalog` | `LIMIT n OFFSET m` |
| Microsoft SQL Server | `MSSQL` | Microsoft ODBC Driver for SQL Server | `sys.tables`, `sys.views`, `sys.columns` e demais visões de catálogo | `ORDER BY … OFFSET m ROWS FETCH NEXT n ROWS ONLY` (2012+) |
| MySQL | `MySQL` | `libmysql.dll` | `INFORMATION_SCHEMA` | `LIMIT n OFFSET m` |

Na compilação Delphi, inclua a unit física de cada driver utilizado (`FireDAC.Phys.FB`, `FireDAC.Phys.PG`, `FireDAC.Phys.MSSQL` ou `FireDAC.Phys.MySQL`). Instale o cliente e suas dependências na arquitetura do executável (Win32 ou Win64). Confira a compatibilidade com a versão do RAD Studio utilizada. [Referência de drivers FireDAC](https://docwiki.embarcadero.com/RADStudio/Athens/en/Databases_%28FireDAC%29)

Antes de gerar SQL, o agente deve consultar o catálogo do motor ativo e identificar banco, esquema, tabela e colunas. Na paginação, aplique `MaxQueryRows` e use uma ordenação com desempate por chave única. Ao trocar de conexão, descarte os metadados em cache da conexão anterior.

Use uma conta dedicada com permissão de leitura apenas nos objetos autorizados. Abra uma conexão por requisição e ative transações somente leitura onde houver suporte. No SQL Server, a proteção contra escrita depende das permissões efetivas do usuário. A execução de rotinas exige validação específica por motor, pois elas podem alterar dados.

---

## Integração Inteligente e Segura com Firebird

A unit `uTokensTokenIntegraIA.Firebird.pas` implementa o `TTokensTokenFirebirdAIAgent`, projetado especificamente para bancos de ERP reais:

- **Fluxo de Ferramentas (*Function / Tool Calling*)**:
  1. `consultar_artigo_erp`: lê regras específicas da empresa e já antecipa a estrutura das `tabelas_vinculadas` do artigo.
  2. `buscar_tabelas_ou_colunas`: localiza tabelas, views, procedures ou colunas por termo no catálogo `RDB$`.
  3. `obter_estrutura_tabelas` *(obrigatória antes do SQL)*: lê colunas, tipos exatos, PKs, parâmetros e o SQL interno de Views e Stored Procedures.
  4. `executar_select_firebird`: executa `SELECT` validado em transação `READ-ONLY` (suporta inclusive *Selectable Stored Procedures* com parâmetros).
- **Chamadas em Paralelo (*Batching*)**: o agente agrupa múltiplas inspeções de tabelas e múltiplas queries independentes na mesma iteração para reduzir latência.
- **Cache Técnico de Sessão**: estruturas de tabelas e artigos já consultados permanecem em memória na conversa ativa para respostas imediatas nas perguntas seguintes.
- **Controle de Paginação (`MaxQueryRows`)**: limita a quantidade máxima de registros retornados por consulta (ex.: `100` ou `500`), sinalizando automaticamente quando há quebra de página (`houve_quebra: true`) para paginação ordenada com `FIRST / SKIP` ou `OFFSET / FETCH`.
- **Seleção Flexível de `fbclient.dll`**: permite apontar para bancos locais ou remotos e definir `VendorLib` específica (Firebird 2.5, 3.0, 4.0 ou 5.0).

---

## Interface Desktop VCL (`TFrmMainDemo`)

A tela principal do Demo oferece controle completo da operação:

| Recurso | Descrição |
| :--- | :--- |
| **API Key & Seletor Dinâmico de Modelos** | Ao abrir a lista de modelos (`ComboBox`), o Demo consulta `/v1/models` com a chave informada, lista todos os modelos habilitados e salva a escolha automaticamente. |
| **Streaming SSE & Botão Parar** | Exibe a resposta sendo escrita em tempo real no `TMemo` e permite interromper imediatamente qualquer geração em andamento. |
| **Alternância Usar Banco Firebird** | Com **Usar Banco** marcado, ativa o Agente SQL Firebird; desmarcado, opera como chat direto com o LLM aplicando o contexto de `regras_empresa.json`. |
| **Botão Testar Banco** | Conecta ao `.FDB`, identifica a versão exata do servidor Firebird e informa o total de **Tabelas, Views e Procedures** encontradas. |
| **Console de Debug em Tempo Real** | Painel retrátil com tags `[SISTEMA]`, `[PENSAMENTO]`, `[TOOL CALL]`, `[TOOL OK]`, `[ERRO TOOL]` e `[ERRO]`, exibindo cada SQL gerado, parâmetros, tempo em `ms` e consumo de tokens (tanto do chat VCL quanto da API HTTP). Possui botões **Copiar Debug** e **Limpar Debug**. |
| **Diagnóstico Visual de Firewall** | Indicador colorido clicável que verifica em modo somente leitura (via COM `HNetCfg.FwPolicy2`) se a porta TCP da API está aberta no Firewall do Windows, restrita a um `.exe` específico ou fechada. |
| **Bandeja do Sistema (`TTrayIcon`)** | Enquanto a API HTTP estiver ativa, clicar em fechar recolhe o Demo para a bandeja do Windows com notificações e menu de acesso rápido. |

---

## Cliente Web Localhost (`TEdgeBrowser`)

Ao clicar em **Web Localhost** na janela principal (ou no menu da bandeja), o Demo abre `TFrmWebLocalhostDemo` posicionado automaticamente **lado a lado** com a janela VCL:

- **Gráficos Interativos Nativo (Chart.js)**:
  - Quando você pede um gráfico, comparativo ou evolução, a interface renderiza cartões visuais interativos.
  - Alternância instantânea do tipo de gráfico diretamente no cartão: **Colunas**, **Barras Horizontais**, **Linha**, **Rosca** e **Pizza**.
  - Formatação automática em moeda brasileira (`R$`), percentual (`%`) ou número, com *tooltips* detalhados.
  - Botão **Baixar PNG** em cada gráfico com fundo branco pronto para apresentações.
- **Exportação em PDF Vetorial**:
  - Disponível tanto para **uma resposta individual** quanto para **toda a conversa** (`PDF Conversa ▾`):
    - **PDF Completo**: inclui perguntas, blocos de raciocínio técnico da IA, respostas formatadas, tabelas e gráficos.
    - **PDF Executivo**: layout limpo contendo apenas perguntas, análises finais, tabelas e gráficos (omite o raciocínio interno).
- **Indicadores de Status ao Vivo**: pílulas no topo mostrando conexão com `127.0.0.1:<porta>`, modelo LLM ativo, versão do Firebird e status das regras/artigos carregados.

---

## Servidor HTTP REST Embutido

O Demo sobe automaticamente um servidor HTTP REST (`TTokensTokenIAHttpServer`) na porta configurada (padrão `8090`), permitindo integração externa via JSON UTF-8 e CORS habilitado:

| Método | Rota | Descrição |
| :---: | :--- | :--- |
| `GET` | `/api/status` *(ou `/health`, `/`)* | Retorna status online, nome do executável, porta, status do Firewall, modelo LLM, versão do Firebird e quantidade de regras/artigos ativos. |
| `POST` | `/api/prompt` *(ou `/api/chat`, `/api/ask`)* | Envia uma pergunta em linguagem natural. Suporta modo síncrono ou assíncrono (`"async": true`), `session_id`, `promptsystem`, `artigos`, `historico` e `clear_session`. |
| `POST` | `/api/prompt/async` | Atalho direto para execução assíncrona imediata (`HTTP 202` + `job_id`), ideal para clientes HTTP com timeout curto de 30s. |
| `GET` | `/api/job?job_id=...` | Consulta o andamento (`processing`, `completed` ou `error`) e obtém a resposta final e contagem de tokens de um job assíncrono. |
| `POST` | `/api/sync` | Sincroniza remotamente `promptsystem` e `artigos` atualizando o `regras_empresa.json` local. |
| `DELETE` | `/api/session?session_id=...` | Limpa o histórico e o cache de uma sessão específica (ou todas as sessões se `session_id` for omitido). |

### Gestão Inteligente de Memória e Sessões (`sessoes_ativas.json`)
- **Persistência em Disco**: conversas via API sobrevivem a reinicializações do executável.
- **Compactação e Resumo Automático**: mantém os turnos recentes integrais e consolida mensagens antigas em um resumo cumulativo refinado em background, evitando estouro de contexto em conversas longas.
- **Reidratação Transparente**: aceita o array opcional `historico` caso o cliente queira restaurar uma conversa antiga que já tenha expirado do cache local (TTL de inatividade de 2 dias e limite LRU de 100 sessões).

> Para exemplos completos de payloads e respostas HTTP, consulte também [DOCUMENTACAO_API.md](./DOCUMENTACAO_API.md).

---

## Configuração Persistente (`.ini`)

O Demo grava suas configurações automaticamente em um arquivo `.ini` com o **mesmo nome do executável** (ex.: `TokensTokenIntegraIADemo.ini`). Isso permite copiar e renomear o `.exe` por empresa ou filial mantendo configurações independentes:

```ini
[Configuracao]
ApiKey=tt-sua-chave-aqui
Modelo=claude-opus-5.5
Banco=localhost:C:\Dados\Empresa.FDB
DbUser=consulta_erp
DbPass=<senha>
VendorLib=
MaxQueryRows=100
Porta=8090
Debug=1
```

### Configuração proposta para os novos drivers

O leitor do INI deve assumir `FB` quando `DriverID` estiver ausente, preservando o campo `Banco` dos arquivos Firebird existentes. Para os novos drivers, `Banco` representa o nome lógico da base. O exemplo abaixo reúne as chaves de conexão a usar na seção `[Configuracao]`.

```ini
[Configuracao]
DriverID=PG
Servidor=localhost
PortaBanco=5432
Banco=empresa
DbUser=consulta_erp
DbPass=<senha>
```

Para SQL Server, use `DriverID=MSSQL` e a porta TCP da instância (geralmente `1433` na instância padrão). Para MySQL, use `DriverID=MySQL` e a porta do servidor (padrão `3306`). `PortaBanco` designa a conexão SQL. A chave existente `Porta` continua designando a API HTTP.

---

## Estrutura do Projeto

```text
├── uTokensTokenIntegraIA.LLM.pas        # Cliente LLM (Chat Completions, Streaming SSE, Tool Calling, Compactação)
├── uTokensTokenIntegraIA.Firebird.pas   # Agente Especialista Firebird 2.5 a 5.0+ (FireDAC READ-ONLY + Schema/Tools)
├── uTokensTokenIntegraIA.HttpServer.pas # Servidor HTTP REST Indy, Sessões, Jobs Async, Espelhamento e Check Firewall
├── DOCUMENTACAO_API.md                  # Referência detalhada dos endpoints HTTP expostos pelo Demo
└── Demo/
    ├── TokensTokenIntegraIADemo.dpr     # Projeto principal do Demo Delphi VCL
    ├── TokensTokenIntegraIADemo.dproj   # Configurações de compilação do RAD Studio / Delphi
    ├── uFrmMainDemo.pas / .dfm          # Formulário principal (Chat VCL, Config, Console Debug, TrayIcon)
    ├── uFrmWebLocalhostDemo.pas / .dfm  # Janela TEdgeBrowser (WebView2) com posicionamento lado a lado
    ├── uDemoWebLocalhostHtml.pas        # Aplicação HTML/JS/Chart.js/PDF embutida no Cliente Web Localhost
    ├── WebView2Loader.dll               # Loader x86 para o componente VCL TEdgeBrowser
    └── fbclient.dll (e fb2/ fb4/)       # Bibliotecas cliente Firebird para conexão via FireDAC
```

---

## Requisitos e Como Compilar / Executar

### Pré-requisitos
- **Delphi / RAD Studio** (10.4 Sydney, 11 Alexandria, 12 Athens ou superior com suporte a `Vcl.Edge` / FireDAC / Indy).
- **Servidor Firebird** (2.5, 3.0, 4.0 ou 5.0+) acessível localmente ou em rede + `fbclient.dll` compatível com a arquitetura compilada (Win32 por padrão).
- **Microsoft Edge WebView2 Runtime** instalado no Windows (presente por padrão no Windows 10/11) e `WebView2Loader.dll` na pasta do `.exe` para usar o **Cliente Web Localhost**.
- Chave de API válida (`ApiKey`) configurada na tela superior ou no arquivo `.ini`.

### Passo a Passo
1. Abra `Demo\TokensTokenIntegraIADemo.dproj` no **Delphi / RAD Studio**.
2. Compile e execute o projeto (`F9` ou `Shift+F9`).
3. Na primeira abertura:
   - Se `regras_empresa.json` não existir na pasta do `.exe`, ele será criado automaticamente com o perfil básico de **Gerente Geral do comércio varejista**;
   - Informe sua **API Key**, selecione o **Modelo**, aponte o caminho do **Banco Firebird (`.FDB`)** e clique em **Testar Banco**.
4. Envie perguntas diretamente pelo campo inferior da janela VCL ou clique em **Web Localhost** para abrir a interface gráfica lado a lado com suporte a **gráficos Chart.js** e **exportação em PDF**.
