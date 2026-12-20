<a id="topo"></a>

# Receita Federal Data Pipeline



**🌐 Idioma / Language:** [Português](#pt) | [English](#en)

---

<a id="pt"><img width="1909" height="1078" alt="Captura de tela de 2026-12-18 16-52-54" src="https://github.com/user-attachments/assets/338889e6-f176-4ec9-bb67-5ae7543d1066" />
</a>

## 🇧🇷 Português

### 📌 Sobre o projeto

O **Receita Federal Data Pipeline** é um pipeline em Python conteinerizado voltado à ingestão incremental, validação de integridade, anonimização LGPD via HMAC-SHA256, escrita atômica em Parquet, controle de estado e auditoria das bases públicas do CNPJ disponibilizadas pela Receita Federal (**Sócios** e **Empresas / `emprecsv`**).

O objetivo é transformar arquivos CSV brutos da Receita Federal em tabelas analíticas consolidadas, reprodutíveis entre ambientes (Linux host e Docker), resilientes a falhas parciais, sem duplicidade por chave de negócio e sem persistir dados pessoais em texto claro.

### 🗂️ Fonte de dados e artefatos

- **Origem:** arquivos públicos da Receita Federal (Cadastro Nacional da Pessoa Jurídica, CNPJ), organizados nas pastas `data/raw/socios` e `data/raw/empresas`.
- **Formato de entrada:** arquivos CSV delimitados por `;`, sem cabeçalho (`header=None`) e com codificação `latin1`.
- **Esquemas principais:**
  - **Empresas (`emprecsv` / `empresas`):** `cnpj_basico` (chave de negócio na consolidação), `razao_social`, `natureza_juridica`, `qualificacao_responsavel`, `capital_social`, `porte_empresa`, `ent_fed_responsavel`.
  - **Sócios (`socios`):** chave composta (`COMPOSITE_KEYS['socios']`), `cnpj_basico`, `identificador_socio`, `nome_socio`, `cpf_cnpj_socio` / `cnpj_cpf_socio`, `qualificacao_socio`, `data_entrada_sociedade`, `pais`, `representante_legal`, `nome_representante`, `qualificacao_representante`, `faixa_etaria`.
- **Saídas persistidas via volume (`./data:/app/data`):**
  - **Tabelas consolidadas:** `data/processed/socios.parquet` e `data/processed/emprecsv.parquet`.
  - **Estado incremental:** `data/state/socios_state.json` e `data/state/emprecsv_state.json` (além de registros históricos em `data/state/`).
  - **Auditoria por execução:** `data/audit/socios_audit_<timestamp>Z.json`, `data/audit/emprecsv_audit_<timestamp>Z.json` e `data/audit/pipeline_audit.jsonl`.

### 🏗️ Arquitetura detalhada

O projeto separa o **orquestrador de produção** (`main.py` na raiz) dos módulos de domínio (`src/`), recursos SQL (`sql/`) e empacotamento (`Dockerfile`, `docker-compose.yml`, `.env.example`, `.dockerignore`).

```text
receita-federal-data-pipeline/
├── main.py                  # Orquestrador CLI (--dataset socios|emprecsv), estado, merge atômico e auditoria
├── requirements.txt         # Dependências Python (inclui pyarrow==26.0.1)
├── Dockerfile               # Imagem python:3.12-slim-bookworm, usuário app (UID 1000), ENTRYPOINT main.py
├── docker-compose.yml       # Serviço app, env_file (.env), DATA_DIR=/app/data e volume ./data:/app/data
├── .env.example             # Modelo versionado de variáveis (DATA_DIR, LOG_LEVEL, LGPD_HMAC_SECRET_KEY)
├── .dockerignore            # Exclusões de contexto de build (.venv, .git, data, .env, docs, tests)
├── sql/                     # Consultas e scripts SQL auxiliares do projeto
├── src/                     # Pipelines, transformações, anonimização e utilitários
└── data/                    # Volume persistente no host (não versionado)
    ├── raw/
    ├── processed/
    ├── state/
    └── audit/
```

#### Decisões de arquitetura e resolução de caminhos

- **Caminhos baseados em `Path(__file__)`:** no container, `WORKDIR /app` alinha `main.py` (`resolve().parent` -> `/app`) e os módulos em `src/pipelines/` (`resolve().parents[2]` -> `/app`), garantindo leitura e escrita consistentes em `data/raw`, `data/processed`, `data/state` e `data/audit`.
- **Alinhamento de UID/GID (LGPD e volume):** o `Dockerfile` cria o usuário não-root `app` com `UID 1000`, compatível com o usuário do host Linux (`raul:raul`), evitando arquivos órfãos de `root` no bind mount `./data:/app/data` e mantendo permissões restritas (`-rw-------`) nos artefatos gerados.
- **Idempotência por `size`, `mtime` e `SHA-256`:** evita reprocessar arquivos inalterados (`skipped_count`), detecta cópias renomeadas com o mesmo hash (blocos de 4 MB) e só promove o estado em `data/state/` após a consolidação bem-sucedida.
- **Escrita atômica e deduplicação:** lê em *chunks* (250.000 linhas), aplica pseudonimização/HMAC com `LGPD_HMAC_SECRET_KEY`, une com o histórico existente em Parquet e deduplica por chave mantendo o registro mais recente (`keep="last"`).

### ⚙️ Desenvolvimento e etapas do pipeline

1. **Validação de origem:** verificação da existência dos diretórios e filtragem de arquivos válidos, ignorando arquivos ocultos.
2. **Detecção incremental:** comparação de metadados (`size` e `mtime`) com o estado persistido em `data/state/`. O hash `SHA-256` é calculado em blocos de 4 MB apenas quando o arquivo é inédito ou teve os metadados alterados. Essa etapa também identifica cópias duplicadas, com o mesmo conteúdo e nome diferente.
3. **Auditoria:** geração de um arquivo JSON em `data/audit/` (e registro em `pipeline_audit.jsonl`) com o domínio, o *timestamp* da execução e a lista de arquivos previamente rastreados que sofreram modificação.
4. **Leitura, anonimização e consolidação:** leitura dos arquivos elegíveis em *chunks* (250.000 linhas por bloco) com `pandas`, aplicação de HMAC-SHA256 em identificadores sensíveis, unificação com o histórico consolidado e remoção de duplicidades por chave de negócio (`cnpj_base` para empresas; chave composta para sócios), mantendo o registro mais recente com `keep="last"`. O resultado é salvo atomicamente em `Parquet`, em `data/processed/`.
5. **Atualização de estado:** registro de `size`, `mtime` e `sha256` no JSON de estado somente após a consolidação.

### 🔀 Fluxogramas do projeto e por etapa

#### Fluxo geral do projeto

```mermaid
flowchart TD
    A[("Arquivos CSV Brutos<br/>data/raw/empresas e socios")] --> B["Validação de Diretório<br/>e Listagem de Arquivos"]
    B --> C["Detecção Incremental<br/>Metadados + SHA-256 em blocos"]
    C --> D["Auditoria JSON<br/>data/audit/"]
    C --> E["Leitura em Chunks<br/>Pandas"]
    E --> F["Anonimização LGPD<br/>HMAC-SHA256"]
    F --> G["Consolidação e Deduplicação<br/>Parquet em data/processed/"]
    G --> H["Atualização de Estado<br/>data/state/"]
```

#### Etapa 1 — Visão ponta a ponta do orquestrador (`main.py`)

```mermaid
flowchart TD
    A["CLI: python main.py --dataset socios|emprecsv"] --> B["Carregar .env / Ambiente<br/>DATA_DIR, LOG_LEVEL, LGPD_HMAC_SECRET_KEY"]
    B --> C["Validar Diretórios e Listar CSVs<br/>Ignorar ocultos / data/raw/<dataset>"]
    C --> D["Detecção Incremental<br/>size + mtime + SHA-256 (blocos de 4 MB)"]
    D --> E{"Há arquivos novos<br/>ou modificados?"}
    E -- "Não (skip)" --> F["Registrar Auditoria JSON<br/>skipped_count=N, staged_count=0"]
    E -- "Sim" --> G["Leitura em Chunks (250k linhas)<br/>+ Anonimização HMAC / LGPD"]
    G --> H["Merge com Parquet Existente<br/>+ Deduplicação por Chave (keep=last)"]
    H --> I["Escrita Atômica em Parquet<br/>data/processed/<dataset>.parquet"]
    I --> J["Atualizar Estado JSON<br/>data/state/<dataset>_state.json"]
    J --> K["Gravar Auditoria JSON + JSONL<br/>data/audit/"]
    F --> L["Retornar Resumo JSON (exit 0)"]
    K --> L
```

#### Etapa 2 — Detecção incremental e verificação de hash

```mermaid
flowchart LR
    X["Arquivo em data/raw/"] --> Y["Ler size e mtime"]
    Y --> Z{"Existe em<br/>data/state/*_state.json?"}
    Z -- "Não" --> H1["Calcular SHA-256 em blocos de 4 MB"]
    Z -- "Sim" --> M{"size e mtime<br/>iguais?"}
    M -- "Sim" --> S["Marcar como SKIPPED<br/>Sem reprocessamento"]
    M -- "Não" --> H1
    H1 --> D{"Hash já visto<br/>em outro arquivo?"}
    D -- "Sim" --> DUP["Registrar cópia duplicada<br/>na auditoria"]
    D -- "Não" --> STG["Enfileirar para STAGED"]
    DUP --> STG
```

#### Etapa 3 — Consolidação, LGPD e recuperação de falhas parciais

```mermaid
flowchart TD
    P1["Chunks Validados (latin1, sep=';')"] --> P2["Aplicar HMAC-SHA256<br/>em campos sensíveis"]
    P2 --> P3["Carregar Parquet Atual<br/>(se existir)"]
    P3 --> P4["Concatenar Histórico + Lote<br/>e Deduplicar por Chave"]
    P4 --> P5{"Falha durante<br/>chunk ou write?"}
    P5 -- "Sim" --> P6["Preservar Estado Anterior<br/>Registrar failed_count > 0"]
    P5 -- "Não" --> P7["Substituição Atômica<br/>data/processed/<dataset>.parquet"]
    P7 --> P8["Persistir State JSON<br/>e Audit JSON"]
```

#### Etapa 4 — Empacotamento e execução no Docker Compose

```mermaid
flowchart LR
    HOST["Host Linux (UID 1000)<br/>./data (raw, processed, state, audit)<br/>.env"] <--> VOL["Bind Mount<br/>./data:/app/data"]
    VOL <--> CONT["Container app (UID 1000)<br/>lgpd_dados:latest<br/>ENTRYPOINT [python, main.py]"]
    BUILD["Dockerfile + requirements.txt<br/>(inclui pyarrow==26.0.1)"] -. "docker compose build --no-cache" .-> CONT
```

### ✨ Funcionalidades

- Ingestão incremental baseada em metadados (`size` e `mtime`) e em hash `SHA-256` em blocos de 4 MB.
- Identificação de cópias duplicadas (mesmo conteúdo, nome diferente).
- Auditoria em JSON e JSONL das execuções e dos arquivos já rastreados que foram modificados.
- Leitura em *chunks* de 250.000 linhas.
- Pseudonimização / anonimização LGPD via HMAC-SHA256 com `LGPD_HMAC_SECRET_KEY`.
- Consolidação sem duplicidade por chave de negócio, mantendo o registro mais recente (`keep="last"`).
- Escrita atômica em formato `Parquet` com `pyarrow`.
- Atualização do estado somente após a consolidação e resiliência a falhas parciais.
- Execução conteinerizada com usuário não-root (`UID 1000`) e persistência em volume.

### 💼 Valor gerado e ganhos de negócio

| Entrega | Ganho potencial |
|---|---|
| Detecção incremental | Evita reprocessar arquivos já consolidados, reduzindo tempo e uso de recursos |
| Auditoria em JSON / JSONL | Rastreabilidade das execuções e das alterações em arquivos já conhecidos |
| Deduplicação por chave de negócio | Tabelas analíticas sem registros duplicados |
| Leitura em *chunks* | Processamento de arquivos grandes com menor consumo de memória |
| Anonimização LGPD (HMAC-SHA256) | Menor risco de exposição de dados pessoais |
| Empacotamento Docker (`UID 1000`) | Reprodutibilidade entre ambientes e persistência segura sem bloqueio de permissões |

> **Nota:** os ganhos acima são potenciais e ainda não foram medidos em benchmark formal de produção.

### 🧪 Cenários testados e validados

| Cenário | Comando / Contexto | Resultado observado | Critério validado |
|---|---|---|---|
| Build limpo da imagem | `docker compose build --no-cache` | Concluído (`exit 0`), `lgpd_dados:latest` com `main.py`, `src/`, `sql/` e `pyarrow==26.0.1` | Reprodutibilidade e dependências completas |
| Execução principal (`socios`) | `docker compose up` | `staged_count: 1`, `failed_count: 0`, `skipped_count: 0`, `final_rows: 2.021.592` (`exit 0`) | Orquestração via `ENTRYPOINT` e persistência no host |
| Execução secundária (`emprecsv`) | `docker compose run --rm app --dataset emprecsv` | `4.494.860` linhas consolidadas em `data/processed/emprecsv.parquet` | Suporte multi-dataset no mesmo container |
| Idempotência e reprocessamento | Reexecuções sobre arquivos já rastreados | `skipped_count: 1`, `staged_count: 0`, `failed_count: 0` | Sem duplicação de trabalho em reexecuções |
| Unicidade (`socios`) | Verificação `non_null` em `cpf_cnpj_socio` pela chave composta | `rows=2021592`, `non_null=2017911`, `dups_non_null=0` | Integridade referencial / chave composta |
| Unicidade (`emprecsv`) | Verificação em `cnpj_basico` | `0` duplicatas na chave de negócio | Integridade da base de empresas |
| Resiliência a falha parcial | Simulação de erro em lote / etapa | Estado em `data/state/` não avança indevidamente; erro registrado em auditoria | Recuperação segura sem corromper o histórico |
| Permissões no volume | `ls -la data/processed/ data/state/ data/audit/` | Arquivos pertencentes a `raul:raul` (`UID 1000`), sem bloqueio de `root` | Compatibilidade Linux host ↔ container |

#### Incidentes diagnosticados e corrigidos durante a conteinerização

1. **Divergência de entrypoint:** o `Dockerfile` inicial chamava `python -m src.main` sem copiar `main.py`. Corrigido com `COPY main.py ./`, `COPY sql/ ./sql/` e `ENTRYPOINT ["python", "main.py"]`.
2. **Indentação YAML no Compose:** `env_file` e `volumes` no `docker-compose.yml` apresentavam desalinhamento; corrigido para o formato válido do Compose v2+.
3. **Motor Parquet ausente na imagem:** `pandas.read_parquet` falhou por ausência de `pyarrow`/`fastparquet` no `requirements.txt`. Adicionado `pyarrow==26.0.1` e reconstruído com `--no-cache`.

### 🛠️ Tecnologias utilizadas

| Tecnologia | Finalidade |
|---|---|
| Python 3.12 | Linguagem do orquestrador (`main.py`) e pipelines |
| pandas & pyarrow (`26.0.1`) | Leitura em *chunks*, consolidação, deduplicação e E/S Parquet |
| HMAC / SHA-256 | Pseudonimização LGPD e verificação de integridade em blocos de 4 MB |
| JSON / JSONL | Controle de estado incremental (`data/state/`) e trilhas de auditoria (`data/audit/`) |
| Docker & Docker Compose | Build reprodutível, usuário não-root (`UID 1000`) e persistência via volume |

### 🐳 Como executar

**Requisitos:** Docker e Docker Compose (v2+).

1. Clone o repositório e entre na pasta do projeto:

   ```bash
   git clone <url-do-repositorio>
   cd receita-federal-data-pipeline
   ```

2. Crie o arquivo de variáveis de ambiente a partir do modelo e configure `LGPD_HMAC_SECRET_KEY`:

   ```bash
   cp .env.example .env
   ```

3. Posicione os arquivos CSV da Receita Federal em `data/raw/socios` e `data/raw/empresas`.
4. Construa a imagem sem cache (recomendado após alterações em `Dockerfile` ou `requirements.txt`):

   ```bash
   docker compose build --no-cache
   ```

5. Execute o pipeline (`socios` por padrão via `CMD`, ou `emprecsv` explicitamente):

   ```bash
   docker compose up
   docker compose run --rm app --dataset emprecsv
   ```

6. Confira os artefatos persistidos no host:

   ```bash
   ls -la data/processed/ data/state/ data/audit/
   ```

> **Observação:** a pasta `data/` e o arquivo `.env` não são versionados nem incluídos na imagem. Os dados de entrada e os resultados ficam na sua máquina por meio do bind mount `./data:/app/data`.

### 👤 Autor

**DevRaulOliveira** · [GitHub](https://github.com/DevRaulOliveira)

[⬆️ Voltar ao topo](#topo)

---

<a id="en"></a>

## 🇺🇸 English

### 📌 About the project

**Receita Federal Data Pipeline** is a containerized Python pipeline for incremental ingestion, integrity validation, HMAC-SHA256 LGPD anonymization, atomic Parquet writes, state tracking, and auditing of Brazil's public CNPJ datasets (**Partners / `socios`** and **Companies / `emprecsv`**).

Its goal is to turn raw Federal Revenue CSV files into consolidated analytical tables that are reproducible across environments (Linux host and Docker), resilient to partial failures, free of business-key duplicates, and free of plain-text personal identifiers.

### 🗂️ Data sources and artifacts

- **Origin:** public Federal Revenue CNPJ files under `data/raw/socios` and `data/raw/empresas`.
- **Input format:** `;`-delimited CSV files, no header (`header=None`), `latin1` encoding.
- **Core schemas:**
  - **Companies (`emprecsv` / `empresas`):** `cnpj_basico` (consolidation business key), `razao_social`, `natureza_juridica`, `qualificacao_responsavel`, `capital_social`, `porte_empresa`, `ent_fed_responsavel`.
  - **Partners (`socios`):** composite key (`COMPOSITE_KEYS['socios']`), `cnpj_basico`, `identificador_socio`, `nome_socio`, `cpf_cnpj_socio` / `cnpj_cpf_socio`, `qualificacao_socio`, `data_entrada_sociedade`, `pais`, `representante_legal`, `nome_representante`, `qualificacao_representante`, `faixa_etaria`.
- **Volume-persisted outputs (`./data:/app/data`):**
  - **Consolidated tables:** `data/processed/socios.parquet` and `data/processed/emprecsv.parquet`.
  - **Incremental state:** `data/state/socios_state.json` and `data/state/emprecsv_state.json` (plus prior state records under `data/state/`).
  - **Audit logs:** `data/audit/socios_audit_<timestamp>Z.json`, `data/audit/emprecsv_audit_<timestamp>Z.json`, and `data/audit/pipeline_audit.jsonl`.

### 🏗️ Detailed architecture

The repository separates the **production orchestrator** (`main.py` at the root) from domain code (`src/`), SQL assets (`sql/`), and packaging files (`Dockerfile`, `docker-compose.yml`, `.env.example`, `.dockerignore`).

```text
receita-federal-data-pipeline/
├── main.py                  # CLI orchestrator (--dataset socios|emprecsv), state, atomic merge & audit
├── requirements.txt         # Python dependencies (includes pyarrow==26.0.1)
├── Dockerfile               # python:3.12-slim-bookworm, non-root app (UID 1000), ENTRYPOINT main.py
├── docker-compose.yml       # app service, env_file (.env), DATA_DIR=/app/data & ./data:/app/data volume
├── .env.example             # Versioned env template (DATA_DIR, LOG_LEVEL, LGPD_HMAC_SECRET_KEY)
├── .dockerignore            # Build context exclusions (.venv, .git, data, .env, docs, tests)
├── sql/                     # Project SQL scripts/queries
├── src/                     # Pipelines, transformations, anonymization & helpers
└── data/                    # Host-persisted volume (not versioned)
    ├── raw/
    ├── processed/
    ├── state/
    └── audit/
```

#### Architecture decisions and path resolution

- **`Path(__file__)` alignment:** inside the container, `WORKDIR /app` keeps `main.py` (`resolve().parent` -> `/app`) and `src/pipelines/` (`resolve().parents[2]` -> `/app`) aligned with `data/raw`, `data/processed`, `data/state`, and `data/audit`.
- **UID/GID parity (LGPD & volume):** the `Dockerfile` creates non-root user `app` with `UID 1000`, matching the host Linux user (`raul:raul`) to prevent `root`-owned files on `./data:/app/data` while keeping restricted file modes (`-rw-------`).
- **Idempotency via `size`, `mtime`, and `SHA-256`:** skips unchanged files (`skipped_count`), detects renamed copies with identical hashes (4 MB blocks), and promotes `data/state/` only after consolidation succeeds.
- **Atomic writes & deduplication:** streams 250,000-row chunks, applies HMAC pseudonymization using `LGPD_HMAC_SECRET_KEY`, merges with existing Parquet history, and deduplicates on business keys (`keep="last"`).

### ⚙️ Development and pipeline stages

1. **Source validation:** checks that directories exist and filters valid files, ignoring hidden ones.
2. **Incremental detection:** compares metadata (`size` and `mtime`) with the state stored in `data/state/`. `SHA-256` is computed in 4 MB blocks only when a file is new or its metadata changed, also detecting duplicate copies under different filenames.
3. **Auditing:** writes a JSON file in `data/audit/` (and appends to `pipeline_audit.jsonl`) with the domain, run timestamp, and modified tracked files.
4. **Reading, anonymization, and consolidation:** reads eligible files in 250,000-row chunks with `pandas`, applies HMAC-SHA256 to sensitive identifiers, merges with existing history, and deduplicates by business key (`cnpj_base` for companies; composite key for partners) keeping `keep="last"`. Outputs atomic `Parquet` files under `data/processed/`.
5. **State update:** records `size`, `mtime`, and `sha256` in the state JSON only after consolidation.

### 🔀 Project and stage flowcharts

#### End-to-end project flow

```mermaid
flowchart TD
    A[("Raw CSV Files<br/>data/raw/empresas and socios")] --> B["Directory Validation<br/>and File Listing"]
    B --> C["Incremental Detection<br/>Metadata + block-wise SHA-256"]
    C --> D["JSON Audit<br/>data/audit/"]
    C --> E["Chunked Reading<br/>Pandas"]
    E --> F["LGPD Anonymization<br/>HMAC-SHA256"]
    F --> G["Consolidation and Deduplication<br/>Parquet in data/processed/"]
    G --> H["State Update<br/>data/state/"]
```

#### Stage 1 — Orchestrator flow (`main.py`)

```mermaid
flowchart TD
    A["CLI: python main.py --dataset socios|emprecsv"] --> B["Load .env / Env Vars<br/>DATA_DIR, LOG_LEVEL, LGPD_HMAC_SECRET_KEY"]
    B --> C["Validate Directories & List CSVs<br/>Skip hidden / data/raw/<dataset>"]
    C --> D["Incremental Detection<br/>size + mtime + SHA-256 (4 MB blocks)"]
    D --> E{"New or modified<br/>files?"}
    E -- "No (skip)" --> F["Write JSON Audit<br/>skipped_count=N, staged_count=0"]
    E -- "Yes" --> G["Read Chunks (250k rows)<br/>+ HMAC / LGPD Anonymization"]
    G --> H["Merge with Existing Parquet<br/>+ Key Deduplication (keep=last)"]
    H --> I["Atomic Parquet Write<br/>data/processed/<dataset>.parquet"]
    I --> J["Update State JSON<br/>data/state/<dataset>_state.json"]
    J --> K["Write Audit JSON + JSONL<br/>data/audit/"]
    F --> L["Emit Summary JSON (exit 0)"]
    K --> L
```

#### Stage 2 — Incremental detection and hash verification

```mermaid
flowchart LR
    X["File in data/raw/"] --> Y["Read size and mtime"]
    Y --> Z{"Present in<br/>data/state/*_state.json?"}
    Z -- "No" --> H1["Compute SHA-256 in 4 MB blocks"]
    Z -- "Yes" --> M{"size and mtime<br/>unchanged?"}
    M -- "Yes" --> S["Mark as SKIPPED<br/>No reprocessing"]
    M -- "No" --> H1
    H1 --> D{"Hash seen in<br/>another file?"}
    D -- "Yes" --> DUP["Record duplicate copy<br/>in audit log"]
    D -- "No" --> STG["Queue as STAGED"]
    DUP --> STG
```

#### Stage 3 — Consolidation, LGPD, and partial failure recovery

```mermaid
flowchart TD
    P1["Validated Chunks (latin1, sep=';')"] --> P2["Apply HMAC-SHA256<br/>to sensitive fields"]
    P2 --> P3["Load Existing Parquet<br/>(if present)"]
    P3 --> P4["Concat History + Batch<br/>& Deduplicate by Key"]
    P4 --> P5{"Error during<br/>chunk or write?"}
    P5 -- "Yes" --> P6["Keep Prior State<br/>Record failed_count > 0"]
    P5 -- "No" --> P7["Atomic Replace<br/>data/processed/<dataset>.parquet"]
    P7 --> P8["Persist State JSON<br/>and Audit JSON"]
```

#### Stage 4 — Docker Compose packaging and runtime

```mermaid
flowchart LR
    HOST["Linux Host (UID 1000)<br/>./data (raw, processed, state, audit)<br/>.env"] <--> VOL["Bind Mount<br/>./data:/app/data"]
    VOL <--> CONT["Container app (UID 1000)<br/>lgpd_dados:latest<br/>ENTRYPOINT [python, main.py]"]
    BUILD["Dockerfile + requirements.txt<br/>(includes pyarrow==26.0.1)"] -. "docker compose build --no-cache" .-> CONT
```

### ✨ Features

- Incremental ingestion based on metadata (`size` and `mtime`) and 4 MB block-wise `SHA-256` hashing.
- Detection of duplicate copies (same content, different filename).
- JSON and JSONL auditing of runs and modified tracked files.
- Chunked reading at 250,000 rows per batch.
- LGPD pseudonymization / anonymization via HMAC-SHA256 with `LGPD_HMAC_SECRET_KEY`.
- Business-key deduplication keeping the most recent record (`keep="last"`).
- Atomic `Parquet` output via `pyarrow`.
- State updates only after consolidation, with partial failure resilience.
- Non-root containerized execution (`UID 1000`) with persistent host volume.

### 💼 Value delivered and business gains

| Deliverable | Potential gain |
|---|---|
| Incremental detection | Avoids reprocessing already consolidated files, saving time and resources |
| JSON / JSONL audit | Traceability of runs and changes to known files |
| Business-key deduplication | Analytical tables without duplicate records |
| Chunked reading | Large files processed with lower memory usage |
| LGPD anonymization (HMAC-SHA256) | Lower risk of exposing personal data |
| Docker packaging (`UID 1000`) | Reproducible environments and safe persistence without permission lockouts |

> **Note:** the gains above are potential and have not been measured in a formal production benchmark yet.

### 🧪 Tested and validated scenarios

| Scenario | Command / Context | Observed result | Validated criteria |
|---|---|---|---|
| Clean image build | `docker compose build --no-cache` | Succeeded (`exit 0`), `lgpd_dados:latest` with `main.py`, `src/`, `sql/`, `pyarrow==26.0.1` | Reproducibility and complete dependencies |
| Primary run (`socios`) | `docker compose up` | `staged_count: 1`, `failed_count: 0`, `skipped_count: 0`, `final_rows: 2,021,592` (`exit 0`) | `ENTRYPOINT` orchestration and host persistence |
| Secondary run (`emprecsv`) | `docker compose run --rm app --dataset emprecsv` | `4,494,860` consolidated rows in `data/processed/emprecsv.parquet` | Multi-dataset support in the same container |
| Idempotency & re-runs | Re-running over already tracked files | `skipped_count: 1`, `staged_count: 0`, `failed_count: 0` | No duplicate work on repeated runs |
| Uniqueness (`socios`) | `non_null` `cpf_cnpj_socio` check on composite key | `rows=2021592`, `non_null=2017911`, `dups_non_null=0` | Composite key integrity |
| Uniqueness (`emprecsv`) | `cnpj_basico` check | `0` duplicates on business key | Company table integrity |
| Partial failure resilience | Simulated batch/stage error | `data/state/` does not advance prematurely; failure logged in audit | Safe recovery without corrupting history |
| Volume permissions | `ls -la data/processed/ data/state/ data/audit/` | Files owned by `raul:raul` (`UID 1000`), no `root` lockouts | Linux host ↔ container parity |

#### Issues diagnosed and resolved during containerization

1. **Entrypoint mismatch:** the initial `Dockerfile` invoked `python -m src.main` without copying `main.py`. Fixed with `COPY main.py ./`, `COPY sql/ ./sql/`, and `ENTRYPOINT ["python", "main.py"]`.
2. **Compose YAML indentation:** `env_file` and `volumes` had misaligned indentation; fixed for Compose v2+.
3. **Missing Parquet engine in image:** `pandas.read_parquet` failed without `pyarrow`/`fastparquet` in `requirements.txt`. Added `pyarrow==26.0.1` and rebuilt with `--no-cache`.

### 🛠️ Technologies used

| Technology | Purpose |
|---|---|
| Python 3.12 | Orchestrator (`main.py`) and pipeline language |
| pandas & pyarrow (`26.0.1`) | Chunked reading, consolidation, deduplication, and Parquet I/O |
| HMAC / SHA-256 | LGPD pseudonymization and 4 MB block-wise integrity checks |
| JSON / JSONL | Incremental state (`data/state/`) and audit trails (`data/audit/`) |
| Docker & Docker Compose | Reproducible builds, non-root user (`UID 1000`), and volume persistence |

### 🐳 How to run

**Requirements:** Docker and Docker Compose (v2+).

1. Clone the repository and enter the directory:

   ```bash
   git clone <repository-url>
   cd receita-federal-data-pipeline
   ```

2. Create `.env` from the template and set `LGPD_HMAC_SECRET_KEY`:

   ```bash
   cp .env.example .env
   ```

3. Place the Federal Revenue CSV files under `data/raw/socios` and `data/raw/empresas`.
4. Build the image without cache (recommended after `Dockerfile` or `requirements.txt` edits):

   ```bash
   docker compose build --no-cache
   ```

5. Run the pipeline (`socios` by default via `CMD`, or `emprecsv` explicitly):

   ```bash
   docker compose up
   docker compose run --rm app --dataset emprecsv
   ```

6. Verify persisted artifacts on the host:

   ```bash
   ls -la data/processed/ data/state/ data/audit/
   ```

> **Note:** `data/` and `.env` are neither versioned nor included in the image. Raw inputs, Parquet outputs, state files, and audit logs remain on the host via the `./data:/app/data` bind mount.

### 👤 Author

**DevRaulOliveira** · [GitHub](https://github.com/DevRaulOliveira)

[⬆️ Back to top](#topo)
