<a id="topo"></a>

# Receita Federal Data Pipeline

**🌐 Idioma / Language:** [Português](#pt) | [English](#en)

---

<a id="pt"></a>

## 🇧🇷 Português

### 📌 Sobre o projeto

O **Receita Federal Data Pipeline** é um pipeline em Python voltado à ingestão incremental, ao controle de estado, à auditoria e à consolidação cadastral das bases públicas do CNPJ disponibilizadas pela Receita Federal (**Empresas** e **Sócios**), com escopo definido para aplicação de anonimização em conformidade com a LGPD.

O objetivo é transformar arquivos brutos da Receita Federal em tabelas analíticas consolidadas, sem duplicidade de registros e sem persistir dados pessoais em texto claro.

### 🗂️ Fonte de dados

- **Origem:** arquivos públicos da Receita Federal (Cadastro Nacional da Pessoa Jurídica, CNPJ), organizados nas pastas `data/raw/empresas` e `data/raw/socios`.
- **Formato:** arquivos CSV separados por `;`, sem cabeçalho (`header=None`) e com codificação `latin1`.
- **Conteúdo:**
  - **Empresas (`empresas`):** `cnpj_base`, `razao_social`, `natureza_juridica`, `qualificacao_responsavel`, `capital_social`, `porte_empresa`, `ent_fed_responsavel`.
  - **Sócios (`socios`):** `cnpj_basico`, `identificador_socio`, `nome_socio`, `cnpj_cpf_socio`, `qualificacao_socio`, `data_entrada_sociedade`, `pais`, `representante_legal`, `nome_representante`, `qualificacao_representante`, `faixa_etaria`.

### ⚙️ Desenvolvimento

1. **Validação de origem:** verificação da existência dos diretórios e filtragem de arquivos válidos, ignorando arquivos ocultos.
2. **Detecção incremental:** comparação de metadados (`size` e `mtime`) com o estado persistido em `data/state/`. O hash `SHA-256` é calculado em blocos de 4 MB apenas quando o arquivo é inédito ou teve os metadados alterados. Essa etapa também identifica cópias duplicadas, com o mesmo conteúdo e nome diferente.
3. **Auditoria:** geração de um arquivo JSON em `data/audit/` com o domínio, o *timestamp* da execução e a lista de arquivos previamente rastreados que sofreram modificação.
4. **Leitura e consolidação:** leitura dos arquivos elegíveis em *chunks* (250.000 linhas por bloco) com `pandas`, unificação com o histórico consolidado e remoção de duplicidades por chave de negócio (`cnpj_base` para empresas; chave composta para sócios), mantendo o registro mais recente com `keep="last"`. O resultado é salvo em `Parquet`, em `data/processed/`.
5. **Atualização de estado:** registro de `size`, `mtime` e `sha256` no JSON de estado somente após a consolidação.

### 🔀 Fluxo do projeto

```mermaid
flowchart TD
    A[("Arquivos CSV Brutos<br/>data/raw/empresas e socios")] --> B["Validação de Diretório<br/>e Listagem de Arquivos"]
    B --> C["Detecção Incremental<br/>Metadados + SHA-256 em blocos"]
    C --> D["Auditoria JSON<br/>data/audit/"]
    C --> E["Leitura em Chunks<br/>Pandas"]
    E --> F["Anonimização LGPD<br/>(Em desenvolvimento)"]
    F --> G["Consolidação e Deduplicação<br/>Parquet em data/processed/"]
    G --> H["Atualização de Estado<br/>data/state/"]
```

### ✨ Funcionalidades

- Ingestão incremental baseada em metadados (`size` e `mtime`) e em hash `SHA-256`.
- Identificação de cópias duplicadas (mesmo conteúdo, nome diferente).
- Auditoria em JSON dos arquivos já rastreados que foram modificados.
- Leitura em *chunks* de 250.000 linhas.
- Consolidação sem duplicidade por chave de negócio, mantendo o registro mais recente.
- Saída em formato `Parquet`.
- Atualização do estado somente após a consolidação.
- Anonimização em conformidade com a LGPD (em desenvolvimento).

### 💼 Valor gerado e ganhos de negócio

| Entrega | Ganho potencial |
|---|---|
| Detecção incremental | Evita reprocessar arquivos já consolidados, reduzindo tempo e uso de recursos |
| Auditoria em JSON | Rastreabilidade das execuções e das alterações em arquivos já conhecidos |
| Deduplicação por chave de negócio | Tabelas analíticas sem registros duplicados |
| Leitura em *chunks* | Processamento de arquivos grandes com menor consumo de memória |
| Anonimização LGPD (em desenvolvimento) | Menor risco de exposição de dados pessoais |

> **Nota:** os ganhos acima são potenciais e ainda não foram medidos.

### 🛠️ Tecnologias utilizadas

| Tecnologia | Finalidade |
|---|---|
| Python | Linguagem do pipeline |
| pandas | Leitura em *chunks*, consolidação e deduplicação |
| Parquet | Formato das tabelas consolidadas |
| SHA-256 | Identificação do conteúdo dos arquivos |
| JSON | Registro de estado e de auditoria |
| Docker e Docker Compose | Execução reproduzível em diferentes máquinas |

### 🐳 Como executar

**Requisitos:** Docker e Docker Compose.

1. Clone o repositório e entre na pasta do projeto.
2. Crie o arquivo de variáveis de ambiente a partir do modelo:

   ```bash
   cp .env.example .env
   ```

3. Coloque os arquivos CSV da Receita Federal em `data/raw/empresas` e `data/raw/socios`.
4. Construa a imagem:

   ```bash
   docker compose build
   ```

5. Execute o pipeline:

   ```bash
   docker compose run --rm app
   ```

> **Observação:** a pasta `data/` não é versionada nem incluída na imagem. Os dados de entrada e os resultados ficam na sua máquina, por meio de um volume do Docker.

### 👤 Autor

**DevRaulOliveira** · [GitHub](https://github.com/DevRaulOliveira)

[⬆️ Voltar ao topo](#topo)

---

<a id="en"></a>

## 🇺🇸 English

### 📌 About the project

**Receita Federal Data Pipeline** is a Python pipeline for incremental ingestion, state control, auditing and registry consolidation of the public CNPJ datasets published by the Brazilian Federal Revenue Service (**Companies** and **Partners**). It is scoped for anonymization in compliance with LGPD, Brazil's data protection law.

The goal is to turn raw Federal Revenue files into consolidated analytical tables, with no duplicate records and no personal data stored in clear text.

### 🗂️ Data source

- **Origin:** public Federal Revenue files (National Register of Legal Entities, CNPJ), organized in the `data/raw/empresas` and `data/raw/socios` folders.
- **Format:** CSV files separated by `;`, with no header (`header=None`) and `latin1` encoding.
- **Content:**
  - **Companies (`empresas`):** `cnpj_base`, `razao_social`, `natureza_juridica`, `qualificacao_responsavel`, `capital_social`, `porte_empresa`, `ent_fed_responsavel`.
  - **Partners (`socios`):** `cnpj_basico`, `identificador_socio`, `nome_socio`, `cnpj_cpf_socio`, `qualificacao_socio`, `data_entrada_sociedade`, `pais`, `representante_legal`, `nome_representante`, `qualificacao_representante`, `faixa_etaria`.

### ⚙️ Development

1. **Source validation:** checks that the directories exist and filters valid files, ignoring hidden ones.
2. **Incremental detection:** compares metadata (`size` and `mtime`) with the state stored in `data/state/`. The `SHA-256` hash is computed in 4 MB blocks only when a file is new or its metadata has changed. This step also identifies duplicate copies, meaning files with the same content under different names.
3. **Auditing:** generates a JSON file in `data/audit/` with the domain, the run *timestamp* and the list of previously tracked files that were modified.
4. **Reading and consolidation:** reads eligible files in *chunks* (250,000 rows per block) with `pandas`, merges them with the consolidated history and removes duplicates by business key (`cnpj_base` for companies; a composite key for partners), keeping the most recent record with `keep="last"`. The result is saved as `Parquet` in `data/processed/`.
5. **State update:** records `size`, `mtime` and `sha256` in the state JSON only after consolidation.

### 🔀 Project flow

```mermaid
flowchart TD
    A[("Raw CSV Files<br/>data/raw/empresas and socios")] --> B["Directory Validation<br/>and File Listing"]
    B --> C["Incremental Detection<br/>Metadata + block-wise SHA-256"]
    C --> D["JSON Audit<br/>data/audit/"]
    C --> E["Chunked Reading<br/>Pandas"]
    E --> F["LGPD Anonymization<br/>(In development)"]
    F --> G["Consolidation and Deduplication<br/>Parquet in data/processed/"]
    G --> H["State Update<br/>data/state/"]
```

### ✨ Features

- Incremental ingestion based on metadata (`size` and `mtime`) and `SHA-256` hashing.
- Detection of duplicate copies (same content, different name).
- JSON audit of already tracked files that were modified.
- Reading in *chunks* of 250,000 rows.
- Consolidation with no duplicates by business key, keeping the most recent record.
- Output in `Parquet` format.
- State updated only after consolidation.
- Anonymization in compliance with LGPD (in development).

### 💼 Value delivered and business gains

| Deliverable | Potential gain |
|---|---|
| Incremental detection | Avoids reprocessing files already consolidated, saving time and resources |
| JSON audit | Traceability of runs and of changes to known files |
| Deduplication by business key | Analytical tables with no duplicate records |
| Reading in *chunks* | Large files processed with lower memory usage |
| LGPD anonymization (in development) | Lower risk of exposing personal data |

> **Note:** the gains above are potential and have not been measured yet.

### 🛠️ Technologies used

| Technology | Purpose |
|---|---|
| Python | Pipeline language |
| pandas | Chunked reading, consolidation and deduplication |
| Parquet | Format of the consolidated tables |
| SHA-256 | Identifying file content |
| JSON | State and audit records |
| Docker and Docker Compose | Reproducible execution across machines |

### 🐳 How to run

**Requirements:** Docker and Docker Compose.

1. Clone the repository and enter the project folder.
2. Create the environment file from the template:

   ```bash
   cp .env.example .env
   ```

3. Place the Federal Revenue CSV files in `data/raw/empresas` and `data/raw/socios`.
4. Build the image:

   ```bash
   docker compose build
   ```

5. Run the pipeline:

   ```bash
   docker compose run --rm app
   ```

> **Note:** the `data/` folder is neither versioned nor included in the image. Input data and results stay on your machine through a Docker volume.

### 👤 Author

**DevRaulOliveira** · [GitHub](https://github.com/DevRaulOliveira)

[⬆️ Back to top](#topo)