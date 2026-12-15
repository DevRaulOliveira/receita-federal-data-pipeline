<a id="topo"></a>

# Receita Federal Data Pipeline

**🌐 Idioma / Language:** [Português](#pt) | [English](#en)

---

<a id="pt"></a>

## 🇧🇷 Português

### 📌 Sobre o projeto

O **Receita Federal Data Pipeline** é um pipeline em Python voltado à ingestão incremental, controle de estado, auditoria e consolidação cadastral das bases públicas do CNPJ disponibilizadas pela Receita Federal (**Empresas** e **Sócios**), com escopo definido para aplicação de anonimização em conformidade com a LGPD.

O objetivo é transformar arquivos brutos da Receita Federal em tabelas analíticas consolidadas, sem duplicidade de registros e sem persistir dados pessoais em texto claro.


### 🗂️ Fonte de dados

- **Origem:** arquivos públicos da Receita Federal (Cadastro Nacional da Pessoa Jurídica — CNPJ), organizados nas pastas `data/raw/empresas` e `data/raw/socios`.
- **Formato:** arquivos CSV separados por `;`, sem cabeçalho (`header=None`) e com codificação `latin1`.
- **Conteúdo:**
  - **Empresas (`empresas`):** `cnpj_base`, `razao_social`, `natureza_juridica`, `qualificacao_responsavel`, `capital_social`, `porte_empresa`, `ent_fed_responsavel`.
  - **Sócios (`socios`):** `cnpj_basico`, `identificador_socio`, `nome_socio`, `cnpj_cpf_socio`, `qualificacao_socio`, `data_entrada_sociedade`, `pais`, `representante_legal`, `nome_representante`, `qualificacao_representante`, `faixa_etaria`.


### ⚙️ Desenvolvimento

1. **Validação de origem:** verificação da existência dos diretórios e filtragem de arquivos válidos (ignorando arquivos ocultos).
2. **Detecção incremental:** comparação de metadados (`size` e `mtime`) com o estado persistido em `data/state/`, calculando o hash `SHA-256` em blocos de 4 MB apenas quando o arquivo é inédito ou sofreu alteração de metadados, além de identificar cópias duplicadas com mesmo conteúdo e nome diferente.
3. **Auditoria:** geração de arquivo JSON em `data/audit/` contendo o domínio, o *timestamp* da execução e a lista de arquivos previamente rastreados que sofreram modificação.
4. **Leitura e consolidação:** leitura dos arquivos elegíveis em *chunks* (250.000 linhas por bloco) com `pandas`, unificação com o histórico consolidado e remoção de duplicidades por chave de negócio (`cnpj_base` para empresas; chave composta para sócios, mantendo o registro mais recente com `keep="last"`), salvando em `Parquet` (`data/processed/`).
5. **Atualização de estado:** registro de `size`, `mtime` e `sha256` no JSON de estado apenas após a consolidação.


### 🔀 Fluxo do projeto

```mermaid
flowchart TD
    A[("Arquivos CSV Brutos<br/>data/raw/empresas & socios")] --> B["Validação de Diretório<br/>e Listagem de Arquivos"]
    B --> C["Detecção Incremental<br/>Metadados + SHA-256 em blocos"]
    C --> D["Auditoria JSON<br/>data/audit/"]
    C --> E["Leitura em Chunks<br/>Pandas"]
    E --> F["Anonimização LGPD<br/>(Em desenvolvimento)"]
    F --> G["Consolidação e Deduplicação<br/>Parquet em data/processed/"]
    G --> H["Atualização de Estado<br/>data/state/"]