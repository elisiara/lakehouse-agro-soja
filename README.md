# lakehouse-agro-soja

Pipeline Lakehouse no Databricks (**Landing → Bronze → Silver → Gold**) implementado com **Databricks Asset Bundles (DAB)**, **Auto Loader** e **Delta Lake** para cruzar dados públicos da produção agrícola de soja (**IBGE SIDRA / PAM**) com séries macroeconômicas (**Banco Central do Brasil / SGS**).

---

## 1. Perguntas de Negócio, Resultados e APIs

### Pergunta de negócio 1 — custo de oportunidade da retenção
> **Em quais safras e estados brasileiros o ganho financeiro ou cambial de postergar a venda da soja supera o custo de oportunidade dos juros (Selic/CDI), considerando o calendário regional de colheita?**

Para responder a essa pergunta, o pipeline combina produtividade e valor bruto da produção agrícola por Unidade da Federação (UF) e ano-safra com a taxa de câmbio (PTAX) e o custo do dinheiro (Selic e CDI) durante o mês de pico e a janela regular de colheita de cada região.

O indicador de retenção usa a PTAX como **proxy cambial**, mantendo constante o preço de referência em USD/t derivado do valor anual da PAM. Ele compara a variação cambial do mês de avaliação contra o mês de pico com a composição das taxas diárias Selic e CDI desde o fim do mês de pico. Não representa uma cotação mensal observada da soja nem inclui armazenagem, seguro, quebra, frete ou basis.

**Resposta calculada para 2016–2025:** foram avaliadas **392 janelas UF/safra/mês** após o pico de colheita com dados comparáveis. Em **172 (43,9%)**, o saldo estimado foi positivo contra Selic e CDI simultaneamente. A postergação não superou os juros na maioria das janelas e o resultado deve ser interpretado como proxy macroeconômica, não como recomendação comercial.

| Faixa de janelas positivas contra Selic e CDI | UFs | Janelas positivas / comparáveis | Percentual |
| :--- | :--- | :---: | :---: |
| Maior proporção | AP | 10 / 20 | 50,0% |
| Grupo intermediário | AC, BA, DF, GO, MA, MG, MS, MT, PA, PI, PR, RO, RR, RS, SC, SP, TO | 9 / 20 cada | 45,0% |
| Abaixo da média | AM | 5 / 14 | 35,7% |
| Menor proporção | ES | 2 / 8 | 25,0% |
| Menor proporção | RJ | 2 / 10 | 20,0% |

`kpi_janela_colheita_uf_ano_mes` compara a PTAX média mensal com a média anual do mesmo ano-safra, reduzindo o viés da tendência nominal do câmbio. As séries SGS 11 (Selic) e 12 (CDI) já são observações diárias expressas em porcentagem; seus fatores mensais são compostos diretamente como `EXP(SUM(LN(1 + taxa/100))) - 1`. `kpi_sazonalidade_regional` resume essas observações por região e mês, considerando somente meses abrangidos pelos calendários das UFs. O score combina igualmente o percentil histórico de câmbio (maior é melhor) e a média dos percentis inversos de Selic/CDI (menores custos são melhores). É uma comparação macroeconômica, não um preço realizado da soja, e não distribui a produção anual da PAM entre meses.

### Pergunta de negócio 2 — sazonalidade macro e janelas por região
> **Considerando o calendário de colheita de cada UF, quais meses apresentam historicamente condições mais favoráveis (câmbio mais alto e menor pressão de custo financeiro) e quais apresentam maior desvantagem para vender?**

**Resposta calculada para 2016–2025:** março foi a janela de menor score em todas as regiões que o incluem. Abril ficou entre os melhores em quatro regiões; no Norte, setembro foi o melhor mês, seguido de outubro. Nordeste e Sul tiveram empate entre abril e junho. A classificação é **relativa aos meses cobertos pela janela de colheita da própria região**; “mais favorável” não significa necessariamente PTAX acima da média anual.

| Região | Meses da janela coberta | Melhor mês (score; PTAX vs. média anual; Selic/CDI efetivas mensais) | Maior desvantagem (score; PTAX vs. média anual; Selic/CDI efetivas mensais) |
| :--- | :--- | :--- | :--- |
| Centro-Oeste | jan–mai | Abril (0,750; −0,984%; 0,7068% / 0,7064%) | Março (0,250; −1,342%; 0,7652% / 0,7648%) |
| Nordeste | fev–jun | Abril e junho (empate; 0,625). Abr.: −0,984%; 0,7068% / 0,7064%. Jun.: −0,933%; 0,7451% / 0,7448%. | Março (0,250; −1,342%; 0,7652% / 0,7648%) |
| Norte | jan–out | Setembro (0,833; +1,035%; 0,7379% / 0,7376%). Outubro também ficou bem posicionado (0,778). | Março (0,222; −1,342%; 0,7652% / 0,7648%) |
| Sudeste | fev–mai | Abril (0,667; −0,984%; 0,7068% / 0,7064%) | Março (0,333; −1,342%; 0,7652% / 0,7648%) |
| Sul | fev–jun | Abril e junho (empate; 0,625). Abr.: −0,984%; 0,7068% / 0,7064%. Jun.: −0,933%; 0,7451% / 0,7448%. | Março (0,250; −1,342%; 0,7652% / 0,7648%) |

O score varia de 0 a 1 e combina igualmente o percentil da PTAX relativa (maior é melhor) e a média dos percentis inversos das taxas efetivas Selic/CDI (menores custos são melhores). As 10 safras tiveram dados macro completos para os meses listados. Os números acima foram recalculados a partir das APIs públicas do IBGE/BCB aplicando o calendário e as regras do projeto; a execução no workspace Databricks ainda precisa ser feita para confirmar as tabelas Gold no ambiente.

### APIs escolhidas

| Fonte | API / Endpoint | Escopo e parâmetros | Granularidade na origem |
| :--- | :--- | :--- | :--- |
| **IBGE SIDRA (PAM)** | `https://apisidra.ibge.gov.br/values/t/1612/n3/all/v/214,215,216,112/p/{ano}/c81/2713` | Tabela **1612** (Lavouras Temporárias), `n3/all` (todas as UFs), `c81/2713` (Soja em grão), anos `2016` a `2025` (10 anos, intervalo inclusivo), variáveis:<br>• `214`: Quantidade produzida (t)<br>• `215`: Valor da produção (mil R$)<br>• `216`: Área colhida (ha)<br>• `112`: Rendimento médio (kg/ha) | 1 registro JSON por `(UF, variável, ano)` + 1 registro inicial de cabeçalho |
| **BCB SGS** | `https://api.bcb.gov.br/dados/serie/bcdata.sgs.{series_id}/dados` | Séries diárias em fatias mensais (anos `2016` a `2025`, 10 anos, intervalo inclusivo; meses `1` a `12`, `formato=json`):<br>• `11`: Taxa **Selic**<br>• `12`: Taxa **CDI**<br>• `10813`: **PTAX venda** | 1 registro JSON por `(series_id, data)` |

---

## 2. Arquitetura e Desenho das Camadas

### Fluxo de dados e infraestrutura (Unity Catalog)

- **Catálogo**: `` `agro-soja` ``
- **Schemas**: `bronze`, `silver`, `gold`
- **Volumes (Bronze)**: `landing_ibge`, `landing_bcb`, `checkpoints`

```text
APIs Públicas (IBGE SIDRA & BCB SGS)
  │
  ▼  [01_bronze_ingestao.py] Extração HTTP com retry/backoff + caminho determinístico
Volumes Landing (JSON bruto)
  ├── /Volumes/agro-soja/bronze/landing_ibge/ibge_pam/ano={ano}/mes=01.json
  └── /Volumes/agro-soja/bronze/landing_bcb/bcb_sgs/series_id={id}/ano={ano}/mes={mm}.json
  │
  ▼  Auto Loader (cloudFiles, availableNow=True, checkpoint separado por fonte)
Camada Bronze (Delta, append-only com metadados de rastreabilidade)
  ├── `agro-soja`.bronze.ibge_pam_soja_raw
  └── `agro-soja`.bronze.bcb_sgs_raw
  │
  ▼  [02_silver.py] Escopo, tipagem, Data Quality, deduplicação e MERGE por chave + versão
Camada Silver (Delta, contrato explícito e histórico versionado)
  ├── `agro-soja`.silver.ibge_pam_soja
  └── `agro-soja`.silver.bcb_sgs
  │
  ▼  [03_gold.py] Dimensão auxiliar de colheita + agregações e KPIs analíticos
Camada Gold (Delta, pronta para consumo analítico / BI)
  ├── `agro-soja`.gold.dim_calendario_colheita_soja
  ├── `agro-soja`.gold.kpi_receita_por_hectare_safra
  ├── `agro-soja`.gold.kpi_custo_oportunidade_retencao
  ├── `agro-soja`.gold.kpi_janela_colheita_uf_ano_mes
  └── `agro-soja`.gold.kpi_sazonalidade_regional
```

### Orquestração no Databricks (`databricks.yml`)

O bundle define o Job **`lakehouse-agro-soja-pipeline`** com 5 tasks interdependentes:

```text
bronze_ibge ──▶ silver_ibge ──┐
                              ├──▶ gold
bronze_bcb  ──▶ silver_bcb  ──┘
```

| Task | Notebook | Parâmetros principais |
| :--- | :--- | :--- |
| `bronze_ibge` | `notebooks/01_bronze_ingestao.py` | `fonte=ibge`, `ano_inicio=2016`, `ano_fim=2025`, `extrair=sim` |
| `bronze_bcb` | `notebooks/01_bronze_ingestao.py` | `fonte=bcb`, `ano_inicio=2016`, `ano_fim=2025`, `mes_inicio=1`, `mes_fim=12`, `extrair=sim` |
| `silver_ibge` | `notebooks/02_silver.py` | `fonte=ibge` |
| `silver_bcb` | `notebooks/02_silver.py` | `fonte=bcb` |
| `gold` | `notebooks/03_gold.py` | — |

---

## 3. Decisões de Modelagem: Grão, Chave, Versão e Escopo

| Camada / Tabela | Grão | Chave Lógica | Versão / Rastreabilidade | Decisões de Escopo e Limpeza |
| :--- | :--- | :--- | :--- | :--- |
| **Bronze IBGE**<br>`ibge_pam_soja_raw` | 1 linha por item do array JSON da API SIDRA | N/A (append bruto) | `_ingested_at`, `_source_file` (`_metadata.file_path`) | Preserva fielmente a resposta da API, **incluindo** a linha inicial de rótulos de colunas enviada pelo SIDRA. |
| **Bronze BCB**<br>`bcb_sgs_raw` | 1 linha por registro diário JSON do SGS | N/A (append bruto) | `_ingested_at`, `_source_file` (`_metadata.file_path`) | Preserva todos os campos brutos particionados por `series_id,ano,mes`. |
| **Silver IBGE**<br>`ibge_pam_soja` | **1 linha por UF e ano-safra** (métricas pivotadas em colunas) | `(codigo_uf, ano_safra)` | `_source_version`: `SHA-256` de `codigo_uf \| ano_safra \| quantidade_ton \| valor_producao_mil_reais \| area_colhida_ha \| rendimento_kg_ha` | • **Filtro de escopo**: exige `D1C` (`^\d+$`), `D2C` (`^\d+$`), `D3C` (`^\d{4}$`) e `D3C == ano` da partição, descartando o cabeçalho do SIDRA e anos divergentes.<br>• **Marcadores da PAM**: `-` e `--` viram `0`; demais strings passam por `try_cast` com vírgula substituída por ponto (marcadores como `..` viram `NULL`, são contabilizados e removidos se afetarem métricas obrigatórias).<br>• **Enriquecimento**: mapeia `codigo_uf` → `uf_sigla` (27 UFs). |
| **Silver BCB**<br>`bcb_sgs` | **1 linha por série SGS e data** | `(series_id, data_referencia)` | `_source_version`: `SHA-256` de `series_id \| data_referencia \| valor` | Converte `data` (`dd/MM/yyyy` → `DATE`) e `valor` (`DECIMAL(18,6)`), adicionando `serie_nome` (`selic`, `cdi`, `ptax_venda`). |
| **Gold Dimensão**<br>`dim_calendario_colheita_soja` | **1 linha por UF produtora** | `uf` | Tabela auxiliar estática (`INSERT OVERWRITE`) | Cobre **21 UFs** com janela regional de colheita (`mes_inicio_colheita`, `mes_pico_colheita`, `mes_fim_janela_regular`). UFs sem produção regular mapeada não entram no inner join da Gold. |
| **Gold KPI Safra**<br>`kpi_receita_por_hectare_safra` | **1 linha por UF e ano-safra** (dentro das 21 UFs do calendário) | `(codigo_uf, ano_safra)` | Derivada da Silver + Dimensão | Calcula `receita_bruta_r_hA` e `receita_bruta_usd_hA` cruzando o valor da produção por hectare com a média mensal de **PTAX, Selic e CDI no mês de pico da colheita** da respectiva UF. |
| **Gold Retenção**<br>`kpi_custo_oportunidade_retencao` | **1 linha por UF, ano-safra e mês após o pico**, até o fim da janela regular | `(codigo_uf, ano_safra, mes_avaliacao)` | Derivada da Silver + Dimensão + séries diárias do BCB | Compara a valorização cambial da PTAX média mensal (assumindo preço USD/t constante, derivado da PAM anual) com o custo de oportunidade acumulado por composição das taxas diárias Selic e CDI, já expressas em porcentagem ao dia. Expõe ganhos, custos, saldos por tonelada e flags `supera_selic`, `supera_cdi` e `supera_selic_e_cdi`. Taxas ausentes não são tratadas como resultado positivo ou negativo. |
| **Gold Janela de colheita**<br>`kpi_janela_colheita_uf_ano_mes` | **1 linha por UF, ano-safra e mês** na janela regular de colheita | `(codigo_uf, ano_safra, mes)` | Derivada da Silver + Dimensão + séries diárias do BCB | Expõe a PTAX mensal relativa à média anual do ano-safra e as taxas efetivas mensais Selic/CDI, além da cobertura em observações diárias. Selic/CDI são compostas diretamente a partir dos percentuais diários observados no SGS. |
| **Gold Sazonalidade**<br>`kpi_sazonalidade_regional` | **1 linha por região e mês** que pertença ao calendário de colheita | `(regiao, mes)` | Agregação histórica de `kpi_janela_colheita_uf_ano_mes` | Resume a variação relativa da PTAX e os custos efetivos mensais nas safras disponíveis. `score_favorabilidade` combina igualmente o percentil de câmbio (maior é melhor) e a média dos percentis inversos de Selic/CDI (menores custos são melhores); `classificacao_janela` identifica os meses de maior e menor score. A produção anual não é replicada nem atribuída artificialmente aos meses. |

### Convenção de particionamento na Landing
- **IBGE**: o dado da PAM é anual; para manter o layout padronizado por ano/mês na landing, utiliza-se `mes=01.json` como fatia anual determinística (`ano={ano}/mes=01.json`).
- **BCB**: extraído em fatias mensais (`series_id={series_id}/ano={ano}/mes={mes:02d}.json`) para evitar timeouts e permitir reprocessamento granular.

---

## 4. Regras de Data Quality (Silver)

O notebook [02_silver.py](notebooks/02_silver.py) avalia explicitamente 4 categorias de violação antes do `MERGE`, imprime as contagens no log de execução e aplica o tratamento definido abaixo:

### IBGE (`silver_ibge`)
*(Pré-filtro de escopo: linhas de cabeçalho do SIDRA, códigos não numéricos ou ano divergente da partição são descartados antes do pivot e reportados em `Escopo IBGE`.)*

| Regra | Condição verificada no notebook | Ação aplicada | Linhas violadas (última execução) |
| :--- | :--- | :--- | :--- |
| **Chave nula** | `codigo_uf IS NULL OR ano_safra IS NULL` | **Excluída** antes do `MERGE` | `[Preencher com log da task silver_ibge]` |
| **Chave repetida** | Mais de 1 linha com mesmo `(codigo_uf, ano_safra)` | Contabilizada e **deduplicada** via `dropDuplicates(["codigo_uf", "ano_safra"])` | `[Preencher com log da task silver_ibge]` |
| **Valores fora do intervalo plausível** | `quantidade_ton` nulo ou fora de `[0, 1.000.000.000]`; `area_colhida_ha` nulo ou fora de `[0, 100.000.000]`; `rendimento_kg_ha` nulo ou fora de `[0, 12.000]` | **Excluída** antes do `MERGE` (inclui UFs/anos com marcador `..` convertido para `NULL`) | `[Preencher com log da task silver_ibge]` |
| **Ano futuro** | `ano_safra > year(current_date())` | **Excluída** antes do `MERGE` | `[Preencher com log da task silver_ibge]` |

### BCB (`silver_bcb`)

| Regra | Condição verificada no notebook | Ação aplicada | Linhas violadas (última execução) |
| :--- | :--- | :--- | :--- |
| **Chave nula** | `series_id IS NULL OR data_referencia IS NULL` | **Excluída** antes do `MERGE` | `[Preencher com log da task silver_bcb]` |
| **Chave repetida** | Mais de 1 linha com mesmo `(series_id, data_referencia)` | Contabilizada e **deduplicada** via `dropDuplicates(["series_id", "data_referencia"])` | `[Preencher com log da task silver_bcb]` |
| **Valor fora do intervalo plausível** | `valor IS NULL`; para PTAX (`10813`) fora de `[0.01, 100]`; para Selic/CDI (`11`, `12`) fora de `[-1, 100]` | **Excluída** antes do `MERGE` | `[Preencher com log da task silver_bcb]` |
| **Data futura** | `data_referencia > current_date()` | **Excluída** antes do `MERGE` | `[Preencher com log da task silver_bcb]` |

> **Falhas estruturais**: erros de requisição não recuperáveis após 5 tentativas ou falhas de schema/contrato interrompem a task e falham o Job.

---

## 5. Idempotência (Bronze e Silver)

### Como a idempotência é garantida
1. **Landing determinística**: cada fatia grava sempre no mesmo caminho (`ano={ano}/mes=01.json` ou `series_id={id}/ano={ano}/mes={mm}.json`), evitando acúmulo de arquivos duplicados.
2. **Auto Loader com checkpoints dedicados**:
   - IBGE: `/Volumes/agro-soja/bronze/checkpoints/ibge_pam_sidra_pathfix`
   - BCB: `/Volumes/agro-soja/bronze/checkpoints/bcb_sgs`
   - Em uma segunda execução sem arquivos novos/alterados, `carregar_bronze()` registra `idempotencia: linhas_novas=0`.
3. **Silver com `MERGE INTO` condicional por `_source_version`**:
   - O `MERGE` casa pela chave lógica (`codigo_uf + ano_safra` ou `series_id + data_referencia`) e só executa `UPDATE SET *` quando `t._source_version <> s._source_version`.
   - Em uma segunda execução sobre os mesmos dados, nenhuma linha é inserida ou atualizada (`0` linhas mexidas).

### Evidência da segunda execução (Idempotência)
> *Preencher com a saída da 2ª execução no Databricks (`DESCRIBE HISTORY` / métricas do `MERGE`):*

```text
# Bronze (2ª execução)
idempotencia: linhas_novas=0

# Silver (2ª execução — DESCRIBE HISTORY)
operation: MERGE
numTargetRowsInserted: [0]
numTargetRowsUpdated:  [0]
numTargetRowsDeleted:  [0]
```

---

## 6. Conferências entre Camadas

Cada notebook possui uma etapa explícita de reconciliação executada ao final do processamento:

| Conferência | O que é comparado no código | Resultado observado |
| :--- | :--- | :--- |
| **Landing vs API** (`01_bronze_ingestao.py`) | Total de registros retornados por `extrair_ibge()` / `extrair_bcb()` vs soma dos registros lidos dos arquivos JSON na landing (`conferir_landing()`, descontando o cabeçalho no IBGE). | • IBGE: API = `[X]` \| Landing = `[X]`<br>• BCB: API = `[Y]` \| Landing = `[Y]` |
| **Silver vs Bronze** (`02_silver.py`) | Quantidade de chaves distintas válidas após filtro de escopo (`bronze_chaves`) vs contagem de linhas na tabela Silver (`silver_linhas`), considerando as exclusões de DQ. | • IBGE: `bronze_chaves=[X]`, `silver_linhas=[X]`<br>• BCB: `bronze_chaves=[Y]`, `silver_linhas=[Y]` |
| **Gold vs Silver** (`03_gold.py`) | Soma de `valor_producao_mil_reais * 1000` e contagem de linhas em `silver.ibge_pam_soja` vs soma de `receita_bruta_r_hA * area_colhida_ha` e contagem de linhas em `gold.kpi_receita_por_hectare_safra` *(respeitando arredondamento a 2 casas em `receita_bruta_r_hA` e o escopo das 21 UFs do calendário)*. | • Silver valor: `[X]`, linhas=`[N]`<br>• Gold valor: `[Y]`, linhas=`[M]` |

---

## 7. Execução do Job (Todas as Tasks Verdes)

> **Print do Job `lakehouse-agro-soja-pipeline`**:
>
> *Adicione a captura de tela do Databricks Workflows (com as 5 tasks verdes: `bronze_ibge`, `bronze_bcb`, `silver_ibge`, `silver_bcb`, `gold`) em `docs/job-run-sucesso.png` e descomente a linha abaixo:*
>
> `![Execução bem-sucedida do Job lakehouse-agro-soja-pipeline](docs/job-run-sucesso.png)`

---

## 8. Onde Travou e Como Foi Resolvido (Troubleshooting)

Durante a construção e validação do pipeline no Databricks, cinco problemas reais bloquearam execuções intermediárias e foram corrigidos no código (rastreáveis no histórico Git):

1. **Respostas inválidas da API BCB SGS quebravam o parse JSON (`7bfd48c`)**
   - **Onde travou**: task `bronze_bcb` (`01_bronze_ingestao.py`).
   - **Causa**: a função `chamar()` só aplicava *retry* para códigos HTTP `429` e `>= 500`, mas a API do BCB eventualmente retornava resposta HTTP 200 sem JSON válido, falhando em `resposta.json()`.
   - **Solução**: validação de `resposta.json()` dentro do loop de tentativas com *backoff* exponencial (`tentativas=5`, espera `2 ** tentativa`) também para `ValueError`.

2. **Condição `_source_version` dentro do `ON` do `MERGE` na Silver (`7bfd48c`)**
   - **Onde travou**: tasks `silver_ibge` e `silver_bcb` (`02_silver.py`).
   - **Causa**: colocar `AND t._source_version <> s._source_version` na cláusula `ON` fazia linhas idênticas falharem no match e caírem no `WHEN NOT MATCHED THEN INSERT *`, quebrando a idempotência e duplicando registros. Além disso, `coalesce(..., 0)` na DQ mascarava métricas `NULL` como zero.
   - **Solução**: a comparação de versão foi movida para `WHEN MATCHED AND t._source_version <> s._source_version THEN UPDATE SET *`, e a regra `fora_intervalo` passou a rejeitar explicitamente valores `NULL`, com contagem dedicada de chaves duplicadas via `contar_chaves_duplicadas()`.

3. **Linha de cabeçalho da API SIDRA quebrando o cast na Silver (`cf0b5f4`)**
   - **Onde travou**: task `silver_ibge` (`02_silver.py`).
   - **Causa**: o endpoint JSON do SIDRA devolve o primeiro elemento como linha de rótulos textuais de colunas (ex.: nome da variável/ano em vez de códigos numéricos), causando erro de conversão de tipos na Silver.
   - **Solução**: manter a resposta bruta na Bronze e aplicar filtro prévio na Silver exigindo `D1C`, `D2C` e `D3C` numéricos (`^\d+$` / `^\d{4}$`), registrando o total de linhas fora do escopo.

4. **Marcadores não numéricos da PAM (`-`, `--`, `..`) falhando no cast decimal (`b10c3b0`, `3b0b208`)**
   - **Onde travou**: task `silver_ibge` (`02_silver.py`).
   - **Causa**: a tabela 1612 do IBGE/PAM utiliza marcadores convencionais como `"-"` e `"--"` (zero) e `".."` (não se aplica / dado ausente para UFs sem produção de soja), que não são aceitos por `cast("decimal(18,3)")`.
   - **Solução**: conversão explícita de `"-"` e `"--"` para `0` e uso de `try_cast(regexp_replace(valor_original, ',', '.') AS DECIMAL(18,3))` para o restante, contabilizando os `NULL` resultantes e excluindo na DQ as UFs-safra com métricas obrigatórias ausentes.

5. **Filtro de ano/produto ignorado pelo SIDRA via query string (`b37f490`)**
   - **Onde travou**: extração e validação `bronze_ibge` / `silver_ibge`.
   - **Causa**: a API SIDRA espera parâmetros de período e produto na **estrutura do caminho da URL** (`/p/{ano}/c81/2713`), e não como *query params* (`?p=...&c81=...`). Com isso, o servidor ignorava o filtro de ano.
   - **Solução**: parâmetros movidos para o path da URL, adicionada asserção `anos_retornados != {str(ano)}` na extração, filtro `D3C == ano` na Silver e criação de novo checkpoint (`ibge_pam_sidra_pathfix`) para reprocessar os arquivos corrigidos sem apagar a Bronze anterior.

---

## 9. Como Implantar e Executar

Pré-requisitos: [Databricks CLI](https://docs.databricks.com/dev-tools/cli/index.html) configurado com acesso ao workspace de destino.

```bash
# 1. Validar o Databricks Asset Bundle
databricks bundle validate

# 2. Implantar notebooks e definição do Job no target dev
databricks bundle deploy

# 3. Executar o pipeline completo (Bronze -> Silver -> Gold)
databricks bundle run lakehouse_agro_soja
```
