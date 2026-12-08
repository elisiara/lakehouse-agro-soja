# lakehouse-agro-soja
Pipeline Lakehouse no Databricks (Bronze, Silver e Gold) cruzando dados públicos do IBGE SIDRA e BCB SGS para análise de sazonalidade, custo de oportunidade e comercialização da soja no Brasil.
# lakehouse-agro-soja

Pipeline Lakehouse no Databricks (Bronze, Silver e Gold) cruzando dados públicos do IBGE SIDRA PAM e BCB SGS para análise de comercialização da soja no Brasil.

## API e pergunta

- **IBGE SIDRA PAM**: produção, área colhida e rendimento médio de soja por UF e ano.
- **BCB SGS**: séries Selic (11), CDI (12) e PTAX venda (10813).
- **Pergunta principal**: em quais safras e estados o ganho financeiro ou cambial de postergar a venda supera o custo acumulado dos juros, considerando o calendário regional de colheita?

## Arquitetura

```text
API IBGE / BCB
  -> landing_ibge ou landing_bcb (arquivo cru, caminho determinístico)
  -> bronze (Auto Loader + checkpoint separado por fonte)
  -> silver (contrato explícito + data quality + MERGE por chave)
  -> gold (KPIs de receita por hectare e sazonalidade)
```

- Catálogo: `agro-soja`
- Schemas: `bronze`, `silver`, `gold`
- Volumes: `landing_ibge`, `landing_bcb`, `checkpoints`
- Notebooks:
  - `01_bronze_ingestao.py`: extração parametrizada e carga Bronze
  - `02_silver.py`: contrato, data quality e MERGE
  - `03_gold.py`: dimensão de colheita e tabelas Gold

## Grão e chave

- IBGE Silver: uma linha por UF e ano (chave `codigo_uf + ano_safra`).
- BCB Silver: uma linha por série e data (chave `series_id + data_referencia`).
- Bronze: uma linha por registro JSON da resposta da API, acrescida apenas de `_ingested_at` e `_source_file`.
- O SIDRA envia uma linha de rótulos de coluna junto aos dados; a Bronze preserva essa resposta e a Silver exclui linhas cujo código de UF, variável ou ano não seja numérico, registrando a contagem fora do escopo.
- Na PAM, os marcadores `-` e `--` são convertidos para zero; outros valores não numéricos (por exemplo, `..`) são convertidos com `try_cast` para `NULL`, contados e excluídos da Silver quando deixam uma métrica obrigatória ausente na UF-safra.

## Idempotência e versão

O Auto Loader usa um checkpoint distinto para IBGE e BCB. Arquivos landing têm nomes determinísticos por ano/mês (IBGE usa mês 01 como fatia anual). Os filtros de ano e produto da API SIDRA fazem parte do caminho da URL; a Silver também confere o ano do conteúdo com a partição da landing. O checkpoint IBGE `ibge_pam_sidra_pathfix` permite reler os arquivos corrigidos, sem apagar a Bronze anterior. Os MERGE da Silver comparam `_source_version`; uma segunda execução não deve atualizar linhas iguais. A Bronze pode registrar 0 linhas novas na segunda execução.

## Data quality Silver

Cada execução informa quantas linhas violam:

1. chave nula;
2. chave repetida;
3. valor fora de intervalo plausível;
4. data/ano no futuro.

Chaves nulas, datas futuras e valores fora dos intervalos são excluídos da Silver. Chaves duplicadas são registradas e deduplicadas por chave antes do MERGE. Falhas estruturais que impedem a transformação devem fazer o Job falhar.

## Conferências

- Landing: número de registros da resposta comparado com o que foi gravado.
- Silver: número de chaves distintas contra Bronze.
- Gold: soma de valor da produção conferida contra a Silver.
- Idempotência: segunda execução do Auto Loader com 0 linhas novas.

## Bundle

`databricks.yml` define o bundle e o Job `lakehouse-agro-soja-pipeline`, com dependências Bronze -> Silver -> Gold e parâmetros por task.
