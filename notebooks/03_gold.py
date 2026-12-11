# Databricks notebook source
# MAGIC %md
# MAGIC # 03_gold
# MAGIC KPIs finais de produção, retenção, sazonalidade macro e comercialização.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Perguntas respondidas pela Gold
# MAGIC
# MAGIC As três perguntas principais do projeto e as tabelas Gold que as respondem:
# MAGIC
# MAGIC - **P1 — Retenção:** Em quais safras e estados brasileiros o ganho financeiro ou cambial de postergar a venda supera o custo de oportunidade da Selic/CDI, considerando o calendário regional de colheita? Gold: `kpi_custo_oportunidade_retencao` calcula as janelas pós-pico e `kpi_receita_por_hectare_safra` fornece o contexto de produção e câmbio.
# MAGIC - **P2 — Sazonalidade macro regional:** Considerando o calendário de colheita de cada UF, quais meses apresentam condições historicamente mais favoráveis de câmbio e custo financeiro? Gold: `kpi_bcb_mensal` resume as séries do BCB; `kpi_janela_colheita_uf_ano_mes` calcula os indicadores por UF/safra/mês; `kpi_sazonalidade_regional` compara os meses por região.
# MAGIC - **P3 — Comercialização CEPEA:** Em quais meses e quadrantes da safra os preços apareceram repetidamente entre os mais altos ou mais baixos, e qual payoff médio foi observado? Gold: `kpi_comercializacao_soja_mensal`, `kpi_janela_comercializacao_soja`, `kpi_payoff_comercializacao_por_safra` e `kpi_payoff_comercializacao_quadrante` respondem por mês, safra e quadrante.
# MAGIC
# MAGIC Todas as tabelas Gold analíticas são materializadas com `CREATE OR REPLACE TABLE` e documentadas com `COMMENT`. As conferências das somas Gold contra Silver estão no notebook `02_silver.py`; depois de atualizar a Gold, execute nele `validar_gold=sim`.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS `agro-soja`;
# MAGIC CREATE SCHEMA IF NOT EXISTS `agro-soja`.gold;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE `agro-soja`.gold.dim_calendario_colheita_soja (
# MAGIC   uf STRING NOT NULL,
# MAGIC   regiao STRING NOT NULL,
# MAGIC   mes_inicio_colheita INT NOT NULL,
# MAGIC   mes_pico_colheita INT NOT NULL,
# MAGIC   mes_fim_janela_regular INT NOT NULL,
# MAGIC   observacao STRING
# MAGIC )
# MAGIC USING DELTA
# MAGIC COMMENT 'Calendário auxiliar de colheita da soja por UF';
# MAGIC
# MAGIC INSERT OVERWRITE `agro-soja`.gold.dim_calendario_colheita_soja VALUES
# MAGIC ('MT','Centro-Oeste',1,2,4,'Início em janeiro, pico em fevereiro'),
# MAGIC ('GO','Centro-Oeste',2,3,5,'Pico concentrado entre fevereiro e março'),
# MAGIC ('MS','Centro-Oeste',1,2,4,'Colheita precoce no sul/centro do estado'),
# MAGIC ('DF','Centro-Oeste',2,3,5,'Janela alinhada ao entorno goiano'),
# MAGIC ('PR','Sul',2,3,5,'Pico frequente em março'),
# MAGIC ('SC','Sul',2,3,5,'Janela similar ao Paraná'),
# MAGIC ('RS','Sul',3,4,6,'Colheita mais tardia, pico em abril'),
# MAGIC ('SP','Sudeste',2,3,5,'Pico entre março e abril'),
# MAGIC ('MG','Sudeste',2,3,5,'Triângulo Mineiro e Noroeste lideram a janela'),
# MAGIC ('RJ','Sudeste',2,3,5,'Volume residual na janela padrão'),
# MAGIC ('ES','Sudeste',2,3,5,'Volume residual na janela padrão'),
# MAGIC ('BA','Nordeste',2,4,6,'Oeste da Bahia avança forte entre março e maio'),
# MAGIC ('MA','Nordeste',3,4,6,'Sul do Maranhão concentra no 2º trimestre'),
# MAGIC ('PI','Nordeste',3,4,6,'Janela alinhada ao MATOPIBA'),
# MAGIC ('TO','Norte',2,3,5,'Transição entre Centro-Oeste e MATOPIBA'),
# MAGIC ('PA','Norte',2,4,6,'Santarém e sudeste paraense com janela própria'),
# MAGIC ('RO','Norte',1,2,4,'Colheita precoce na região Norte'),
# MAGIC ('AC','Norte',2,3,5,'Janela regional de referência'),
# MAGIC ('AM','Norte',2,4,6,'Janela regional de referência'),
# MAGIC ('RR','Norte',6,8,10,'Calendário distinto no 2º semestre'),
# MAGIC ('AP','Norte',5,7,9,'Calendário distinto no 2º semestre');

# COMMAND ----------

import hashlib
import time
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql import types as T

dbutils.widgets.dropdown("rebuild_gold", "nao", ["sim", "nao"])
REBUILD_GOLD = dbutils.widgets.get("rebuild_gold") == "sim"

GOLD_STARTED_AT = datetime.now(timezone.utc)
GOLD_STARTED_MONOTONIC = time.monotonic()
GOLD_CHECKPOINT_TABLE = "`agro-soja`.bronze.ingestion_checkpoints"

silver_versions = {}
for silver_table in (
    "`agro-soja`.silver.ibge_pam_soja",
    "`agro-soja`.silver.bcb_sgs",
    "`agro-soja`.silver.cepea_soja_paranagua",
):
    history = spark.sql(f"DESCRIBE HISTORY {silver_table} LIMIT 1").first()
    silver_versions[silver_table] = int(history["version"])
version_signature = hashlib.sha256(
    repr(sorted(silver_versions.items())).encode("utf-8")
).hexdigest()

previous_gold = (
    spark.table(GOLD_CHECKPOINT_TABLE)
    .filter(
        (F.col("source_id") == "gold")
        & (F.col("period_key") == "refresh")
    )
    .first()
)
bcb_gold_exists = spark.catalog.tableExists(
    "`agro-soja`.gold.kpi_bcb_mensal"
)
if (
    previous_gold
    and previous_gold.status == "success"
    and previous_gold.file_hash == version_signature
    and bcb_gold_exists
    and not REBUILD_GOLD
):
    print(
        "Gold sem alterações nas versões Silver; reconstrução evitada. "
        f"versões={silver_versions}"
    )
    dbutils.notebook.exit("Gold atualizado; nenhuma mudança Silver.")

print(f"Gold será recalculada para versões Silver: {silver_versions}")

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE `agro-soja`.gold.kpi_bcb_mensal
COMMENT 'Somas, contagens e estatísticas mensais das séries diárias Selic, CDI e PTAX do BCB'
AS
SELECT
  series_id,
  serie_nome,
  YEAR(data_referencia) AS ano,
  MONTH(data_referencia) AS mes,
  SUM(valor) AS soma_valores_diarios,
  COUNT(valor) AS observacoes,
  AVG(valor) AS valor_medio,
  MIN(valor) AS valor_minimo,
  MAX(valor) AS valor_maximo
FROM `agro-soja`.silver.bcb_sgs
WHERE series_id IN ('11', '12', '10813')
GROUP BY series_id, serie_nome, YEAR(data_referencia), MONTH(data_referencia)
""")

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE `agro-soja`.gold.kpi_receita_por_hectare_safra
COMMENT 'Receita bruta por hectare por UF e safra, cruzada com macro do pico da colheita'
AS
WITH macro AS (
  SELECT
    data_referencia,
    MAX(CASE WHEN series_id='10813' THEN valor END) AS ptax,
    MAX(CASE WHEN series_id='11' THEN valor END) AS selic,
    MAX(CASE WHEN series_id='12' THEN valor END) AS cdi
  FROM `agro-soja`.silver.bcb_sgs
  GROUP BY data_referencia
),
macro_pico AS (
  SELECT d.uf, i.ano_safra,
         AVG(m.ptax) AS ptax_pico_medio,
         AVG(m.selic) AS selic_pico_medio,
         AVG(m.cdi) AS cdi_pico_medio
  FROM `agro-soja`.gold.dim_calendario_colheita_soja d
  JOIN `agro-soja`.silver.ibge_pam_soja i
    ON i.uf_sigla=d.uf
  JOIN macro m
    ON m.data_referencia BETWEEN
       make_date(i.ano_safra, d.mes_pico_colheita, 1)
       AND last_day(make_date(i.ano_safra, d.mes_pico_colheita, 1))
  GROUP BY d.uf, i.ano_safra
)
SELECT
  i.codigo_uf,
  i.uf,
  i.uf_sigla,
  i.ano_safra,
  d.regiao,
  i.quantidade_ton,
  i.area_colhida_ha,
  i.rendimento_kg_ha,
  i.valor_producao_mil_reais,
  ROUND(i.valor_producao_mil_reais * 1000 / NULLIF(i.area_colhida_ha,0), 2) AS receita_bruta_r_hA,
  m.ptax_pico_medio,
  ROUND((i.valor_producao_mil_reais * 1000 / NULLIF(i.area_colhida_ha,0)) / NULLIF(m.ptax_pico_medio,0), 2) AS receita_bruta_usd_hA,
  m.selic_pico_medio,
  m.cdi_pico_medio
FROM `agro-soja`.silver.ibge_pam_soja i
JOIN `agro-soja`.gold.dim_calendario_colheita_soja d ON d.uf=i.uf_sigla
LEFT JOIN macro_pico m ON m.uf=i.uf_sigla AND m.ano_safra=i.ano_safra
""")

spark.sql("""
CREATE OR REPLACE TABLE `agro-soja`.gold.kpi_custo_oportunidade_retencao
COMMENT 'Proxy cambial mensal da retenção pós-pico comparado aos juros diários acumulados'
AS
WITH macro_dia AS (
  SELECT
    data_referencia,
    MAX(CASE WHEN series_id='10813' THEN CAST(valor AS DOUBLE) END) AS ptax,
    MAX(CASE WHEN series_id='11' THEN CAST(valor AS DOUBLE) END) AS selic,
    MAX(CASE WHEN series_id='12' THEN CAST(valor AS DOUBLE) END) AS cdi
  FROM `agro-soja`.silver.bcb_sgs
  WHERE series_id IN ('10813','11','12')
  GROUP BY data_referencia
),
macro_mensal AS (
  SELECT
    year(data_referencia) AS ano,
    month(data_referencia) AS mes,
    AVG(ptax) AS ptax_medio,
    COUNT(ptax) AS dias_ptax
  FROM macro_dia
  GROUP BY year(data_referencia), month(data_referencia)
),
referencia AS (
  SELECT
    i.codigo_uf,
    i.uf,
    i.uf_sigla,
    i.ano_safra,
    d.regiao,
    d.mes_pico_colheita,
    d.mes_fim_janela_regular,
    CAST(
      i.valor_producao_mil_reais * 1000 / NULLIF(i.quantidade_ton, 0)
      AS DOUBLE
    ) AS preco_referencia_brl_ton
  FROM `agro-soja`.silver.ibge_pam_soja i
  JOIN `agro-soja`.gold.dim_calendario_colheita_soja d
    ON d.uf=i.uf_sigla
  WHERE i.quantidade_ton > 0
    AND i.valor_producao_mil_reais > 0
),
candidatos AS (
  SELECT
    r.codigo_uf,
    r.uf,
    r.uf_sigla,
    r.ano_safra,
    r.regiao,
    r.mes_pico_colheita,
    r.preco_referencia_brl_ton,
    pico.ptax_medio AS ptax_pico_medio,
    pico.dias_ptax AS dias_ptax_pico,
    meses.mes
  FROM referencia r
  JOIN macro_mensal pico
    ON pico.ano=r.ano_safra
   AND pico.mes=r.mes_pico_colheita
  LATERAL VIEW explode(
    sequence(r.mes_pico_colheita + 1, r.mes_fim_janela_regular)
  ) meses AS mes
),
avaliacoes AS (
  SELECT
    c.*,
    atual.ptax_medio AS ptax_mes_medio,
    atual.dias_ptax AS dias_ptax_mes
  FROM candidatos c
  JOIN macro_mensal atual
    ON atual.ano=c.ano_safra
   AND atual.mes=c.mes
),
custos AS (
  SELECT
    a.codigo_uf,
    a.ano_safra,
    a.mes,
    COUNT(d.data_referencia) AS dias_bcb_acumulados,
    COUNT(d.selic) AS dias_selic_acumulados,
    COUNT(d.cdi) AS dias_cdi_acumulados,
    CASE
      WHEN COUNT(d.data_referencia)=COUNT(d.selic)
      THEN EXP(SUM(LN(1 + d.selic / 100))) - 1
    END AS fator_selic_acumulado,
    CASE
      WHEN COUNT(d.data_referencia)=COUNT(d.cdi)
      THEN EXP(SUM(LN(1 + d.cdi / 100))) - 1
    END AS fator_cdi_acumulado
  FROM avaliacoes a
  LEFT JOIN macro_dia d
    ON d.data_referencia > last_day(
         make_date(a.ano_safra, a.mes_pico_colheita, 1)
       )
   AND d.data_referencia <= last_day(make_date(a.ano_safra, a.mes, 1))
  GROUP BY a.codigo_uf, a.ano_safra, a.mes
)
SELECT
  a.codigo_uf,
  a.uf,
  a.uf_sigla,
  a.regiao,
  a.ano_safra,
  a.mes_pico_colheita,
  a.mes AS mes_avaliacao,
  'PTAX; preco USD constante no nivel de referencia anual da PAM' AS metodo_ganho,
  ROUND(a.preco_referencia_brl_ton, 2) AS preco_referencia_brl_ton,
  ROUND(a.preco_referencia_brl_ton / NULLIF(a.ptax_pico_medio, 0), 2)
    AS preco_referencia_usd_ton,
  ROUND(a.ptax_pico_medio, 6) AS ptax_pico_medio,
  ROUND(a.ptax_mes_medio, 6) AS ptax_mes_medio,
  ROUND(
    100 * (a.ptax_mes_medio / NULLIF(a.ptax_pico_medio, 0) - 1),
    4
  ) AS valorizacao_cambial_pct,
  ROUND(
    a.preco_referencia_brl_ton
      * (a.ptax_mes_medio / NULLIF(a.ptax_pico_medio, 0) - 1),
    2
  ) AS ganho_cambial_brl_ton,
  ROUND(100 * c.fator_selic_acumulado, 4) AS selic_acumulada_pct,
  ROUND(100 * c.fator_cdi_acumulado, 4) AS cdi_acumulado_pct,
  ROUND(a.preco_referencia_brl_ton * c.fator_selic_acumulado, 2)
    AS custo_selic_brl_ton,
  ROUND(a.preco_referencia_brl_ton * c.fator_cdi_acumulado, 2)
    AS custo_cdi_brl_ton,
  ROUND(
    a.preco_referencia_brl_ton
      * (a.ptax_mes_medio / NULLIF(a.ptax_pico_medio, 0) - 1)
      - a.preco_referencia_brl_ton * c.fator_selic_acumulado,
    2
  ) AS saldo_selic_brl_ton,
  ROUND(
    a.preco_referencia_brl_ton
      * (a.ptax_mes_medio / NULLIF(a.ptax_pico_medio, 0) - 1)
      - a.preco_referencia_brl_ton * c.fator_cdi_acumulado,
    2
  ) AS saldo_cdi_brl_ton,
  CASE
    WHEN c.fator_selic_acumulado IS NOT NULL
      AND a.ptax_mes_medio IS NOT NULL
    THEN a.ptax_mes_medio / NULLIF(a.ptax_pico_medio, 0) - 1
         > c.fator_selic_acumulado
  END AS supera_selic,
  CASE
    WHEN c.fator_cdi_acumulado IS NOT NULL
      AND a.ptax_mes_medio IS NOT NULL
    THEN a.ptax_mes_medio / NULLIF(a.ptax_pico_medio, 0) - 1
         > c.fator_cdi_acumulado
  END AS supera_cdi,
  CASE
    WHEN c.fator_selic_acumulado IS NOT NULL
      AND c.fator_cdi_acumulado IS NOT NULL
      AND a.ptax_mes_medio IS NOT NULL
    THEN a.ptax_mes_medio / NULLIF(a.ptax_pico_medio, 0) - 1
           > c.fator_selic_acumulado
     AND a.ptax_mes_medio / NULLIF(a.ptax_pico_medio, 0) - 1
           > c.fator_cdi_acumulado
  END AS supera_selic_e_cdi,
  c.dias_bcb_acumulados,
  c.dias_selic_acumulados,
  c.dias_cdi_acumulados,
  a.dias_ptax_pico,
  a.dias_ptax_mes
FROM avaliacoes a
JOIN custos c
  ON c.codigo_uf=a.codigo_uf
 AND c.ano_safra=a.ano_safra
 AND c.mes=a.mes
""")

spark.sql("""
CREATE OR REPLACE TABLE `agro-soja`.gold.kpi_janela_colheita_uf_ano_mes
COMMENT 'Sazonalidade macro por UF, ano e mês da janela regular de colheita'
AS
WITH macro_dia AS (
  SELECT
    data_referencia,
    MAX(CASE WHEN series_id='10813' THEN CAST(valor AS DOUBLE) END) AS ptax,
    MAX(CASE WHEN series_id='11' THEN CAST(valor AS DOUBLE) END) AS selic,
    MAX(CASE WHEN series_id='12' THEN CAST(valor AS DOUBLE) END) AS cdi
  FROM `agro-soja`.silver.bcb_sgs
  WHERE series_id IN ('10813','11','12')
  GROUP BY data_referencia
),
macro_mensal AS (
  SELECT
    year(data_referencia) AS ano,
    month(data_referencia) AS mes,
    AVG(ptax) AS ptax_medio_mensal,
    COUNT(ptax) AS dias_ptax_observados,
    COUNT(selic) AS dias_selic_observados,
    COUNT(cdi) AS dias_cdi_observados,
    CASE
      WHEN COUNT(selic)=COUNT(*)
      THEN 100 * (EXP(SUM(LN(1 + selic / 100))) - 1)
    END AS selic_efetiva_mensal_pct,
    CASE
      WHEN COUNT(cdi)=COUNT(*)
      THEN 100 * (EXP(SUM(LN(1 + cdi / 100))) - 1)
    END AS cdi_efetiva_mensal_pct
  FROM macro_dia
  GROUP BY year(data_referencia), month(data_referencia)
),
macro_anual AS (
  SELECT
    year(data_referencia) AS ano,
    AVG(ptax) AS ptax_medio_anual
  FROM macro_dia
  GROUP BY year(data_referencia)
),
janelas AS (
  SELECT
    i.codigo_uf,
    i.uf,
    i.uf_sigla,
    i.ano_safra,
    d.regiao,
    d.mes_inicio_colheita,
    d.mes_pico_colheita,
    d.mes_fim_janela_regular,
    meses.mes
  FROM `agro-soja`.silver.ibge_pam_soja i
  JOIN `agro-soja`.gold.dim_calendario_colheita_soja d
    ON d.uf=i.uf_sigla
  LATERAL VIEW explode(
    sequence(d.mes_inicio_colheita, d.mes_fim_janela_regular)
  ) meses AS mes
)
SELECT
  j.codigo_uf,
  j.uf,
  j.uf_sigla,
  j.regiao,
  j.ano_safra,
  j.mes,
  CASE j.mes
    WHEN 1 THEN 'janeiro'
    WHEN 2 THEN 'fevereiro'
    WHEN 3 THEN 'março'
    WHEN 4 THEN 'abril'
    WHEN 5 THEN 'maio'
    WHEN 6 THEN 'junho'
    WHEN 7 THEN 'julho'
    WHEN 8 THEN 'agosto'
    WHEN 9 THEN 'setembro'
    WHEN 10 THEN 'outubro'
    WHEN 11 THEN 'novembro'
    WHEN 12 THEN 'dezembro'
  END AS nome_mes,
  j.mes_inicio_colheita,
  j.mes_pico_colheita,
  j.mes_fim_janela_regular,
  ROUND(m.ptax_medio_mensal, 6) AS ptax_medio_mensal,
  ROUND(a.ptax_medio_anual, 6) AS ptax_medio_anual,
  ROUND(
    100 * (m.ptax_medio_mensal / NULLIF(a.ptax_medio_anual, 0) - 1),
    4
  ) AS ptax_vs_media_anual_pct,
  ROUND(m.selic_efetiva_mensal_pct, 6) AS selic_efetiva_mensal_pct,
  ROUND(m.cdi_efetiva_mensal_pct, 6) AS cdi_efetiva_mensal_pct,
  m.dias_ptax_observados,
  m.dias_selic_observados,
  m.dias_cdi_observados,
  CASE
    WHEN m.ptax_medio_mensal IS NULL
      OR a.ptax_medio_anual IS NULL
      OR m.selic_efetiva_mensal_pct IS NULL
      OR m.cdi_efetiva_mensal_pct IS NULL
    THEN 'dados macro incompletos'
    ELSE 'dados macro completos'
  END AS status_dados_macro
FROM janelas j
LEFT JOIN macro_mensal m
  ON m.ano=j.ano_safra
 AND m.mes=j.mes
LEFT JOIN macro_anual a
  ON a.ano=j.ano_safra
""")

spark.sql("""
CREATE OR REPLACE TABLE `agro-soja`.gold.kpi_sazonalidade_regional
COMMENT 'Resumo histórico das condições macro nas janelas de colheita por região e mês'
AS
WITH observacoes_regionais AS (
  SELECT DISTINCT
    regiao,
    ano_safra,
    mes,
    ptax_vs_media_anual_pct,
    selic_efetiva_mensal_pct,
    cdi_efetiva_mensal_pct
  FROM `agro-soja`.gold.kpi_janela_colheita_uf_ano_mes
),
historico AS (
  SELECT
    regiao,
    mes,
    COUNT(DISTINCT ano_safra) AS anos_da_janela,
    COUNT(DISTINCT CASE
      WHEN ptax_vs_media_anual_pct IS NOT NULL
       AND selic_efetiva_mensal_pct IS NOT NULL
       AND cdi_efetiva_mensal_pct IS NOT NULL
      THEN ano_safra
    END) AS anos_com_dados_macro,
    MIN(ano_safra) AS primeiro_ano_safra,
    MAX(ano_safra) AS ultimo_ano_safra,
    AVG(ptax_vs_media_anual_pct) AS ptax_vs_media_anual_pct_medio,
    AVG(selic_efetiva_mensal_pct) AS selic_efetiva_mensal_pct_media,
    AVG(cdi_efetiva_mensal_pct) AS cdi_efetiva_mensal_pct_media
  FROM observacoes_regionais
  GROUP BY regiao, mes
),
rankings AS (
  SELECT
    regiao,
    mes,
    PERCENT_RANK() OVER (
      PARTITION BY regiao ORDER BY ptax_vs_media_anual_pct_medio
    ) AS score_cambio,
    PERCENT_RANK() OVER (
      PARTITION BY regiao ORDER BY selic_efetiva_mensal_pct_media
    ) AS score_custo_selic,
    PERCENT_RANK() OVER (
      PARTITION BY regiao ORDER BY cdi_efetiva_mensal_pct_media
    ) AS score_custo_cdi
  FROM historico
  WHERE ptax_vs_media_anual_pct_medio IS NOT NULL
    AND selic_efetiva_mensal_pct_media IS NOT NULL
    AND cdi_efetiva_mensal_pct_media IS NOT NULL
),
pontuacoes AS (
  SELECT
    h.*,
    CASE
      WHEN r.score_cambio IS NOT NULL
       AND r.score_custo_selic IS NOT NULL
       AND r.score_custo_cdi IS NOT NULL
      THEN (
        r.score_cambio
        + ((1 - r.score_custo_selic) + (1 - r.score_custo_cdi)) / 2
      ) / 2
    END AS score_favorabilidade
  FROM historico h
  LEFT JOIN rankings r
    ON r.regiao=h.regiao
   AND r.mes=h.mes
),
classificacao AS (
  SELECT
    *,
    RANK() OVER (
      PARTITION BY regiao
      ORDER BY score_favorabilidade DESC NULLS LAST
    ) AS rank_favorabilidade,
    RANK() OVER (
      PARTITION BY regiao
      ORDER BY score_favorabilidade ASC NULLS LAST
    ) AS rank_desvantagem
  FROM pontuacoes
)
SELECT
  regiao,
  mes,
  CASE mes
    WHEN 1 THEN 'janeiro'
    WHEN 2 THEN 'fevereiro'
    WHEN 3 THEN 'março'
    WHEN 4 THEN 'abril'
    WHEN 5 THEN 'maio'
    WHEN 6 THEN 'junho'
    WHEN 7 THEN 'julho'
    WHEN 8 THEN 'agosto'
    WHEN 9 THEN 'setembro'
    WHEN 10 THEN 'outubro'
    WHEN 11 THEN 'novembro'
    WHEN 12 THEN 'dezembro'
  END AS nome_mes,
  anos_da_janela,
  anos_com_dados_macro,
  primeiro_ano_safra,
  ultimo_ano_safra,
  ROUND(ptax_vs_media_anual_pct_medio, 4) AS ptax_vs_media_anual_pct_medio,
  ROUND(selic_efetiva_mensal_pct_media, 6)
    AS selic_efetiva_mensal_pct_media,
  ROUND(cdi_efetiva_mensal_pct_media, 6)
    AS cdi_efetiva_mensal_pct_media,
  ROUND(score_favorabilidade, 4) AS score_favorabilidade,
  rank_favorabilidade,
  rank_desvantagem,
  CASE
    WHEN score_favorabilidade IS NULL THEN 'sem dados suficientes'
    WHEN rank_favorabilidade = 1 AND rank_desvantagem = 1
      THEN 'sem distinção'
    WHEN rank_favorabilidade = 1 THEN 'mais favorável'
    WHEN rank_desvantagem = 1 THEN 'mais desvantajosa'
    ELSE 'intermediária'
  END AS classificacao_janela
FROM classificacao
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pergunta de negócio 3 — janelas de comercialização da soja
# MAGIC **Em quais meses e quadrantes da safra (março–fevereiro) o preço CEPEA da saca de 60 kg foi historicamente maior ou menor, e qual payoff médio foi observado em cada janela entre as safras 2016–2025?**
# MAGIC A série do CEPEA usada é o indicador CEPEA/ESALQ Paranaguá (ID 92). Cada mês é representado pela média das cotações diárias, e o payoff compara a média mensal do quadrante com a média dos 12 meses da mesma safra. Os resultados são históricos, não previsões nem recomendação de venda.

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE `agro-soja`.gold.kpi_comercializacao_soja_mensal
COMMENT 'Preço mensal CEPEA por safra, meses de maior/menor preço e payoff relativo'
AS
WITH calendario AS (
  SELECT
    safra.ano_safra,
    meses.mes,
    CASE
      WHEN meses.mes BETWEEN 3 AND 6 THEN 'P1'
      WHEN meses.mes BETWEEN 7 AND 10 THEN 'P2'
      WHEN meses.mes BETWEEN 11 AND 12 THEN 'P3'
      ELSE 'P4'
    END AS quadrante,
    CASE meses.mes
      WHEN 1 THEN 'janeiro'
      WHEN 2 THEN 'fevereiro'
      WHEN 3 THEN 'março'
      WHEN 4 THEN 'abril'
      WHEN 5 THEN 'maio'
      WHEN 6 THEN 'junho'
      WHEN 7 THEN 'julho'
      WHEN 8 THEN 'agosto'
      WHEN 9 THEN 'setembro'
      WHEN 10 THEN 'outubro'
      WHEN 11 THEN 'novembro'
      WHEN 12 THEN 'dezembro'
    END AS nome_mes,
    CASE WHEN meses.mes >= 3 THEN meses.mes - 3 ELSE meses.mes + 9 END
      AS ordem_mes_safra
  FROM (SELECT explode(sequence(2016, 2025)) AS ano_safra) safra
  CROSS JOIN (
    SELECT explode(array(3,4,5,6,7,8,9,10,11,12,1,2)) AS mes
  ) meses
),
mensal AS (
  SELECT
    CASE
      WHEN month(data_referencia) >= 3 THEN year(data_referencia)
      ELSE year(data_referencia) - 1
    END AS ano_safra,
    month(data_referencia) AS mes,
    AVG(CAST(valor_brl_saca60kg AS DOUBLE)) AS preco_medio_brl_saca60kg,
    MIN(CAST(valor_brl_saca60kg AS DOUBLE)) AS menor_preco_diario_brl_saca60kg,
    MAX(CAST(valor_brl_saca60kg AS DOUBLE)) AS maior_preco_diario_brl_saca60kg,
    SUM(valor_brl_saca60kg) AS soma_precos_diarios_brl_saca60kg,
    COUNT(*) AS dias_com_cotacao
  FROM `agro-soja`.silver.cepea_soja_paranagua
  WHERE indicador = 'CEPEA/ESALQ - PARANAGUÁ'
    AND data_referencia >= DATE '2016-03-01'
    AND data_referencia < DATE '2026-03-01'
  GROUP BY
    CASE
      WHEN month(data_referencia) >= 3 THEN year(data_referencia)
      ELSE year(data_referencia) - 1
    END,
    month(data_referencia)
),
precos AS (
  SELECT
    c.*,
    m.preco_medio_brl_saca60kg,
    m.menor_preco_diario_brl_saca60kg,
    m.maior_preco_diario_brl_saca60kg,
    m.soma_precos_diarios_brl_saca60kg,
    COALESCE(m.dias_com_cotacao, 0) AS dias_com_cotacao
  FROM calendario c
  LEFT JOIN mensal m
    ON m.ano_safra = c.ano_safra
   AND m.mes = c.mes
),
ranqueados AS (
  SELECT
    *,
    COUNT(preco_medio_brl_saca60kg) OVER (
      PARTITION BY ano_safra
    ) AS meses_com_preco_safra,
    AVG(preco_medio_brl_saca60kg) OVER (
      PARTITION BY ano_safra
    ) AS preco_medio_safra_brl_saca60kg,
    DENSE_RANK() OVER (
      PARTITION BY ano_safra
      ORDER BY preco_medio_brl_saca60kg DESC NULLS LAST
    ) AS rank_maior_preco,
    DENSE_RANK() OVER (
      PARTITION BY ano_safra
      ORDER BY preco_medio_brl_saca60kg ASC NULLS LAST
    ) AS rank_menor_preco
  FROM precos
)
SELECT
  ano_safra,
  mes,
  nome_mes,
  ordem_mes_safra,
  quadrante,
  'CEPEA/ESALQ - PARANAGUÁ' AS indicador_referencia,
  60 AS peso_saca_kg,
  ROUND(preco_medio_brl_saca60kg, 2) AS preco_medio_brl_saca60kg,
  ROUND(menor_preco_diario_brl_saca60kg, 2)
    AS menor_preco_diario_brl_saca60kg,
  ROUND(maior_preco_diario_brl_saca60kg, 2)
    AS maior_preco_diario_brl_saca60kg,
  soma_precos_diarios_brl_saca60kg,
  dias_com_cotacao,
  meses_com_preco_safra,
  meses_com_preco_safra = 12 AS safra_completa,
  ROUND(preco_medio_safra_brl_saca60kg, 2)
    AS preco_medio_safra_brl_saca60kg,
  ROUND(
    100 * (preco_medio_brl_saca60kg
      / NULLIF(preco_medio_safra_brl_saca60kg, 0) - 1),
    2
  ) AS payoff_vs_media_safra_pct,
  CASE
    WHEN dias_com_cotacao = 0 OR meses_com_preco_safra < 12 THEN FALSE
    ELSE rank_maior_preco = 1
  END
    AS mes_entre_maiores_precos_safra,
  CASE
    WHEN dias_com_cotacao = 0 OR meses_com_preco_safra < 12 THEN FALSE
    ELSE rank_menor_preco = 1
  END
    AS mes_entre_menores_precos_safra
FROM ranqueados
""")

spark.sql("""
CREATE OR REPLACE TABLE `agro-soja`.gold.kpi_janela_comercializacao_soja
COMMENT 'Frequência histórica dos meses com maior/menor preço CEPEA por safra'
AS
WITH safras_completas AS (
  SELECT ano_safra
  FROM `agro-soja`.gold.kpi_comercializacao_soja_mensal
  GROUP BY ano_safra
  HAVING COUNT(preco_medio_brl_saca60kg) = 12
),
observacoes AS (
  SELECT m.*
  FROM `agro-soja`.gold.kpi_comercializacao_soja_mensal m
  JOIN safras_completas s USING (ano_safra)
)
SELECT
  mes,
  nome_mes,
  ordem_mes_safra,
  COUNT(DISTINCT ano_safra) AS safras_completas_avaliadas,
  ROUND(AVG(preco_medio_brl_saca60kg), 2)
    AS preco_medio_historico_brl_saca60kg,
  SUM(CASE WHEN mes_entre_maiores_precos_safra THEN 1 ELSE 0 END)
    AS safras_com_mes_entre_maiores_precos,
  ROUND(
    100.0 * SUM(CASE WHEN mes_entre_maiores_precos_safra THEN 1 ELSE 0 END)
      / NULLIF(COUNT(DISTINCT ano_safra), 0),
    2
  ) AS frequencia_mes_entre_maiores_precos_pct,
  SUM(CASE WHEN mes_entre_menores_precos_safra THEN 1 ELSE 0 END)
    AS safras_com_mes_entre_menores_precos,
  ROUND(
    100.0 * SUM(CASE WHEN mes_entre_menores_precos_safra THEN 1 ELSE 0 END)
      / NULLIF(COUNT(DISTINCT ano_safra), 0),
    2
  ) AS frequencia_mes_entre_menores_precos_pct
FROM observacoes
GROUP BY mes, nome_mes, ordem_mes_safra
""")

spark.sql("""
CREATE OR REPLACE TABLE `agro-soja`.gold.kpi_payoff_comercializacao_por_safra
COMMENT 'Payoff por safra e quadrante, relativo à média mensal dos 12 meses'
AS
WITH safras_completas AS (
  SELECT ano_safra
  FROM `agro-soja`.gold.kpi_comercializacao_soja_mensal
  GROUP BY ano_safra
  HAVING COUNT(preco_medio_brl_saca60kg) = 12
)
SELECT
  m.ano_safra,
  m.quadrante,
  CASE m.quadrante
    WHEN 'P1' THEN 'março-junho'
    WHEN 'P2' THEN 'julho-outubro'
    WHEN 'P3' THEN 'novembro-dezembro'
    WHEN 'P4' THEN 'janeiro-fevereiro'
  END AS janela_comercializacao,
  COUNT(*) AS meses_avaliados,
  ROUND(AVG(m.preco_medio_brl_saca60kg), 2)
    AS preco_medio_quadrante_brl_saca60kg,
  ROUND(AVG(m.preco_medio_safra_brl_saca60kg), 2)
    AS preco_medio_safra_brl_saca60kg,
  ROUND(
    100 * (
      AVG(m.preco_medio_brl_saca60kg)
        / NULLIF(AVG(m.preco_medio_safra_brl_saca60kg), 0) - 1
    ),
    2
  ) AS payoff_vs_media_safra_pct,
  MAX(CASE WHEN m.mes_entre_maiores_precos_safra THEN 1 ELSE 0 END)
    AS quadrante_contem_mes_de_maior_preco,
  MAX(CASE WHEN m.mes_entre_menores_precos_safra THEN 1 ELSE 0 END)
    AS quadrante_contem_mes_de_menor_preco
FROM `agro-soja`.gold.kpi_comercializacao_soja_mensal m
JOIN safras_completas s USING (ano_safra)
GROUP BY m.ano_safra, m.quadrante
""")

spark.sql("""
CREATE OR REPLACE TABLE `agro-soja`.gold.kpi_payoff_comercializacao_quadrante
COMMENT 'Payoff médio e frequências de acerto/erro por quadrante nas safras completas'
AS
SELECT
  quadrante,
  janela_comercializacao,
  COUNT(*) AS safras_completas_avaliadas,
  ROUND(AVG(preco_medio_quadrante_brl_saca60kg), 2)
    AS preco_medio_historico_brl_saca60kg,
  ROUND(AVG(payoff_vs_media_safra_pct), 2) AS payoff_medio_pct,
  ROUND(
    100.0 * AVG(CASE WHEN payoff_vs_media_safra_pct > 0 THEN 1.0 ELSE 0.0 END),
    2
  ) AS frequencia_payoff_positivo_pct,
  SUM(quadrante_contem_mes_de_maior_preco)
    AS safras_com_mes_de_maior_preco_no_quadrante,
  ROUND(
    100.0 * AVG(
      CASE WHEN quadrante_contem_mes_de_maior_preco = 1 THEN 1.0 ELSE 0.0 END
    ),
    2
  ) AS probabilidade_historica_acerto_pct,
  SUM(quadrante_contem_mes_de_menor_preco)
    AS safras_com_mes_de_menor_preco_no_quadrante,
  ROUND(
    100.0 * AVG(
      CASE WHEN quadrante_contem_mes_de_menor_preco = 1 THEN 1.0 ELSE 0.0 END
    ),
    2
  ) AS probabilidade_historica_erro_pct
FROM `agro-soja`.gold.kpi_payoff_comercializacao_por_safra
GROUP BY quadrante, janela_comercializacao
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Respostas das perguntas de negócio
# MAGIC As consultas abaixo exibem tabelas prontas para consumo. No menu **Visualization** do Databricks, use:
# MAGIC - P1: gráfico de barras horizontais com `uf_sigla` e `percentual_saldo_positivo_ambos`.
# MAGIC - P1: filtre a tabela de janelas positivas por UF/safra para inspecionar os meses e saldos.
# MAGIC - P2: barras de `score_favorabilidade` por `nome_mes`, filtrando `regiao`; compare os extremos.
# MAGIC - P2: série temporal por UF com `ano_safra`, `ptax_vs_media_anual_pct` e taxas efetivas Selic/CDI.
# MAGIC - P3: matriz de `preco_medio_brl_saca60kg` por safra e mês, colorindo os maiores/menores.
# MAGIC - P3: compare payoff e frequências históricas de acerto/erro entre P1–P4.

# COMMAND ----------

display(spark.table("`agro-soja`.gold.kpi_receita_por_hectare_safra").limit(20))
display(
    spark.table("`agro-soja`.gold.kpi_janela_colheita_uf_ano_mes")
    .orderBy("regiao", "uf_sigla", "ano_safra", "mes")
    .limit(100)
)
display(
    spark.sql("""
        SELECT
          uf_sigla,
          SUM(CASE WHEN supera_selic_e_cdi IS NOT NULL THEN 1 ELSE 0 END)
            AS janelas_avaliadas,
          SUM(CASE WHEN supera_selic_e_cdi THEN 1 ELSE 0 END)
            AS janelas_com_saldo_positivo_ambos,
          ROUND(
            100.0 * SUM(CASE WHEN supera_selic_e_cdi THEN 1 ELSE 0 END)
            / NULLIF(
                SUM(CASE WHEN supera_selic_e_cdi IS NOT NULL THEN 1 ELSE 0 END),
                0
              ),
            2
          ) AS percentual_saldo_positivo_ambos
        FROM `agro-soja`.gold.kpi_custo_oportunidade_retencao
        GROUP BY uf_sigla
        ORDER BY percentual_saldo_positivo_ambos DESC, uf_sigla
    """)
)
display(
    spark.sql("""
        SELECT
          uf_sigla,
          ano_safra,
          mes_avaliacao,
          valorizacao_cambial_pct,
          selic_acumulada_pct,
          cdi_acumulado_pct,
          saldo_selic_brl_ton,
          saldo_cdi_brl_ton
        FROM `agro-soja`.gold.kpi_custo_oportunidade_retencao
        WHERE supera_selic_e_cdi = TRUE
        ORDER BY ano_safra, uf_sigla, mes_avaliacao
    """)
)
display(
    spark.table("`agro-soja`.gold.kpi_sazonalidade_regional")
    .filter("rank_favorabilidade = 1 OR rank_desvantagem = 1")
    .orderBy("regiao", "rank_favorabilidade", "mes")
)
display(
    spark.table("`agro-soja`.gold.kpi_sazonalidade_regional")
    .orderBy("regiao", "rank_favorabilidade", "mes")
)
display(
    spark.table("`agro-soja`.gold.kpi_comercializacao_soja_mensal")
    .orderBy("ano_safra", "ordem_mes_safra")
)
display(
    spark.table("`agro-soja`.gold.kpi_janela_comercializacao_soja")
    .orderBy("ordem_mes_safra")
)
display(
    spark.table("`agro-soja`.gold.kpi_payoff_comercializacao_por_safra")
    .orderBy("ano_safra", "quadrante")
)
display(
    spark.table("`agro-soja`.gold.kpi_payoff_comercializacao_quadrante")
    .orderBy("quadrante")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gráficos das tabelas Gold
# MAGIC Os gráficos usam somente resultados agregados ou dimensões pequenas coletadas no driver, cobrindo o contexto produtivo e cada uma das **3 perguntas de negócio principais**:
# MAGIC 1. **Pergunta 1 (Retenção):** em quais safras e UFs a valorização cambial da PTAX, usada como proxy cambial pós-pico, supera o custo acumulado de Selic e CDI. **Saldo positivo em ambas** indica que o ganho cambial superou simultaneamente Selic e CDI (não mede lucro real nem probabilidade futura).
# MAGIC 2. **Pergunta 2 (Sazonalidade macro regional):** dentro da janela de colheita de cada região, quais meses apresentam historicamente melhor combinação de câmbio (PTAX vs. média anual) e menor custo financeiro mensal (Selic/CDI) — score de 0 a 1 relativo aos meses da própria região.
# MAGIC 3. **Pergunta 3 (Comercialização CEPEA):** quais meses e quadrantes (P1–P4, março–fevereiro) concentraram os maiores e menores preços mensais em R$/saca de 60 kg e qual payoff médio foi observado nas safras 2016–2025.

# COMMAND ----------

import math
import matplotlib.pyplot as plt
from matplotlib.patches import Patch

MESES_ABREVIADOS = [
    "jan", "fev", "mar", "abr", "mai", "jun",
    "jul", "ago", "set", "out", "nov", "dez",
]


def coletar_dados_grafico(dataframe, nome):
    linhas = dataframe.collect()
    if not linhas:
        raise ValueError(f"Sem dados na tabela Gold para gerar o gráfico: {nome}")
    return linhas


def formatar_brl(valor):
    return f"{valor:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")


ultima_safra = spark.sql("""
    SELECT MAX(ano_safra) AS ano_safra
    FROM `agro-soja`.gold.kpi_receita_por_hectare_safra
""").first()["ano_safra"]
if ultima_safra is None:
    raise ValueError("A tabela Gold de receita por hectare não possui safras.")
ultima_safra = int(ultima_safra)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Contexto produtivo — Calendário de colheita e receita por hectare

# COMMAND ----------

calendario_grafico = coletar_dados_grafico(
    spark.table("`agro-soja`.gold.dim_calendario_colheita_soja")
    .orderBy("regiao", "mes_inicio_colheita", "uf"),
    "dim_calendario_colheita_soja",
)

fig, ax = plt.subplots(figsize=(12, 8))
for indice, linha in enumerate(calendario_grafico):
    inicio = int(linha["mes_inicio_colheita"])
    pico = int(linha["mes_pico_colheita"])
    fim = int(linha["mes_fim_janela_regular"])
    ax.barh(
        indice,
        fim - inicio + 1,
        left=inicio - 0.5,
        color="#9ecae1",
        label="Janela regular" if indice == 0 else None,
    )
    ax.scatter(
        pico,
        indice,
        marker="D",
        color="#c0392b",
        zorder=3,
        label="Mês de pico" if indice == 0 else None,
    )

ax.set_yticks(range(len(calendario_grafico)))
ax.set_yticklabels(
    [f"{linha['uf']} · {linha['regiao']}" for linha in calendario_grafico],
)
ax.set_xticks(range(1, 13))
ax.set_xticklabels(MESES_ABREVIADOS)
ax.set_xlim(0.5, 12.5)
ax.set_xlabel("Mês")
ax.set_title("Calendário regular e pico de colheita da soja por UF")
ax.legend()
ax.grid(axis="x", alpha=0.25)
fig.tight_layout()
plt.show()
plt.close(fig)

# COMMAND ----------

receita_grafico = coletar_dados_grafico(
    spark.sql(f"""
        SELECT
          uf_sigla,
          CAST(receita_bruta_r_hA AS DOUBLE) AS receita_bruta_por_ha
        FROM `agro-soja`.gold.kpi_receita_por_hectare_safra
        WHERE ano_safra = {ultima_safra}
        ORDER BY receita_bruta_por_ha DESC
    """),
    f"kpi_receita_por_hectare_safra ({ultima_safra})",
)

fig, ax = plt.subplots(figsize=(10, 8))
barras_receita = ax.barh(
    [linha["uf_sigla"] for linha in receita_grafico],
    [float(linha["receita_bruta_por_ha"]) for linha in receita_grafico],
    color="#4c78a8",
)
ax.invert_yaxis()
valores_receita = [barra.get_width() for barra in barras_receita]
ax.set_xlim(right=max(valores_receita) * 1.18)
ax.set_xlabel("Receita bruta (R$/ha)")
ax.set_ylabel("UF")
ax.set_title(f"Receita bruta por hectare por UF — safra {ultima_safra}")
ax.grid(axis="x", alpha=0.25)
for barra, valor in zip(barras_receita, valores_receita):
    ax.annotate(
        f"R$ {valor:,.0f}".replace(",", "."),
        (barra.get_width(), barra.get_y() + barra.get_height() / 2),
        xytext=(4, 0),
        textcoords="offset points",
        va="center",
        fontsize=7,
    )
fig.tight_layout()
plt.show()
plt.close(fig)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Pergunta de negócio 1 — Custo de oportunidade da retenção (por safra e UF)
# MAGIC No painel de retenção, o topo mostra por safra a média do ganho cambial e a média do maior custo acumulado entre Selic/CDI em cada janela pós-pico; o eixo direito mostra o percentual de janelas que superaram ambas. Embaixo à esquerda, a barra verde mostra a proporção acumulada de janelas positivas por UF (com contagem positiva/avaliada); à direita, o mapa de calor detalha UF × safra (cinza = sem janela comparável).

# COMMAND ----------

retencao_grafico = coletar_dados_grafico(
    spark.sql("""
        SELECT
          uf_sigla,
          SUM(CASE WHEN supera_selic_e_cdi IS NOT NULL THEN 1 ELSE 0 END)
            AS janelas_avaliadas,
          SUM(CASE WHEN supera_selic_e_cdi THEN 1 ELSE 0 END)
            AS janelas_positivas,
          100.0 * SUM(CASE WHEN supera_selic_e_cdi THEN 1 ELSE 0 END)
            / NULLIF(
                SUM(CASE WHEN supera_selic_e_cdi IS NOT NULL THEN 1 ELSE 0 END),
                0
              ) AS percentual_positivo
        FROM `agro-soja`.gold.kpi_custo_oportunidade_retencao
        GROUP BY uf_sigla
        ORDER BY percentual_positivo DESC, uf_sigla
    """),
    "kpi_custo_oportunidade_retencao",
)

retencao_por_safra_grafico = coletar_dados_grafico(
    spark.sql("""
        SELECT
          ano_safra,
          COUNT(*) AS janelas_avaliadas,
          SUM(CASE WHEN supera_selic_e_cdi THEN 1 ELSE 0 END)
            AS janelas_positivas,
          100.0 * SUM(CASE WHEN supera_selic_e_cdi THEN 1 ELSE 0 END)
            / COUNT(*) AS percentual_positivo,
          AVG(valorizacao_cambial_pct) AS ganho_cambial_medio_pct,
          AVG(GREATEST(selic_acumulada_pct, cdi_acumulado_pct))
            AS custo_financeiro_limite_medio_pct
        FROM `agro-soja`.gold.kpi_custo_oportunidade_retencao
        WHERE supera_selic_e_cdi IS NOT NULL
        GROUP BY ano_safra
        ORDER BY ano_safra
    """),
    "kpi_custo_oportunidade_retencao por safra",
)

retencao_uf_safra_grafico = coletar_dados_grafico(
    spark.sql("""
        SELECT
          uf_sigla,
          ano_safra,
          SUM(CASE WHEN supera_selic_e_cdi THEN 1 ELSE 0 END)
            AS janelas_positivas,
          SUM(CASE WHEN supera_selic_e_cdi IS NOT NULL THEN 1 ELSE 0 END)
            AS janelas_avaliadas,
          100.0 * SUM(CASE WHEN supera_selic_e_cdi THEN 1 ELSE 0 END)
            / NULLIF(
                SUM(CASE WHEN supera_selic_e_cdi IS NOT NULL THEN 1 ELSE 0 END),
                0
              ) AS percentual_positivo
        FROM `agro-soja`.gold.kpi_custo_oportunidade_retencao
        GROUP BY uf_sigla, ano_safra
        HAVING SUM(
          CASE WHEN supera_selic_e_cdi IS NOT NULL THEN 1 ELSE 0 END
        ) > 0
        ORDER BY uf_sigla, ano_safra
    """),
    "kpi_custo_oportunidade_retencao por UF e safra",
)

fig = plt.figure(figsize=(18, 13))
grade = fig.add_gridspec(2, 2, height_ratios=(1, 1.35))
eixo_evolucao = fig.add_subplot(grade[0, :])
eixo_uf = fig.add_subplot(grade[1, 0])
eixo_mapa = fig.add_subplot(grade[1, 1])

anos_evolucao = [int(linha["ano_safra"]) for linha in retencao_por_safra_grafico]
ganho_cambial_safra = [
    float(linha["ganho_cambial_medio_pct"])
    for linha in retencao_por_safra_grafico
]
custo_limite_safra = [
    float(linha["custo_financeiro_limite_medio_pct"])
    for linha in retencao_por_safra_grafico
]
eixo_evolucao.plot(
    anos_evolucao,
    ganho_cambial_safra,
    marker="o",
    color="#4c78a8",
    label="Ganho cambial médio (PTAX)",
)
eixo_evolucao.plot(
    anos_evolucao,
    custo_limite_safra,
    marker="D",
    linestyle="--",
    color="#f28e2b",
    label="Maior custo médio entre Selic e CDI",
)
for ano, ganho, custo in zip(anos_evolucao, ganho_cambial_safra, custo_limite_safra):
    eixo_evolucao.annotate(
        f"{ganho:.1f}%",
        (ano, ganho),
        xytext=(0, 7),
        textcoords="offset points",
        ha="center",
        color="#4c78a8",
        fontsize=7,
    )
    eixo_evolucao.annotate(
        f"{custo:.1f}%",
        (ano, custo),
        xytext=(0, -12),
        textcoords="offset points",
        ha="center",
        color="#b56500",
        fontsize=7,
    )
eixo_evolucao.axhline(0, color="black", linewidth=0.8)
eixo_evolucao.set_xticks(anos_evolucao)
eixo_evolucao.set_xlabel("Ano-safra")
eixo_evolucao.set_ylabel("Variação/custo acumulado médio (%)")
eixo_evolucao.set_title("Evolução média das janelas avaliadas por safra")
eixo_evolucao.grid(alpha=0.25)

eixo_frequencia = eixo_evolucao.twinx()
eixo_frequencia.plot(
    anos_evolucao,
    [float(linha["percentual_positivo"]) for linha in retencao_por_safra_grafico],
    marker="D",
    linestyle=":",
    color="#59a14f",
    label="Janelas que superaram Selic e CDI",
)
for ano, linha in zip(anos_evolucao, retencao_por_safra_grafico):
    percentual = float(linha["percentual_positivo"])
    eixo_frequencia.annotate(
        f"{percentual:.0f}%",
        (ano, percentual),
        xytext=(0, 7),
        textcoords="offset points",
        ha="center",
        color="#397a33",
        fontsize=7,
    )
eixo_frequencia.set_ylim(0, 100)
eixo_frequencia.set_ylabel("Janelas favoráveis (%)")
linhas_esquerda, rotulos_esquerda = eixo_evolucao.get_legend_handles_labels()
linhas_direita, rotulos_direita = eixo_frequencia.get_legend_handles_labels()
eixo_evolucao.legend(
    linhas_esquerda + linhas_direita,
    rotulos_esquerda + rotulos_direita,
    loc="upper left",
    ncol=2,
    fontsize=8,
)

ufs_grafico = [linha["uf_sigla"] for linha in retencao_grafico]
percentuais_uf = [
    float(linha["percentual_positivo"]) for linha in retencao_grafico
]
eixo_uf.barh(
    ufs_grafico,
    percentuais_uf,
    color="#59a14f",
    label="Superaram ambas",
)
eixo_uf.barh(
    ufs_grafico,
    [100 - percentual for percentual in percentuais_uf],
    left=percentuais_uf,
    color="#e5e7eb",
    label="Não superaram ambas simultaneamente",
)
eixo_uf.invert_yaxis()
eixo_uf.set_xlim(0, 132)
eixo_uf.set_xticks([0, 20, 40, 60, 80, 100])
eixo_uf.set_xlabel("Proporção das janelas comparáveis (%)")
eixo_uf.set_ylabel("UF")
eixo_uf.set_title("Frequência acumulada por UF (todas as safras)")
eixo_uf.legend(loc="lower right", fontsize=7)
eixo_uf.grid(axis="x", alpha=0.25)
for indice, linha in enumerate(retencao_grafico):
    eixo_uf.text(
        102,
        indice,
        f"{float(linha['percentual_positivo']):.0f}% "
        f"({linha['janelas_positivas']}/{linha['janelas_avaliadas']})",
        va="center",
        fontsize=7,
    )

ufs_mapa = sorted({linha["uf_sigla"] for linha in retencao_uf_safra_grafico})
anos_mapa = sorted({int(linha["ano_safra"]) for linha in retencao_uf_safra_grafico})
percentuais_mapa = {
    (linha["uf_sigla"], int(linha["ano_safra"])): float(linha["percentual_positivo"])
    for linha in retencao_uf_safra_grafico
}
matriz_mapa = [
    [percentuais_mapa.get((uf, ano), float("nan")) for ano in anos_mapa]
    for uf in ufs_mapa
]
imagem = eixo_mapa.imshow(
    matriz_mapa,
    aspect="auto",
    vmin=0,
    vmax=100,
    cmap="RdYlGn",
)
eixo_mapa.set_facecolor("#d9d9d9")
eixo_mapa.set_xticks(range(len(anos_mapa)))
eixo_mapa.set_xticklabels(anos_mapa)
eixo_mapa.set_yticks(range(len(ufs_mapa)))
eixo_mapa.set_yticklabels(ufs_mapa)
eixo_mapa.set_xlabel("Ano-safra")
eixo_mapa.set_ylabel("UF")
eixo_mapa.set_title("Janelas que superaram ambas as taxas por UF e safra (%)")
for linha_indice, valores in enumerate(matriz_mapa):
    for coluna_indice, valor in enumerate(valores):
        if not math.isnan(valor):
            eixo_mapa.text(
                coluna_indice,
                linha_indice,
                f"{valor:.0f}%",
                ha="center",
                va="center",
                fontsize=6,
            )
barra_cor = fig.colorbar(imagem, ax=eixo_mapa, fraction=0.046, pad=0.04)
barra_cor.set_label("Percentual de janelas positivas")

fig.suptitle(
    "Pergunta 1 · Retenção da soja: evolução dos retornos, custos e janelas favoráveis",
    fontsize=14,
)
fig.text(
    0.5,
    0.01,
    "Cada janela é UF × safra × mês pós-pico. Médias e percentuais não são ponderados pela produção; "
    "cinza no mapa indica ausência de janelas comparáveis.",
    ha="center",
    fontsize=9,
)
fig.tight_layout(rect=(0, 0.03, 1, 0.96))
plt.show()
plt.close(fig)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Pergunta de negócio 2 — Sazonalidade macro e janelas por região
# MAGIC O primeiro gráfico mostra o `score_favorabilidade` (0–1, relativo aos meses da janela de colheita de cada região): verde indica o mês mais favorável, vermelho o mais desvantajoso e azul os intermediários. O segundo gráfico detalha os dois componentes históricos por região e mês: variação da PTAX contra a média anual e custo efetivo mensal médio (Selic/CDI). O terceiro traz o perfil macro da safra mais recente apenas para referência pontual.

# COMMAND ----------

sazonalidade_grafico = coletar_dados_grafico(
    spark.table("`agro-soja`.gold.kpi_sazonalidade_regional")
    .orderBy("regiao", "mes"),
    "kpi_sazonalidade_regional",
)
regioes_grafico = sorted({linha["regiao"] for linha in sazonalidade_grafico})
fig, eixos = plt.subplots(
    len(regioes_grafico),
    1,
    figsize=(11, 3 * len(regioes_grafico)),
    squeeze=False,
)

for eixo, regiao in zip(eixos[:, 0], regioes_grafico):
    linhas = [
        linha for linha in sazonalidade_grafico
        if linha["regiao"] == regiao
        and linha["score_favorabilidade"] is not None
    ]
    if not linhas:
        raise ValueError(f"Sem scores sazonais válidos para a região {regiao}.")
    linhas.sort(key=lambda linha: linha["mes"])
    melhores = [
        MESES_ABREVIADOS[int(linha["mes"]) - 1]
        for linha in linhas
        if linha["rank_favorabilidade"] == 1
    ]
    piores = [
        MESES_ABREVIADOS[int(linha["mes"]) - 1]
        for linha in linhas
        if linha["rank_desvantagem"] == 1
    ]
    cores = [
        "#59a14f" if linha["rank_favorabilidade"] == 1
        else "#e15759" if linha["rank_desvantagem"] == 1
        else "#4e79a7"
        for linha in linhas
    ]
    valores = [float(linha["score_favorabilidade"]) for linha in linhas]
    barras = eixo.bar(
        range(len(linhas)),
        valores,
        color=cores,
    )
    eixo.set_xticks(range(len(linhas)))
    eixo.set_xticklabels(
        [MESES_ABREVIADOS[int(linha["mes"]) - 1] for linha in linhas],
    )
    eixo.set_ylim(0, 1.12)
    eixo.set_ylabel("Score (0–1)")
    eixo.set_title(
        f"{regiao} (melhor: {', '.join(melhores)} | "
        f"maior desvantagem: {', '.join(piores)})"
    )
    eixo.grid(axis="y", alpha=0.25)
    for barra, valor in zip(barras, valores):
        eixo.annotate(
            f"{valor:.3f}",
            (barra.get_x() + barra.get_width() / 2, barra.get_height()),
            xytext=(0, 3),
            textcoords="offset points",
            ha="center",
            fontsize=8,
        )

fig.suptitle(
    "Pergunta 2 · Favorabilidade histórica por mês da janela de colheita",
    y=0.995,
)
fig.legend(
    handles=[
        Patch(facecolor="#59a14f", label="Maior score da região (mais favorável)"),
        Patch(facecolor="#e15759", label="Menor score da região (maior desvantagem)"),
        Patch(facecolor="#4e79a7", label="Mês intermediário"),
    ],
    loc="upper center",
    bbox_to_anchor=(0.5, 0.972),
    ncol=3,
)
fig.tight_layout(rect=(0, 0, 1, 0.95))
plt.show()
plt.close(fig)

# COMMAND ----------

fig, eixos = plt.subplots(
    len(regioes_grafico),
    2,
    figsize=(15, 3 * len(regioes_grafico)),
    squeeze=False,
)

for indice_regiao, regiao in enumerate(regioes_grafico):
    linhas = [
        linha for linha in sazonalidade_grafico
        if linha["regiao"] == regiao
        and linha["score_favorabilidade"] is not None
    ]
    linhas.sort(key=lambda linha: linha["mes"])
    posicoes = range(len(linhas))
    rotulos_mes = [MESES_ABREVIADOS[int(linha["mes"]) - 1] for linha in linhas]
    ptax_medio = [float(linha["ptax_vs_media_anual_pct_medio"]) for linha in linhas]
    custo_medio = [
        max(
            float(linha["selic_efetiva_mensal_pct_media"]),
            float(linha["cdi_efetiva_mensal_pct_media"]),
        )
        for linha in linhas
    ]

    eixo_cambio = eixos[indice_regiao, 0]
    barras_ptax = eixo_cambio.bar(
        posicoes,
        ptax_medio,
        color=[
            "#59a14f" if valor >= 0 else "#e15759"
            for valor in ptax_medio
        ],
    )
    eixo_cambio.axhline(0, color="black", linewidth=0.8)
    amplitude_ptax = max(max(ptax_medio) - min(ptax_medio), 0.5)
    eixo_cambio.set_ylim(
        min(0, min(ptax_medio)) - 0.32 * amplitude_ptax,
        max(0, max(ptax_medio)) + 0.32 * amplitude_ptax,
    )
    eixo_cambio.set_xticks(posicoes)
    eixo_cambio.set_xticklabels(rotulos_mes)
    eixo_cambio.set_ylabel("PTAX vs. média anual (%)")
    eixo_cambio.set_title(f"{regiao} · Câmbio médio na janela")
    eixo_cambio.grid(axis="y", alpha=0.25)
    for barra, valor in zip(barras_ptax, ptax_medio):
        eixo_cambio.annotate(
            f"{valor:+.2f}%",
            (barra.get_x() + barra.get_width() / 2, valor),
            xytext=(0, 4 if valor >= 0 else -11),
            textcoords="offset points",
            ha="center",
            fontsize=7.5,
        )

    eixo_juros = eixos[indice_regiao, 1]
    menor_custo = min(custo_medio)
    maior_custo = max(custo_medio)
    cores_juros = [
        "#59a14f" if valor == menor_custo
        else "#e15759" if valor == maior_custo
        else "#f28e2b"
        for valor in custo_medio
    ]
    barras_juros = eixo_juros.bar(posicoes, custo_medio, color=cores_juros)
    eixo_juros.set_ylim(0, maior_custo * 1.22)
    eixo_juros.set_xticks(posicoes)
    eixo_juros.set_xticklabels(rotulos_mes)
    eixo_juros.set_ylabel("Maior custo efetivo mensal (%)")
    eixo_juros.set_title(f"{regiao} · Pressão de custo financeiro (Selic/CDI)")
    eixo_juros.grid(axis="y", alpha=0.25)
    for barra, valor in zip(barras_juros, custo_medio):
        eixo_juros.annotate(
            f"{valor:.3f}%",
            (barra.get_x() + barra.get_width() / 2, valor),
            xytext=(0, 3),
            textcoords="offset points",
            ha="center",
            fontsize=7.5,
        )

fig.suptitle(
    "Pergunta 2 · Componentes históricos da sazonalidade por região (câmbio vs. custo financeiro)",
    y=0.995,
)
fig.legend(
    handles=[
        Patch(facecolor="#59a14f", label="Câmbio acima da média / menor custo financeiro"),
        Patch(facecolor="#e15759", label="Câmbio abaixo da média / maior custo financeiro"),
        Patch(facecolor="#f28e2b", label="Custo financeiro intermediário"),
    ],
    loc="upper center",
    bbox_to_anchor=(0.5, 0.972),
    ncol=3,
)
fig.tight_layout(rect=(0, 0, 1, 0.95))
plt.show()
plt.close(fig)

# COMMAND ----------

macro_safra_grafico = coletar_dados_grafico(
    spark.sql(f"""
        SELECT DISTINCT
          mes,
          nome_mes,
          ptax_vs_media_anual_pct,
          selic_efetiva_mensal_pct,
          cdi_efetiva_mensal_pct
        FROM `agro-soja`.gold.kpi_janela_colheita_uf_ano_mes
        WHERE ano_safra = {ultima_safra}
          AND ptax_vs_media_anual_pct IS NOT NULL
          AND selic_efetiva_mensal_pct IS NOT NULL
          AND cdi_efetiva_mensal_pct IS NOT NULL
        ORDER BY mes
    """),
    f"kpi_janela_colheita_uf_ano_mes ({ultima_safra})",
)

meses_safra = [int(linha["mes"]) for linha in macro_safra_grafico]
rotulos_safra = [
    MESES_ABREVIADOS[mes - 1] for mes in meses_safra
]
ptax_relativa_safra = [
    float(linha["ptax_vs_media_anual_pct"]) for linha in macro_safra_grafico
]
custo_mensal_limite = [
    max(
        float(linha["selic_efetiva_mensal_pct"]),
        float(linha["cdi_efetiva_mensal_pct"]),
    )
    for linha in macro_safra_grafico
]
fig, (eixo_ptax, eixo_juros) = plt.subplots(
    2,
    1,
    figsize=(11, 7),
    sharex=True,
)
eixo_ptax.bar(
    meses_safra,
    ptax_relativa_safra,
    color=[
        "#59a14f" if valor >= 0 else "#e15759"
        for valor in ptax_relativa_safra
    ],
)
eixo_ptax.axhline(0, color="black", linewidth=0.8)
eixo_ptax.set_ylabel("PTAX vs. média anual (%)")
eixo_ptax.set_title(
    f"Perfil macro mensal da safra mais recente ({ultima_safra}); "
    "não é o ranking histórico"
)
eixo_ptax.grid(axis="y", alpha=0.25)
for mes, valor in zip(meses_safra, ptax_relativa_safra):
    eixo_ptax.annotate(
        f"{valor:+.2f}%",
        (mes, valor),
        xytext=(0, 4 if valor >= 0 else -13),
        textcoords="offset points",
        ha="center",
        fontsize=8,
    )
eixo_juros.plot(
    meses_safra,
    custo_mensal_limite,
    marker="D",
    label="Maior custo mensal entre Selic e CDI",
    color="#f28e2b",
)
for mes, valor in zip(meses_safra, custo_mensal_limite):
    eixo_juros.annotate(
        f"{valor:.3f}%",
        (mes, valor),
        xytext=(0, 5),
        textcoords="offset points",
        ha="center",
        fontsize=8,
    )
eixo_juros.set_xticks(meses_safra)
eixo_juros.set_xticklabels(rotulos_safra)
eixo_juros.set_xlabel("Mês")
eixo_juros.set_ylabel("Limiar de custo efetivo mensal (%)")
eixo_juros.legend()
eixo_juros.grid(axis="y", alpha=0.25)
fig.tight_layout()
plt.show()
plt.close(fig)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Pergunta de negócio 3 — Janelas de comercialização da soja (CEPEA)
# MAGIC A tabela e os gráficos abaixo respondem à Pergunta 3:
# MAGIC 1. **Tabela resumo anual + Matriz mensal com destaque de Mínimo e Máximo por ano:** exibe os preços médios mensais comercializados em cada safra (março–fevereiro), destacando em verde (`▲ MÁX`) o maior valor mensal e em vermelho (`▼ MÍN`) o menor valor mensal de cada ano, junto ao resumo lateral por safra.
# MAGIC 2. **Frequência histórica por mês:** mostra em quantas das safras avaliadas cada mês ficou entre os mais caros ou mais baratos.
# MAGIC 3. **Payoff e frequência de acerto/erro por quadrante (P1–P4):** compara o retorno médio e o risco/acerto histórico entre P1 (mar–jun), P2 (jul–out), P3 (nov–dez) e P4 (jan–fev).

# COMMAND ----------

display(
    spark.sql("""
        SELECT
          ano_safra,
          ARRAY_JOIN(
            TRANSFORM(
              ARRAY_SORT(
                FILTER(
                  COLLECT_LIST(
                    CASE
                      WHEN mes_entre_menores_precos_safra THEN
                        NAMED_STRUCT(
                          'ordem', ordem_mes_safra,
                          'rotulo', CONCAT(nome_mes, ' (', quadrante, ')')
                        )
                    END
                  ),
                  x -> x IS NOT NULL
                )
              ),
              x -> x.rotulo
            ),
            ', '
          ) AS mes_menor_preco,
          ROUND(
            MIN(
              CASE
                WHEN mes_entre_menores_precos_safra
                THEN preco_medio_brl_saca60kg
              END
            ),
            2
          ) AS preco_min_mensal_brl_saca60kg,
          ARRAY_JOIN(
            TRANSFORM(
              ARRAY_SORT(
                FILTER(
                  COLLECT_LIST(
                    CASE
                      WHEN mes_entre_maiores_precos_safra THEN
                        NAMED_STRUCT(
                          'ordem', ordem_mes_safra,
                          'rotulo', CONCAT(nome_mes, ' (', quadrante, ')')
                        )
                    END
                  ),
                  x -> x IS NOT NULL
                )
              ),
              x -> x.rotulo
            ),
            ', '
          ) AS mes_maior_preco,
          ROUND(
            MAX(
              CASE
                WHEN mes_entre_maiores_precos_safra
                THEN preco_medio_brl_saca60kg
              END
            ),
            2
          ) AS preco_max_mensal_brl_saca60kg,
          ROUND(MAX(preco_medio_safra_brl_saca60kg), 2)
            AS preco_medio_safra_brl_saca60kg,
          ROUND(
            MAX(
              CASE
                WHEN mes_entre_maiores_precos_safra
                THEN preco_medio_brl_saca60kg
              END
            ) - MIN(
              CASE
                WHEN mes_entre_menores_precos_safra
                THEN preco_medio_brl_saca60kg
              END
            ),
            2
          ) AS amplitude_min_max_brl_saca60kg
        FROM `agro-soja`.gold.kpi_comercializacao_soja_mensal
        WHERE safra_completa = TRUE
        GROUP BY ano_safra
        ORDER BY ano_safra
    """)
)

# COMMAND ----------

precos_comercializacao_grafico = coletar_dados_grafico(
    spark.table("`agro-soja`.gold.kpi_comercializacao_soja_mensal")
    .orderBy("ano_safra", "ordem_mes_safra"),
    "kpi_comercializacao_soja_mensal",
)
anos_comercializacao = sorted(
    {int(linha["ano_safra"]) for linha in precos_comercializacao_grafico}
)
ordem_meses_comercializacao = sorted(
    {int(linha["ordem_mes_safra"]) for linha in precos_comercializacao_grafico}
)
meses_comercializacao = {
    int(linha["ordem_mes_safra"]): linha["nome_mes"]
    for linha in precos_comercializacao_grafico
}
meses_abrev_comercializacao = {
    int(linha["ordem_mes_safra"]): MESES_ABREVIADOS[int(linha["mes"]) - 1]
    for linha in precos_comercializacao_grafico
}
precos_por_safra_mes = {
    (int(linha["ano_safra"]), int(linha["ordem_mes_safra"])): linha
    for linha in precos_comercializacao_grafico
}

fig = plt.figure(figsize=(18, 8.8))
grade = fig.add_gridspec(1, 2, width_ratios=(12, 4.4), wspace=0.06)
eixo_matriz = fig.add_subplot(grade[0, 0])
eixo_resumo = fig.add_subplot(grade[0, 1])

eixo_matriz.set_xlim(0, len(ordem_meses_comercializacao))
eixo_matriz.set_ylim(0, len(anos_comercializacao))
eixo_matriz.invert_yaxis()

eixo_resumo.set_xlim(0, 2)
eixo_resumo.set_ylim(0, len(anos_comercializacao))
eixo_resumo.invert_yaxis()

for linha_indice, ano in enumerate(anos_comercializacao):
    meses_min_ano = []
    meses_max_ano = []
    valor_min_ano = None
    valor_max_ano = None

    for coluna_indice, ordem_mes in enumerate(ordem_meses_comercializacao):
        registro = precos_por_safra_mes[(ano, ordem_mes)]
        preco_mensal = registro["preco_medio_brl_saca60kg"]
        if registro["dias_com_cotacao"] == 0 or preco_mensal is None:
            cor = "#d9d9d9"
            cor_texto = "#374151"
            peso_texto = "normal"
            texto = "—"
        elif registro["mes_entre_maiores_precos_safra"]:
            cor = "#2e7d32"
            cor_texto = "white"
            peso_texto = "bold"
            valor_float = float(preco_mensal)
            texto = f"▲ {formatar_brl(valor_float)}\nMÁX"
            meses_max_ano.append(meses_abrev_comercializacao[ordem_mes])
            valor_max_ano = valor_float
        elif registro["mes_entre_menores_precos_safra"]:
            cor = "#c62828"
            cor_texto = "white"
            peso_texto = "bold"
            valor_float = float(preco_mensal)
            texto = f"▼ {formatar_brl(valor_float)}\nMÍN"
            meses_min_ano.append(meses_abrev_comercializacao[ordem_mes])
            valor_min_ano = valor_float
        else:
            cor = "#dceaf7"
            cor_texto = "#1f2937"
            peso_texto = "normal"
            texto = formatar_brl(float(preco_mensal))

        eixo_matriz.add_patch(
            plt.Rectangle(
                (coluna_indice, linha_indice),
                1,
                1,
                facecolor=cor,
                edgecolor="white",
                linewidth=1.1,
            )
        )
        eixo_matriz.text(
            coluna_indice + 0.5,
            linha_indice + 0.5,
            texto,
            ha="center",
            va="center",
            color=cor_texto,
            fontweight=peso_texto,
            fontsize=7.3,
        )

    texto_min = (
        f"{'/'.join(meses_min_ano)} · R$ {formatar_brl(valor_min_ano)}"
        if valor_min_ano is not None
        else "—"
    )
    texto_max = (
        f"{'/'.join(meses_max_ano)} · R$ {formatar_brl(valor_max_ano)}"
        if valor_max_ano is not None
        else "—"
    )
    eixo_resumo.add_patch(
        plt.Rectangle(
            (0, linha_indice),
            1,
            1,
            facecolor="#fdecea",
            edgecolor="white",
            linewidth=1.1,
        )
    )
    eixo_resumo.add_patch(
        plt.Rectangle(
            (1, linha_indice),
            1,
            1,
            facecolor="#e8f5e9",
            edgecolor="white",
            linewidth=1.1,
        )
    )
    eixo_resumo.text(
        0.5,
        linha_indice + 0.5,
        texto_min,
        ha="center",
        va="center",
        color="#991b1b",
        fontweight="bold",
        fontsize=7.6,
    )
    eixo_resumo.text(
        1.5,
        linha_indice + 0.5,
        texto_max,
        ha="center",
        va="center",
        color="#1b5e20",
        fontweight="bold",
        fontsize=7.6,
    )

for fronteira_quadrante in (4, 8, 10):
    eixo_matriz.axvline(
        fronteira_quadrante,
        color="#1f2937",
        linestyle="--",
        linewidth=1.4,
    )

for centro_x, rotulo_quad in (
    (2.0, "P1 (mar–jun)"),
    (6.0, "P2 (jul–out)"),
    (9.0, "P3 (nov–dez)"),
    (11.0, "P4 (jan–fev)"),
):
    eixo_matriz.text(
        centro_x,
        -0.25,
        rotulo_quad,
        ha="center",
        va="bottom",
        fontsize=8.5,
        fontweight="bold",
        color="#1f2937",
    )

eixo_matriz.set_xticks(
    [indice + 0.5 for indice in range(len(ordem_meses_comercializacao))],
    [meses_comercializacao[indice] for indice in ordem_meses_comercializacao],
)
eixo_matriz.set_yticks(
    [indice + 0.5 for indice in range(len(anos_comercializacao))],
    anos_comercializacao,
)
eixo_matriz.set_xlabel("Mês da safra (março–fevereiro)")
eixo_matriz.set_ylabel("Ano-safra")

eixo_resumo.set_xticks([0.5, 1.5], ["Mínimo mensal", "Máximo mensal"])
eixo_resumo.set_yticks([])
eixo_resumo.set_xlabel("Extremos do ano-safra (R$/sc 60 kg)")
eixo_resumo.text(
    1.0,
    -0.25,
    "Resumo anual (Mín vs. Máx)",
    ha="center",
    va="bottom",
    fontsize=8.5,
    fontweight="bold",
    color="#1f2937",
)

fig.suptitle(
    "Pergunta 3 · Preço médio mensal CEPEA por ano-safra (R$/saca de 60 kg) com destaque de Mín e Máx",
    fontsize=13,
    y=0.98,
)
fig.legend(
    handles=[
        Patch(facecolor="#2e7d32", label="Máximo mensal do ano (▲ MÁX)"),
        Patch(facecolor="#c62828", label="Mínimo mensal do ano (▼ MÍN)"),
        Patch(facecolor="#dceaf7", label="Mês intermediário"),
        Patch(facecolor="#d9d9d9", label="Sem cotação"),
    ],
    loc="upper center",
    bbox_to_anchor=(0.5, 0.935),
    ncol=4,
)
fig.tight_layout(rect=(0, 0, 1, 0.89))
plt.show()
plt.close(fig)

# COMMAND ----------

janela_meses_grafico = coletar_dados_grafico(
    spark.table("`agro-soja`.gold.kpi_janela_comercializacao_soja")
    .orderBy("ordem_mes_safra"),
    "kpi_janela_comercializacao_soja",
)

rotulos_meses_com = [
    MESES_ABREVIADOS[int(linha["mes"]) - 1] for linha in janela_meses_grafico
]
freq_maiores = [
    float(linha["frequencia_mes_entre_maiores_precos_pct"])
    for linha in janela_meses_grafico
]
freq_menores = [
    float(linha["frequencia_mes_entre_menores_precos_pct"])
    for linha in janela_meses_grafico
]
qtd_maiores = [
    int(linha["safras_com_mes_entre_maiores_precos"])
    for linha in janela_meses_grafico
]
qtd_menores = [
    int(linha["safras_com_mes_entre_menores_precos"])
    for linha in janela_meses_grafico
]

posicoes_mes = list(range(len(janela_meses_grafico)))
largura = 0.38
fig, ax = plt.subplots(figsize=(13, 5.5))

for inicio, fim, cor_fundo, rotulo_q in (
    (-0.5, 3.5, "#f3f4f6", "P1 · mar–jun"),
    (3.5, 7.5, "#ffffff", "P2 · jul–out"),
    (7.5, 9.5, "#f3f4f6", "P3 · nov–dez"),
    (9.5, 11.5, "#ffffff", "P4 · jan–fev"),
):
    ax.axvspan(inicio, fim, color=cor_fundo, zorder=0)
    ax.text(
        (inicio + fim) / 2,
        1.03,
        rotulo_q,
        transform=ax.get_xaxis_transform(),
        ha="center",
        va="bottom",
        fontsize=8.5,
        fontweight="bold",
        color="#374151",
    )

barras_max = ax.bar(
    [p - largura / 2 for p in posicoes_mes],
    freq_maiores,
    width=largura,
    color="#59a14f",
    label="Entre os maiores preços da safra (%)",
    zorder=2,
)
barras_min = ax.bar(
    [p + largura / 2 for p in posicoes_mes],
    freq_menores,
    width=largura,
    color="#e15759",
    label="Entre os menores preços da safra (%)",
    zorder=2,
)

topo_y = max(max(freq_maiores), max(freq_menores), 10) * 1.25
ax.set_ylim(0, topo_y)
ax.set_xlim(-0.5, len(posicoes_mes) - 0.5)
ax.set_xticks(posicoes_mes)
ax.set_xticklabels(rotulos_meses_com)
ax.set_xlabel("Mês da safra (março–fevereiro)")
ax.set_ylabel("Frequência nas safras completas (%)")
ax.set_title(
    "Pergunta 3 · Frequência histórica de cada mês entre os maiores e menores preços da safra",
    pad=24,
)
ax.grid(axis="y", alpha=0.25, zorder=1)
ax.legend(
    loc="upper center",
    bbox_to_anchor=(0.5, -0.14),
    ncol=2,
)

for barra, freq, qtd in zip(barras_max, freq_maiores, qtd_maiores):
    if qtd > 0:
        ax.annotate(
            f"{freq:.0f}%\n({qtd})",
            (barra.get_x() + barra.get_width() / 2, freq),
            xytext=(0, 3),
            textcoords="offset points",
            ha="center",
            fontsize=7.5,
            color="#2b5b26",
            fontweight="bold",
        )
for barra, freq, qtd in zip(barras_min, freq_menores, qtd_menores):
    if qtd > 0:
        ax.annotate(
            f"{freq:.0f}%\n({qtd})",
            (barra.get_x() + barra.get_width() / 2, freq),
            xytext=(0, 3),
            textcoords="offset points",
            ha="center",
            fontsize=7.5,
            color="#8f2424",
            fontweight="bold",
        )

fig.tight_layout()
plt.show()
plt.close(fig)

# COMMAND ----------

payoff_quadrante_grafico = coletar_dados_grafico(
    spark.table("`agro-soja`.gold.kpi_payoff_comercializacao_quadrante")
    .orderBy("quadrante"),
    "kpi_payoff_comercializacao_quadrante",
)
rotulos_quadrantes = [
    f"{linha['quadrante']} · {linha['janela_comercializacao']}"
    for linha in payoff_quadrante_grafico
]
payoffs_quadrantes = [
    float(linha["payoff_medio_pct"]) for linha in payoff_quadrante_grafico
]
fig, ax = plt.subplots(figsize=(12, 5))
barras = ax.barh(
    rotulos_quadrantes,
    payoffs_quadrantes,
    color=[
        "#59a14f" if valor >= 0 else "#e15759"
        for valor in payoffs_quadrantes
    ],
)
ax.axvline(0, color="black", linewidth=0.8)
min_payoff = min(0.0, min(payoffs_quadrantes))
max_payoff = max(0.0, max(payoffs_quadrantes))
amplitude_payoff = max(max_payoff - min_payoff, 1.0)
ax.set_xlim(
    min_payoff - amplitude_payoff * 0.65,
    max_payoff + amplitude_payoff * 0.65,
)
ax.set_xlabel("Payoff médio vs. preço médio da safra (%)")
ax.set_title("Pergunta 3 · Payoff histórico e frequência de acerto/erro por quadrante")
ax.grid(axis="x", alpha=0.25)
for barra, linha, valor in zip(
    barras, payoff_quadrante_grafico, payoffs_quadrantes
):
    deslocamento = 5 if valor >= 0 else -5
    alinhamento = "left" if valor >= 0 else "right"
    ax.annotate(
        f"{valor:+.2f}% · R$ {formatar_brl(float(linha['preco_medio_historico_brl_saca60kg']))}/sc · "
        f"acerto {float(linha['probabilidade_historica_acerto_pct']):.0f}% · "
        f"erro {float(linha['probabilidade_historica_erro_pct']):.0f}%",
        (valor, barra.get_y() + barra.get_height() / 2),
        xytext=(deslocamento, 0),
        textcoords="offset points",
        va="center",
        ha=alinhamento,
        fontsize=8,
    )
ax.invert_yaxis()
fig.tight_layout()
plt.show()
plt.close(fig)

# COMMAND ----------

gold_completed_at = datetime.now(timezone.utc)
gold_checkpoint = [(
    "gold",
    "refresh",
    "rebuild quando as versões Delta Silver mudam",
    "success",
    GOLD_STARTED_AT,
    gold_completed_at,
    version_signature,
    False,
    gold_completed_at,
)]
gold_checkpoint_schema = T.StructType([
    T.StructField("source_id", T.StringType(), False),
    T.StructField("period_key", T.StringType(), False),
    T.StructField("strategy", T.StringType(), False),
    T.StructField("status", T.StringType(), False),
    T.StructField("last_success_at", T.TimestampType(), False),
    T.StructField("last_reconciled_at", T.TimestampType(), False),
    T.StructField("file_hash", T.StringType(), True),
    T.StructField("pending_reconciliation", T.BooleanType(), False),
    T.StructField("updated_at", T.TimestampType(), False),
])
spark.createDataFrame(
    gold_checkpoint,
    gold_checkpoint_schema,
).createOrReplaceTempView("gold_checkpoint_update")
spark.sql(f"""
    MERGE INTO {GOLD_CHECKPOINT_TABLE} AS t
    USING gold_checkpoint_update AS s
    ON t.source_id = s.source_id AND t.period_key = s.period_key
    WHEN MATCHED THEN UPDATE SET
      t.strategy = s.strategy,
      t.status = s.status,
      t.last_success_at = s.last_success_at,
      t.last_reconciled_at = s.last_reconciled_at,
      t.file_hash = s.file_hash,
      t.pending_reconciliation = s.pending_reconciliation,
      t.failure_message = NULL,
      t.updated_at = s.updated_at
    WHEN NOT MATCHED THEN INSERT (
      source_id, period_key, strategy, status, last_success_at,
      last_reconciled_at, file_hash, pending_reconciliation, updated_at
    ) VALUES (
      s.source_id, s.period_key, s.strategy, s.status, s.last_success_at,
      s.last_reconciled_at, s.file_hash, s.pending_reconciliation, s.updated_at
    )
""")
print(
    f"Gold reconstruída em "
    f"{time.monotonic() - GOLD_STARTED_MONOTONIC:.2f}s; "
    f"assinatura Silver={version_signature}"
)
