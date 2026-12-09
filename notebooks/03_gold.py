# Databricks notebook source
# MAGIC %md
# MAGIC # 03_gold
# MAGIC KPIs finais de receita por hectare, retenção e sazonalidade macro.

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
# MAGIC ## Conferência Gold contra Silver

# COMMAND ----------

silver_ibge = spark.table("`agro-soja`.silver.ibge_pam_soja")
gold_receita = spark.table("`agro-soja`.gold.kpi_receita_por_hectare_safra")

silver_valor = silver_ibge.selectExpr(
    "sum(valor_producao_mil_reais * 1000) AS total_mil_reais",
    "count(*) AS linhas"
).first()
gold_valor = gold_receita.selectExpr(
    "sum(receita_bruta_r_hA * area_colhida_ha) AS total_mil_reais",
    "count(*) AS linhas"
).first()

print("conferência Gold/Silver")
print(f"  Silver valor: {silver_valor.total_mil_reais}, linhas={silver_valor.linhas}")
print(f"  Gold valor:   {gold_valor.total_mil_reais}, linhas={gold_valor.linhas}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Respostas das perguntas de negócio
# MAGIC As consultas abaixo exibem tabelas prontas para consumo. No menu **Visualization** do Databricks, use:
# MAGIC - P1: gráfico de barras horizontais com `uf_sigla` e `percentual_saldo_positivo_ambos`.
# MAGIC - P1: filtre a tabela de janelas positivas por UF/safra para inspecionar os meses e saldos.
# MAGIC - P2: barras de `score_favorabilidade` por `nome_mes`, filtrando `regiao`; compare os extremos.
# MAGIC - P2: série temporal por UF com `ano_safra`, `ptax_vs_media_anual_pct` e taxas efetivas Selic/CDI.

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
