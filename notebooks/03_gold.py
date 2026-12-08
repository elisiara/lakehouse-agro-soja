# Databricks notebook source
# MAGIC %md
# MAGIC # 03_gold
# MAGIC KPIs finais de receita por hectare e sazonalidade regional.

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
CREATE OR REPLACE TABLE `agro-soja`.gold.kpi_sazonalidade_regional
COMMENT 'Indicadores regionais por ano e mês da janela de colheita'
AS
WITH macro_mensal AS (
  SELECT
    year(data_referencia) AS ano,
    month(data_referencia) AS mes,
    AVG(CASE WHEN series_id='10813' THEN valor END) AS ptax_medio,
    AVG(CASE WHEN series_id='11' THEN valor END) AS selic_medio,
    AVG(CASE WHEN series_id='12' THEN valor END) AS cdi_medio
  FROM `agro-soja`.silver.bcb_sgs
  GROUP BY year(data_referencia), month(data_referencia)
),
macro_ventana AS (
  SELECT
    d.regiao,
    i.ano_safra,
    mes.mes,
    SUM(i.quantidade_ton) AS producao_ton,
    SUM(i.area_colhida_ha) AS area_colhida_ha,
    SUM(i.quantidade_ton*1000)/NULLIF(SUM(i.area_colhida_ha),0) AS rendimento_kg_ha,
    SUM(i.valor_producao_mil_reais*1000)/NULLIF(SUM(i.area_colhida_ha),0) AS receita_r_hA
  FROM `agro-soja`.silver.ibge_pam_soja i
  JOIN `agro-soja`.gold.dim_calendario_colheita_soja d ON d.uf=i.uf_sigla
  LATERAL VIEW explode(sequence(d.mes_inicio_colheita,d.mes_fim_janela_regular)) mes AS mes
  GROUP BY d.regiao,i.ano_safra,mes.mes
)
SELECT
  v.regiao,
  v.ano_safra,
  v.mes,
  v.producao_ton,
  v.area_colhida_ha,
  ROUND(v.rendimento_kg_ha,2) AS rendimento_kg_ha,
  ROUND(v.receita_r_hA,2) AS receita_r_hA,
  ROUND(v.receita_r_hA/NULLIF(m.ptax_medio,0),2) AS receita_usd_hA,
  m.ptax_medio,
  m.selic_medio,
  m.cdi_medio,
  CASE
    WHEN m.selic_medio >= 0.10 THEN 'juros elevados'
    WHEN m.selic_medio < 0.10 THEN 'juros moderados'
    ELSE 'sem dado'
  END AS observacao
FROM macro_ventana v
LEFT JOIN macro_mensal m
  ON m.ano=v.ano_safra AND m.mes=v.mes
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

display(spark.table("`agro-soja`.gold.kpi_receita_por_hectare_safra").limit(20))
