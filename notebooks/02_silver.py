# Databricks notebook source
# MAGIC %md
# MAGIC # 02_silver
# MAGIC Contrato Silver, data quality e MERGE por chave com condição de versão.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS `agro-soja`;
# MAGIC CREATE SCHEMA IF NOT EXISTS `agro-soja`.silver;
# MAGIC CREATE TABLE IF NOT EXISTS `agro-soja`.silver.ibge_pam_soja (
# MAGIC   codigo_uf STRING COMMENT 'Código IBGE da unidade federativa',
# MAGIC   uf STRING COMMENT 'Nome da unidade federativa',
# MAGIC   uf_sigla STRING COMMENT 'Sigla da unidade federativa',
# MAGIC   ano_safra INT COMMENT 'Ano da safra PAM',
# MAGIC   quantidade_ton DECIMAL(18,3) COMMENT 'Quantidade produzida em toneladas',
# MAGIC   valor_producao_mil_reais DECIMAL(18,3) COMMENT 'Valor da produção em milhares de reais',
# MAGIC   area_colhida_ha DECIMAL(18,3) COMMENT 'Área colhida em hectares',
# MAGIC   rendimento_kg_ha DECIMAL(18,3) COMMENT 'Rendimento médio em quilogramas por hectare',
# MAGIC   _source_version STRING COMMENT 'Hash da versão dos dados da chave',
# MAGIC   _ingested_at TIMESTAMP COMMENT 'Data e hora da ingestão',
# MAGIC   _source_file STRING COMMENT 'Arquivo de origem na landing'
# MAGIC )
# MAGIC USING DELTA
# MAGIC COMMENT 'PAM de soja por UF e ano, grão UF-ano';
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS `agro-soja`.silver.bcb_sgs (
# MAGIC   series_id STRING COMMENT 'ID da série no SGS',
# MAGIC   serie_nome STRING COMMENT 'Nome lógico da série',
# MAGIC   data_referencia DATE COMMENT 'Data de referência da série',
# MAGIC   valor DECIMAL(18,6) COMMENT 'Valor da série em sua unidade original',
# MAGIC   _source_version STRING COMMENT 'Hash da versão dos dados da chave',
# MAGIC   _ingested_at TIMESTAMP COMMENT 'Data e hora da ingestão',
# MAGIC   _source_file STRING COMMENT 'Arquivo de origem na landing'
# MAGIC )
# MAGIC USING DELTA
# MAGIC COMMENT 'SGS do Banco Central por série e data';

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import types as T

dbutils.widgets.dropdown("fonte", "ibge", ["ibge", "bcb"])
FONTE = dbutils.widgets.get("fonte")

# COMMAND ----------

SIGLAS = {
    "11":"RO","12":"AC","13":"AM","14":"RR","15":"PA","16":"AP","17":"TO",
    "21":"MA","22":"PI","23":"CE","24":"RN","25":"PB","26":"PE","27":"AL",
    "28":"SE","29":"BA","31":"MG","32":"ES","33":"RJ","35":"SP",
    "41":"PR","42":"SC","43":"RS","50":"MS","51":"MT","52":"GO","53":"DF"
}


def contar_violacoes(df, regras):
    print("Data Quality")
    for nome, condicao in regras:
        violacoes = df.filter(condicao).count()
        print(f"{nome}: {violacoes} linhas")
    return regras


def silver_ibge():
    bronze = spark.table("`agro-soja`.bronze.ibge_pam_soja_raw")

    fonte = (bronze
        .filter(F.col("D2C").isNotNull())
        .select(
            F.col("D1C").cast("string").alias("codigo_uf"),
            F.col("D1N").alias("uf"),
            F.col("D3C").cast("int").alias("ano_safra"),
            F.col("D2C").cast("string").alias("variavel"),
            F.regexp_replace(F.col("V").cast("string"), ",", ".").cast("decimal(18,3)").alias("valor"),
            F.col("_ingested_at"),
            F.col("_source_file"),
        ))

    pivotado = (fonte.groupBy(
            "codigo_uf","uf","ano_safra","_ingested_at","_source_file"
        ).pivot("variavel", ["214","215","216","112"]).agg(F.first("valor"))
        .withColumnRenamed("214","quantidade_ton")
        .withColumnRenamed("215","valor_producao_mil_reais")
        .withColumnRenamed("216","area_colhida_ha")
        .withColumnRenamed("112","rendimento_kg_ha")
    )

    pivotado = pivotado.withColumn(
        "uf_sigla",
        F.coalesce(
            F.create_map([F.lit(k) for k in SIGLAS for x in (0,)]),
            F.col("uf_sigla")
        )
    ) if False else pivotado

    sigla_map = F.create_map(*[x for k,v in SIGLAS.items() for x in (F.lit(k), F.lit(v))])
    pivotado = pivotado.withColumn("uf_sigla", sigla_map[F.col("codigo_uf")])
    pivotado = pivotado.withColumn(
        "_source_version",
        F.sha2(F.concat_ws("|",
            F.col("codigo_uf"), F.col("ano_safra").cast("string"),
            F.col("quantidade_ton").cast("string"),
            F.col("valor_producao_mil_reais").cast("string"),
            F.col("area_colhida_ha").cast("string"),
            F.col("rendimento_kg_ha").cast("string")), 256)
    )

    regras = [
        ("chave nula", F.col("codigo_uf").isNull() | F.col("ano_safra").isNull()),
        ("chave repetida", F.col("codigo_uf").isNull()), # contada separadamente abaixo
        ("valores fora do intervalo plausível",
         F.coalesce(F.col("quantidade_ton"), F.lit(0)).between(0, 1_000_000_000) == False
         | F.coalesce(F.col("area_colhida_ha"), F.lit(0)).between(0, 100_000_000) == False
         | F.coalesce(F.col("rendimento_kg_ha"), F.lit(0)).between(0, 12_000) == False),
        ("ano futuro", F.col("ano_safra") > F.year(F.current_date())),
    ]
    contar_violacoes(pivotado, regras)

    duplicadas = (pivotado.groupBy("codigo_uf","ano_safra")
                  .count().filter(F.col("count") > 1))
    print(f"chave repetida (UF+ano): {duplicadas.count()} linhas de chave")

    valida = (
        pivotado
        .filter(F.col("codigo_uf").isNotNull() & F.col("ano_safra").isNotNull())
        .filter(F.col("ano_safra") <= F.year(F.current_date()))
        .filter(F.coalesce(F.col("quantidade_ton"), F.lit(0)).between(0, 1_000_000_000))
        .filter(F.coalesce(F.col("area_colhida_ha"), F.lit(0)).between(0, 100_000_000))
        .filter(F.coalesce(F.col("rendimento_kg_ha"), F.lit(0)).between(0, 12_000))
        .dropDuplicates(["codigo_uf","ano_safra"])
    )

    valida.createOrReplaceTempView("ibge_silver_source")
    spark.sql("""
        MERGE INTO `agro-soja`.silver.ibge_pam_soja AS t
        USING ibge_silver_source AS s
        ON t.codigo_uf = s.codigo_uf
           AND t.ano_safra = s.ano_safra
           AND t._source_version <> s._source_version
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

    total_bronze = fonte.select("codigo_uf","ano_safra").distinct().count()
    total_silver = spark.table("`agro-soja`.silver.ibge_pam_soja").count()
    print(f"conferência Silver/Bronze: bronze_chaves={total_bronze}, silver_linhas={total_silver}")


def silver_bcb():
    bronze = spark.table("`agro-soja`.bronze.bcb_sgs_raw")
    nomes = F.create_map(
        F.lit("11"), F.lit("selic"),
        F.lit("12"), F.lit("cdi"),
        F.lit("10813"), F.lit("ptax_venda"),
    )
    fonte = (bronze
        .select(
            F.col("series_id").cast("string").alias("series_id"),
            F.to_date(F.col("data"), "dd/MM/yyyy").alias("data_referencia"),
            F.regexp_replace(F.col("valor").cast("string"), ",", ".").cast("decimal(18,6)").alias("valor"),
            F.col("_ingested_at"),
            F.col("_source_file"),
        )
        .withColumn("serie_nome", nomes[F.col("series_id")])
        .withColumn("_source_version",
            F.sha2(F.concat_ws("|",F.col("series_id"),F.col("data_referencia").cast("string"),F.col("valor").cast("string")),256))
    )

    regras = [
        ("chave nula", F.col("series_id").isNull() | F.col("data_referencia").isNull()),
        ("chave repetida", F.col("series_id").isNull()), # contada separadamente abaixo
        ("valor fora do intervalo plausível",
         F.col("valor").isNull()
         | ((F.col("series_id") == "10813") & ((F.col("valor") <= 0) | (F.col("valor") > 100)))
         | (F.col("series_id").isin("11","12") & ((F.col("valor") < -1) | (F.col("valor") > 100)))),
        ("data futura", F.col("data_referencia") > F.current_date()),
    ]
    contar_violacoes(fonte, regras)

    duplicadas = (fonte.groupBy("series_id","data_referencia")
                  .count().filter(F.col("count") > 1))
    print(f"chave repetida (series_id+data): {duplicadas.count()} linhas de chave")

    valida = (fonte
        .filter(F.col("series_id").isNotNull() & F.col("data_referencia").isNotNull())
        .filter(F.col("data_referencia") <= F.current_date())
        .filter(F.col("valor").isNotNull())
        .filter(
            ((F.col("series_id") == "10813") & F.col("valor").between(0.01,100))
            | (F.col("series_id").isin("11","12") & F.col("valor").between(-1,100))
        )
        .dropDuplicates(["series_id","data_referencia"])
    )
    valida.createOrReplaceTempView("bcb_silver_source")
    spark.sql("""
        MERGE INTO `agro-soja`.silver.bcb_sgs AS t
        USING bcb_silver_source AS s
        ON t.series_id = s.series_id
           AND t.data_referencia = s.data_referencia
           AND t._source_version <> s._source_version
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

    total_bronze = fonte.select("series_id","data_referencia").distinct().count()
    total_silver = spark.table("`agro-soja`.silver.bcb_sgs").count()
    print(f"conferência Silver/Bronze: bronze_chaves={total_bronze}, silver_linhas={total_silver}")


if FONTE == "ibge":
    silver_ibge()
else:
    silver_bcb()
