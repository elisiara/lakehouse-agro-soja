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
# MAGIC   _source_captured_at TIMESTAMP COMMENT 'Instante da consulta à fonte',
# MAGIC   _ingested_at TIMESTAMP COMMENT 'Data e hora da ingestão',
# MAGIC   _source_file STRING COMMENT 'Arquivo de origem na landing'
# MAGIC )
# MAGIC USING DELTA
# MAGIC COMMENT 'Grão: uma linha por código IBGE da UF e ano-safra PAM de soja';
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS `agro-soja`.silver.bcb_sgs (
# MAGIC   series_id STRING COMMENT 'ID da série no SGS',
# MAGIC   serie_nome STRING COMMENT 'Nome lógico da série',
# MAGIC   data_referencia DATE COMMENT 'Data de referência da série',
# MAGIC   valor DECIMAL(18,6) COMMENT 'Valor da série em sua unidade original',
# MAGIC   _source_version STRING COMMENT 'Hash da versão dos dados da chave',
# MAGIC   _source_captured_at TIMESTAMP COMMENT 'Instante da consulta à fonte',
# MAGIC   _ingested_at TIMESTAMP COMMENT 'Data e hora da ingestão',
# MAGIC   _source_file STRING COMMENT 'Arquivo de origem na landing'
# MAGIC )
# MAGIC USING DELTA
# MAGIC COMMENT 'Grão: uma linha por série SGS e data de referência';
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS `agro-soja`.silver.cepea_soja_paranagua (
# MAGIC   data_referencia DATE COMMENT 'Data da cotação diária CEPEA/ESALQ Paranaguá; chave do grão',
# MAGIC   indicador STRING COMMENT 'Indicador CEPEA/ESALQ Paranaguá (série histórica ID 92)',
# MAGIC   valor_brl_saca60kg DECIMAL(18,2) COMMENT 'Preço à vista observado em reais por saca de 60 kg',
# MAGIC   valor_usd_saca60kg DECIMAL(18,2) COMMENT 'Preço à vista observado em dólares por saca de 60 kg',
# MAGIC   capturado_em TIMESTAMP COMMENT 'Instante UTC da captura da planilha CEPEA',
# MAGIC   _source_version STRING COMMENT 'SHA-256 dos valores de data, indicador e preço',
# MAGIC   _source_captured_at TIMESTAMP COMMENT 'Instante de captura do snapshot XLS',
# MAGIC   _ingested_at TIMESTAMP COMMENT 'Timestamp da ingestão Bronze',
# MAGIC   _source_file STRING COMMENT 'Caminho do snapshot JSON Bronze de origem'
# MAGIC )
# MAGIC USING DELTA
# MAGIC COMMENT 'Grão: uma cotação diária do indicador CEPEA/ESALQ Paranaguá por data, em R$/US$ por saca de 60 kg';
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS `agro-soja`.silver.processed_source_files (
# MAGIC   source_id STRING NOT NULL,
# MAGIC   source_file STRING NOT NULL,
# MAGIC   processed_at TIMESTAMP NOT NULL
# MAGIC ) USING DELTA;
# MAGIC CREATE TABLE IF NOT EXISTS `agro-soja`.silver.processed_bronze_versions (
# MAGIC   source_id STRING NOT NULL,
# MAGIC   last_processed_version BIGINT NOT NULL,
# MAGIC   processed_at TIMESTAMP NOT NULL
# MAGIC ) USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Execução e verificação de idempotência
# MAGIC
# MAGIC `rebuild_silver=nao` processa somente versões Bronze novas. Para comprovar a idempotência, depois da primeira carga escolha a mesma `fonte`, defina `rebuild_silver=sim` e execute novamente: o notebook relê a Bronze completa, executa o `MERGE` real e exibe inserções, atualizações, exclusões e total de linhas afetadas. Sem dados ou revisões novas, o resultado esperado é **0 linhas afetadas**. Esse modo não apaga nem sobrescreve a tabela.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import types as T

dbutils.widgets.dropdown(
    "fonte",
    "ibge",
    ["ibge", "bcb", "cepea"],
    "Fonte cujos dados Bronze serão convertidos para Silver",
)
dbutils.widgets.dropdown(
    "rebuild_silver",
    "nao",
    ["sim", "nao"],
    "Reler Bronze completa (sim para reconstrução ou prova de idempotência)",
)
dbutils.widgets.dropdown(
    "validar_gold",
    "nao",
    ["sim", "nao"],
    "Conferir somas Gold/Silver depois de atualizar a Gold",
)
FONTE = dbutils.widgets.get("fonte")
REBUILD_SILVER = dbutils.widgets.get("rebuild_silver") == "sim"
VALIDAR_GOLD = dbutils.widgets.get("validar_gold") == "sim"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Contrato e decisão de escopo
# MAGIC
# MAGIC - **IBGE:** uma linha por `(codigo_uf, ano_safra)`; mantém registros com códigos numéricos e ano igual à partição, descartando cabeçalhos e anos divergentes.
# MAGIC - **BCB:** uma linha por `(series_id, data_referencia)`; mantém as séries 11/Selic, 12/CDI e 10813/PTAX. IDs nulos seguem para a contagem de DQ; outros IDs ficam fora da Silver.
# MAGIC - **CEPEA:** uma linha por `(indicador, data_referencia)`; mantém datas entre `2016-03-01` e `2026-02-28`.
# MAGIC
# MAGIC Quando há linhas a processar, cada função imprime a contagem da Bronze no lote, dentro e fora do escopo. Com `rebuild_silver=sim`, o lote inclui a Bronze completa; no modo incremental, conta somente as mudanças selecionadas.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tratamento das violações
# MAGIC
# MAGIC As violações de chave, faixa numérica e data futura são contadas antes do `MERGE`. Linhas inválidas são excluídas da Silver e não fazem o Job falhar nem recebem uma marca. Chaves repetidas são contadas como todas as linhas pertencentes a grupos repetidos; `latest_version` mantém a captura mais recente, com desempate por ingestão e arquivo. No CEPEA, preço zero ou negativo continua válido quando conversível.

# COMMAND ----------

def add_missing_columns(table_name, columns):
    existing_columns = set(spark.table(table_name).columns)
    for column_name, data_type in columns:
        if column_name not in existing_columns:
            spark.sql(
                f"ALTER TABLE {table_name} "
                f"ADD COLUMNS ({column_name} {data_type})"
            )
            existing_columns.add(column_name)


for silver_table in (
    "`agro-soja`.silver.ibge_pam_soja",
    "`agro-soja`.silver.bcb_sgs",
    "`agro-soja`.silver.cepea_soja_paranagua",
):
    add_missing_columns(silver_table, [("_source_captured_at", "TIMESTAMP")])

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


def contar_chaves_duplicadas(df, chaves):
    chaves_duplicadas = (
        df.groupBy(*chaves)
        .count()
        .filter(F.col("count") > 1)
        .select(*chaves)
    )
    linhas_duplicadas = df.join(chaves_duplicadas, chaves, "left_semi").count()
    print(
        f"chave repetida ({' + '.join(chaves)}): "
        f"{linhas_duplicadas} linhas pertencentes a chaves repetidas"
    )


def bronze_changes(source_id, table_name):
    latest = spark.sql(f"DESCRIBE HISTORY {table_name} LIMIT 1").first()
    current_version = int(latest["version"])
    progress = (
        spark.table("`agro-soja`.silver.processed_bronze_versions")
        .filter(F.col("source_id") == source_id)
        .select("last_processed_version")
        .first()
    )
    if REBUILD_SILVER or progress is None:
        changes = spark.table(table_name)
    elif current_version <= progress["last_processed_version"]:
        changes = spark.table(table_name).limit(0)
    else:
        identifier = table_name
        changes = (
            spark.sql(f"""
                SELECT * FROM table_changes(
                  '{identifier}',
                  {progress["last_processed_version"] + 1},
                  {current_version}
                )
            """)
            .filter(F.col("_change_type").isin("insert", "update_postimage"))
            .drop("_change_type", "_commit_version", "_commit_timestamp")
        )
    pending = (
        changes.select(F.col("_source_file").alias("source_file"))
        .where(F.col("source_file").isNotNull())
        .distinct()
    )
    return changes, pending, current_version


def mark_files_processed(source_id, files_df):
    if files_df.limit(1).count():
        files_df.select(
            F.lit(source_id).alias("source_id"),
            F.col("source_file"),
            F.current_timestamp().alias("processed_at"),
        ).distinct().createOrReplaceTempView("processed_files_update")
        spark.sql("""
            MERGE INTO `agro-soja`.silver.processed_source_files AS t
            USING processed_files_update AS s
            ON t.source_id = s.source_id AND t.source_file = s.source_file
            WHEN NOT MATCHED THEN INSERT *
        """)


def mark_bronze_version(source_id, version):
    (
        spark.createDataFrame(
            [(source_id, version)],
            ["source_id", "last_processed_version"],
        )
        .withColumn("processed_at", F.current_timestamp())
        .createOrReplaceTempView("bronze_version_update")
    )
    spark.sql("""
        MERGE INTO `agro-soja`.silver.processed_bronze_versions AS t
        USING bronze_version_update AS s
        ON t.source_id = s.source_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


def latest_version(df, keys):
    from pyspark.sql import Window

    tied_versions = (
        df.groupBy(*keys, "_source_captured_at", "_ingested_at")
        .agg(F.countDistinct("_source_version").alias("versions"))
        .filter(F.col("versions") > 1)
        .limit(1)
        .count()
    )
    if tied_versions:
        raise ValueError(
            "Versões conflitantes da mesma chave têm o mesmo timestamp de captura."
        )
    window = Window.partitionBy(*keys).orderBy(
        F.col("_source_captured_at").desc_nulls_last(),
        F.col("_ingested_at").desc_nulls_last(),
        F.col("_source_file").desc_nulls_last(),
    )
    return (
        df.withColumn("_version_rank", F.row_number().over(window))
        .filter(F.col("_version_rank") == 1)
        .drop("_version_rank")
    )


def exibir_metricas_merge(table_name, source_name):
    operacao = spark.sql(
        f"DESCRIBE HISTORY {table_name} LIMIT 1"
    ).first()
    if operacao is None or operacao["operation"] != "MERGE":
        raise RuntimeError(
            f"Esperava encontrar o MERGE mais recente de {table_name}."
        )
    metricas = operacao["operationMetrics"] or {}

    def ler_metrica(nome):
        valor = metricas.get(nome)
        if valor is None:
            raise RuntimeError(
                f"Métrica Delta {nome} ausente no MERGE de {table_name}."
            )
        try:
            return int(valor)
        except (TypeError, ValueError) as erro:
            raise RuntimeError(
                f"Métrica Delta {nome} inválida no MERGE de {table_name}: "
                f"{valor!r}"
            ) from erro

    inseridas = ler_metrica("numTargetRowsInserted")
    atualizadas = ler_metrica("numTargetRowsUpdated")
    removidas = ler_metrica("numTargetRowsDeleted")
    afetadas = inseridas + atualizadas + removidas
    print(
        f"{source_name} MERGE: {afetadas} linhas afetadas "
        f"(inseridas={inseridas}, atualizadas={atualizadas}, "
        f"removidas={removidas})"
    )
    display(spark.createDataFrame(
        [(afetadas, inseridas, atualizadas, removidas)],
        [
            "linhas_afetadas",
            "linhas_inseridas",
            "linhas_atualizadas",
            "linhas_removidas",
        ],
    ))


def silver_ibge():
    bronze, changed_files, bronze_version = bronze_changes(
        "ibge", "`agro-soja`.bronze.ibge_pam_soja_raw"
    )
    if changed_files.limit(1).count() == 0:
        mark_bronze_version("ibge", bronze_version)
        print("IBGE Silver: nenhum commit Bronze novo; processamento ignorado.")
        return
    total_bronze = bronze.count()
    dados_no_escopo = bronze.filter(
        F.col("D1C").rlike(r"^\d+$")
        & F.col("D2C").rlike(r"^\d+$")
        & F.col("D3C").rlike(r"^\d{4}$")
        & (F.col("D3C") == F.col("ano").cast("string"))
    )
    total_no_escopo = dados_no_escopo.count()
    print(
        "Escopo IBGE: "
        f"Bronze no lote={total_bronze} linhas, "
        f"dentro do escopo={total_no_escopo}, "
        f"fora do escopo={total_bronze - total_no_escopo} "
        "(cabeçalho, códigos não numéricos ou ano divergente da partição)"
    )

    fonte_bruta = (dados_no_escopo
        .select(
            F.col("D1C").cast("string").alias("codigo_uf"),
            F.col("D1N").alias("uf"),
            F.col("D3C").cast("int").alias("ano_safra"),
            F.col("D2C").cast("string").alias("variavel"),
            F.col("V").cast("string").alias("valor_original"),
            F.col("_ingested_at"),
            F.col("_source_file"),
            F.to_timestamp(F.col("_source_captured_at")).alias("_source_captured_at"),
        ))
    fonte_com_valor = fonte_bruta.withColumn(
        "valor",
        F.when(
            F.trim(F.col("valor_original")).isin("-", "--"),
            F.lit(0).cast("decimal(18,3)"),
        ).otherwise(
            F.expr(
                "try_cast(regexp_replace(valor_original, ',', '.') AS DECIMAL(18,3))"
            )
        ),
    )
    valores_nao_numericos = fonte_com_valor.filter(F.col("valor").isNull())
    total_nao_numericos = valores_nao_numericos.count()
    print(
        "Valores PAM sem número (convertidos para NULL e excluídos pela DQ): "
        f"{total_nao_numericos} registros"
    )
    if total_nao_numericos:
        display(valores_nao_numericos.groupBy("valor_original").count())
    fonte = fonte_com_valor.drop("valor_original")

    pivotado = (fonte.groupBy(
            "codigo_uf","uf","ano_safra","_ingested_at","_source_file",
            "_source_captured_at"
        ).pivot("variavel", ["214","215","216","112"]).agg(F.first("valor"))
        .withColumnRenamed("214","quantidade_ton")
        .withColumnRenamed("215","valor_producao_mil_reais")
        .withColumnRenamed("216","area_colhida_ha")
        .withColumnRenamed("112","rendimento_kg_ha")
    )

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

    distribuicao = pivotado.agg(
        F.min("quantidade_ton").alias("quantidade_min"),
        F.max("quantidade_ton").alias("quantidade_max"),
        F.min("area_colhida_ha").alias("area_min"),
        F.max("area_colhida_ha").alias("area_max"),
        F.min("rendimento_kg_ha").alias("rendimento_min"),
        F.max("rendimento_kg_ha").alias("rendimento_max"),
    ).first()
    print(
        "Distribuição observada IBGE no lote: "
        f"quantidade_ton={distribuicao.quantidade_min}..{distribuicao.quantidade_max}, "
        f"area_colhida_ha={distribuicao.area_min}..{distribuicao.area_max}, "
        f"rendimento_kg_ha={distribuicao.rendimento_min}..{distribuicao.rendimento_max}"
    )

    fora_intervalo = (
        F.col("quantidade_ton").isNull()
        | ~F.col("quantidade_ton").between(0, 100_000_000)
        | F.col("area_colhida_ha").isNull()
        | ~F.col("area_colhida_ha").between(0, 30_000_000)
        | F.col("rendimento_kg_ha").isNull()
        | ~F.col("rendimento_kg_ha").between(0, 6_000)
    )
    regras = [
        ("chave nula", F.col("codigo_uf").isNull() | F.col("ano_safra").isNull()),
        ("valores fora do intervalo plausível", fora_intervalo),
        ("ano futuro", F.col("ano_safra") > F.year(F.current_date())),
    ]
    contar_violacoes(pivotado, regras)
    contar_chaves_duplicadas(pivotado, ["codigo_uf", "ano_safra"])

    valida = (
        pivotado
        .filter(F.col("codigo_uf").isNotNull() & F.col("ano_safra").isNotNull())
        .filter(F.col("ano_safra") <= F.year(F.current_date()))
        .filter(~fora_intervalo)
    )
    valida = latest_version(valida, ["codigo_uf", "ano_safra"])

    valida.createOrReplaceTempView("ibge_silver_source")
    spark.sql("""
        MERGE INTO `agro-soja`.silver.ibge_pam_soja AS t
        USING ibge_silver_source AS s
        ON t.codigo_uf = s.codigo_uf
           AND t.ano_safra = s.ano_safra
        WHEN MATCHED AND t._source_version <> s._source_version
          AND (t._source_captured_at IS NULL
            OR s._source_captured_at > t._source_captured_at) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    exibir_metricas_merge(
        "`agro-soja`.silver.ibge_pam_soja", "IBGE"
    )
    mark_files_processed("ibge", changed_files)
    mark_bronze_version("ibge", bronze_version)

    chaves_processadas = valida.select(
        "codigo_uf", "ano_safra"
    ).distinct().count()
    print(f"IBGE Silver: chaves consideradas neste lote={chaves_processadas}")


def silver_bcb():
    bronze, changed_files, bronze_version = bronze_changes(
        "bcb", "`agro-soja`.bronze.bcb_sgs_raw"
    )
    if changed_files.limit(1).count() == 0:
        mark_bronze_version("bcb", bronze_version)
        print("BCB Silver: nenhum commit Bronze novo; processamento ignorado.")
        return
    serie_id = F.col("series_id").cast("string")
    ids_configurados = serie_id.isin("11", "12", "10813")
    ids_nulos = F.col("series_id").isNull()
    contagens_escopo = bronze.agg(
        F.count("*").alias("total_bronze"),
        F.sum(F.when(ids_configurados, 1).otherwise(0)).alias(
            "series_configuradas"
        ),
        F.sum(F.when(ids_nulos, 1).otherwise(0)).alias("ids_nulos"),
    ).first()
    total_bronze = contagens_escopo["total_bronze"]
    total_no_escopo = contagens_escopo["series_configuradas"] or 0
    total_ids_nulos = contagens_escopo["ids_nulos"] or 0
    dados_para_validacao = bronze.filter(
        ids_configurados | ids_nulos
    )
    print(
        "Escopo BCB: "
        f"Bronze no lote={total_bronze} linhas, "
        f"séries configuradas={total_no_escopo}, "
        f"IDs nulos para DQ={total_ids_nulos}, "
        f"IDs fora do escopo={total_bronze - total_no_escopo - total_ids_nulos} "
        "(Silver inclui as séries 11/Selic, 12/CDI e 10813/PTAX; "
        "IDs nulos seguem para a contagem de qualidade)"
    )
    nomes = F.create_map(
        F.lit("11"), F.lit("selic"),
        F.lit("12"), F.lit("cdi"),
        F.lit("10813"), F.lit("ptax_venda"),
    )
    fonte = (dados_para_validacao
        .select(
            F.col("series_id").cast("string").alias("series_id"),
            F.expr(
                "CAST(try_to_timestamp(data, 'dd/MM/yyyy') AS DATE)"
            ).alias("data_referencia"),
            F.expr(
                "try_cast(regexp_replace(CAST(valor AS STRING), ',', '.') "
                "AS DECIMAL(18,6))"
            ).alias("valor"),
            F.col("_ingested_at"),
            F.col("_source_file"),
            F.to_timestamp(F.col("_source_captured_at")).alias("_source_captured_at"),
        )
        .withColumn("serie_nome", nomes[F.col("series_id")])
        .withColumn("_source_version",
            F.sha2(F.concat_ws("|",F.col("series_id"),F.col("data_referencia").cast("string"),F.col("valor").cast("string")),256))
    )

    distribuicoes = (
        fonte.groupBy("series_id")
        .agg(
            F.count("*").alias("linhas"),
            F.min("valor").alias("valor_min"),
            F.max("valor").alias("valor_max"),
        )
        .orderBy("series_id")
        .collect()
    )
    for distribuicao in distribuicoes:
        print(
            f"Distribuição observada BCB no lote, série {distribuicao.series_id}: "
            f"{distribuicao.linhas} linhas, "
            f"valor={distribuicao.valor_min}..{distribuicao.valor_max}"
        )

    fora_intervalo = (
        F.col("valor").isNull()
        | ((F.col("series_id") == "10813") & ~F.col("valor").between(0.01, 20))
        | (F.col("series_id").isin("11", "12") & ~F.col("valor").between(-1, 1))
    )
    regras = [
        ("chave nula", F.col("series_id").isNull() | F.col("data_referencia").isNull()),
        ("valor fora do intervalo plausível", fora_intervalo),
        ("data futura", F.col("data_referencia") > F.current_date()),
    ]
    contar_violacoes(fonte, regras)
    contar_chaves_duplicadas(fonte, ["series_id", "data_referencia"])

    valida = (fonte
        .filter(F.col("series_id").isNotNull() & F.col("data_referencia").isNotNull())
        .filter(F.col("data_referencia") <= F.current_date())
        .filter(~fora_intervalo)
    )
    valida = latest_version(valida, ["series_id", "data_referencia"])
    valida.createOrReplaceTempView("bcb_silver_source")
    spark.sql("""
        MERGE INTO `agro-soja`.silver.bcb_sgs AS t
        USING bcb_silver_source AS s
        ON t.series_id = s.series_id
           AND t.data_referencia = s.data_referencia
        WHEN MATCHED AND t._source_version <> s._source_version
          AND (t._source_captured_at IS NULL
            OR s._source_captured_at > t._source_captured_at) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    exibir_metricas_merge("`agro-soja`.silver.bcb_sgs", "BCB")
    mark_files_processed("bcb", changed_files)
    mark_bronze_version("bcb", bronze_version)

    chaves_processadas = valida.select(
        "series_id", "data_referencia"
    ).distinct().count()
    print(f"BCB Silver: chaves consideradas neste lote={chaves_processadas}")


# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver CEPEA/ESALQ Paranaguá (ID 92)
# MAGIC **Grão:** `(indicador, data_referencia)`, uma observação diária em R$/saca de 60 kg. O escopo inclui as safras 2016–2025: `2016-03-01` a `2026-02-28`; a contagem Bronze dentro e fora do período é impressa antes da DQ.
# MAGIC **Inspeção da fonte (09/12/2026):** o XLS oficial respondeu HTTP 200; no período havia 2.494 datas, preços entre R$ 64,25 e R$ 207,14, sem zeros ou negativos. A execução calcula e imprime novamente mínimo, máximo, zeros e negativos a partir do Bronze.
# MAGIC **Decisões de DQ:** conta chaves nulas, preços BRL não convertíveis, capturas não convertíveis, datas futuras e linhas de chaves repetidas. Registros fora do escopo ou com chave/preço BRL/captura inválidos ou data futura ficam fora da Silver; para duplicatas válidas, mantém-se a captura mais recente. **Não existe filtro de preço positivo**: valores negativos e zero são preservados se forem numéricos. As violações são contadas no log antes das exclusões/deduplicação.
# MAGIC O `MERGE` usa indicador + data e só atualiza quando `_source_version` muda e a captura de origem é mais nova. As métricas Delta são exibidas no fim. Para executar o segundo `MERGE` e comprovar idempotência, use `rebuild_silver=sim`; sem revisões, o esperado é 0 linhas afetadas.

# COMMAND ----------

def silver_cepea():
    bronze, changed_files, bronze_version = bronze_changes(
        "cepea", "`agro-soja`.bronze.cepea_soja_paranagua_raw"
    )
    if changed_files.limit(1).count() == 0:
        mark_bronze_version("cepea", bronze_version)
        print("CEPEA Silver: nenhum commit Bronze novo; processamento ignorado.")
        return
    total_bronze = bronze.count()
    fonte = (
        bronze.select(
            F.expr("try_cast(data_referencia AS DATE)").alias("data_referencia"),
            F.col("indicador").cast("string").alias("indicador"),
            F.expr("try_cast(valor_brl_saca60kg AS DECIMAL(18,2))").alias(
                "valor_brl_saca60kg"
            ),
            F.expr("try_cast(valor_usd_saca60kg AS DECIMAL(18,2))").alias(
                "valor_usd_saca60kg"
            ),
            F.expr("try_cast(capturado_em AS TIMESTAMP)").alias("capturado_em"),
            F.expr("try_cast(capturado_em AS TIMESTAMP)").alias(
                "_source_captured_at"
            ),
            F.col("_ingested_at"),
            F.col("_source_file"),
        )
        .withColumn(
            "_source_version",
            F.sha2(
                F.concat_ws(
                    "|",
                    F.col("data_referencia").cast("string"),
                    F.col("indicador"),
                    F.col("valor_brl_saca60kg").cast("string"),
                    F.col("valor_usd_saca60kg").cast("string"),
                ),
                256,
            ),
        )
    )

    inicio_escopo = F.lit("2016-03-01").cast("date")
    fim_escopo = F.lit("2026-02-28").cast("date")
    dentro_escopo = F.col("data_referencia").between(inicio_escopo, fim_escopo)
    fora_escopo = fonte.filter(~F.coalesce(dentro_escopo, F.lit(False))).count()
    fonte_escopo = fonte.filter(dentro_escopo)
    print(
        "Escopo CEPEA/ESALQ Paranaguá: "
        f"Bronze no lote={total_bronze} linhas, "
        f"no período={fonte_escopo.count()}, "
        f"fora do período ou sem data={fora_escopo} "
        "(2016-03-01 a 2026-02-28, safras 2016–2025)"
    )
    distribuicao = fonte_escopo.agg(
        F.count("*").alias("linhas"),
        F.min("valor_brl_saca60kg").alias("menor_preco_observado"),
        F.max("valor_brl_saca60kg").alias("maior_preco_observado"),
        F.sum(F.when(F.col("valor_brl_saca60kg") < 0, 1).otherwise(0))
        .alias("precos_negativos"),
        F.sum(F.when(F.col("valor_brl_saca60kg") == 0, 1).otherwise(0))
        .alias("precos_zero"),
    ).first()
    print(
        "Distribuição observada em Bronze no escopo: "
        f"linhas={distribuicao.linhas}, "
        f"mínimo={distribuicao.menor_preco_observado}, "
        f"máximo={distribuicao.maior_preco_observado}, "
        f"negativos={distribuicao.precos_negativos or 0}, "
        f"zeros={distribuicao.precos_zero or 0}"
    )

    regras = [
        (
            "chave nula (data ou indicador)",
            F.col("data_referencia").isNull() | F.col("indicador").isNull(),
        ),
        ("preço BRL não convertível para DECIMAL(18,2)", F.col("valor_brl_saca60kg").isNull()),
        ("captura não convertível para TIMESTAMP", F.col("capturado_em").isNull()),
        ("data futura", F.col("data_referencia") > F.current_date()),
    ]
    contar_violacoes(fonte, regras)
    contar_chaves_duplicadas(fonte_escopo, ["indicador", "data_referencia"])

    valida = (
        fonte_escopo.filter(F.col("data_referencia").isNotNull())
        .filter(F.col("indicador").isNotNull())
        .filter(F.col("valor_brl_saca60kg").isNotNull())
        .filter(F.col("capturado_em").isNotNull())
        .filter(F.col("data_referencia") <= F.current_date())
    )
    valida = latest_version(valida, ["indicador", "data_referencia"])
    valida.createOrReplaceTempView("cepea_silver_source")
    spark.sql("""
        MERGE INTO `agro-soja`.silver.cepea_soja_paranagua AS t
        USING cepea_silver_source AS s
        ON t.indicador = s.indicador
           AND t.data_referencia = s.data_referencia
        WHEN MATCHED AND t._source_version <> s._source_version
          AND (t._source_captured_at IS NULL
            OR s._source_captured_at > t._source_captured_at) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    exibir_metricas_merge(
        "`agro-soja`.silver.cepea_soja_paranagua", "CEPEA"
    )
    mark_files_processed("cepea", changed_files)
    mark_bronze_version("cepea", bronze_version)

    total_chaves_validas = valida.select(
        "indicador", "data_referencia"
    ).distinct().count()
    print(
        f"conferência Silver/Bronze CEPEA: "
        f"chaves válidas após DQ={total_chaves_validas}, "
        f"arquivos no lote={changed_files.count()}"
    )
if FONTE == "ibge":
    silver_ibge()
elif FONTE == "bcb":
    silver_bcb()
else:
    silver_cepea()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência das somas Gold contra Silver
# MAGIC
# MAGIC A Gold é uma etapa posterior à Silver no Job. Depois de o Job atualizar a Gold, execute novamente este notebook com `validar_gold=sim` para conferir as somas e as contagens no escopo de cada tabela. O padrão `nao` evita comparar a Silver atualizada com resultados Gold de uma execução anterior.

# COMMAND ----------

if VALIDAR_GOLD:
    silver_ibge_total = spark.sql("""
        SELECT
          SUM(s.valor_producao_mil_reais * 1000) AS soma_valor_producao,
          COUNT(*) AS linhas
        FROM `agro-soja`.silver.ibge_pam_soja s
        INNER JOIN `agro-soja`.gold.dim_calendario_colheita_soja d
          ON d.uf = s.uf_sigla
    """).first()
    gold_ibge_total = spark.sql("""
        SELECT
          SUM(valor_producao_mil_reais * 1000) AS soma_valor_producao,
          COUNT(*) AS linhas
        FROM `agro-soja`.gold.kpi_receita_por_hectare_safra
    """).first()

    silver_ibge_values = (
        silver_ibge_total.soma_valor_producao,
        silver_ibge_total.linhas,
    )
    gold_ibge_values = (
        gold_ibge_total.soma_valor_producao,
        gold_ibge_total.linhas,
    )
    print("Conferência Gold/Silver IBGE (UFs mapeadas no calendário)")
    print(
        f"  Silver soma={silver_ibge_values[0]}, linhas={silver_ibge_values[1]}"
    )
    print(f"  Gold   soma={gold_ibge_values[0]}, linhas={gold_ibge_values[1]}")
    if silver_ibge_values != gold_ibge_values:
        raise ValueError(
            "A conferência Gold/Silver IBGE falhou: soma do valor de produção "
            "ou quantidade de linhas divergente."
        )

    silver_cepea_total = spark.sql("""
        SELECT
          SUM(valor_brl_saca60kg) AS soma_precos,
          COUNT(*) AS cotacoes
        FROM `agro-soja`.silver.cepea_soja_paranagua
        WHERE indicador = 'CEPEA/ESALQ - PARANAGUÁ'
          AND data_referencia >= DATE '2016-03-01'
          AND data_referencia < DATE '2026-03-01'
    """).first()
    gold_cepea_total = spark.sql("""
        SELECT
          SUM(soma_precos_diarios_brl_saca60kg) AS soma_precos,
          SUM(dias_com_cotacao) AS cotacoes
        FROM `agro-soja`.gold.kpi_comercializacao_soja_mensal
    """).first()

    silver_cepea_values = (
        silver_cepea_total.soma_precos,
        silver_cepea_total.cotacoes,
    )
    gold_cepea_values = (
        gold_cepea_total.soma_precos,
        gold_cepea_total.cotacoes,
    )
    print("Conferência Gold/Silver CEPEA (safras 2016–2025)")
    print(
        f"  Silver soma={silver_cepea_values[0]}, "
        f"cotações={silver_cepea_values[1]}"
    )
    print(
        f"  Gold   soma={gold_cepea_values[0]}, "
        f"cotações={gold_cepea_values[1]}"
    )
    if silver_cepea_values != gold_cepea_values:
        raise ValueError(
            "A conferência Gold/Silver CEPEA falhou: soma dos preços ou "
            "quantidade de cotações divergente."
        )

    silver_bcb_totals = spark.sql("""
        SELECT
          series_id,
          SUM(valor) AS soma_valores,
          COUNT(*) AS observacoes
        FROM `agro-soja`.silver.bcb_sgs
        WHERE series_id IN ('11', '12', '10813')
        GROUP BY series_id
    """).collect()
    gold_bcb_totals = spark.sql("""
        SELECT
          series_id,
          SUM(soma_valores_diarios) AS soma_valores,
          SUM(observacoes) AS observacoes
        FROM `agro-soja`.gold.kpi_bcb_mensal
        GROUP BY series_id
    """).collect()
    silver_bcb_by_series = {
        row.series_id: (row.soma_valores, row.observacoes)
        for row in silver_bcb_totals
    }
    gold_bcb_by_series = {
        row.series_id: (row.soma_valores, row.observacoes)
        for row in gold_bcb_totals
    }

    print("Conferência Gold/Silver BCB (séries 11/Selic, 12/CDI e 10813/PTAX)")
    bcb_divergencias = []
    for series_id in sorted(set(silver_bcb_by_series) | set(gold_bcb_by_series)):
        silver_values = silver_bcb_by_series.get(series_id)
        gold_values = gold_bcb_by_series.get(series_id)
        print(
            f"  série={series_id}: "
            f"Silver soma/observações={silver_values}, "
            f"Gold soma/observações={gold_values}"
        )
        if silver_values != gold_values:
            bcb_divergencias.append(series_id)
    if bcb_divergencias:
        raise ValueError(
            "A conferência Gold/Silver BCB falhou nas séries: "
            + ", ".join(bcb_divergencias)
        )
