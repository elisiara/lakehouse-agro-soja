# Databricks notebook source
# MAGIC %md
# MAGIC # 00_setup
# MAGIC Provisiona o volume único `landing` no Unity Catalog e as pastas das fontes (`bcb`, `cepea`, `ibge`),
# MAGIC incluindo a pasta de entrada da planilha CEPEA.
# MAGIC Pode ser executado novamente sem recriar recursos existentes.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS `agro-soja`;
# MAGIC CREATE SCHEMA IF NOT EXISTS `agro-soja`.bronze;
# MAGIC CREATE VOLUME IF NOT EXISTS `agro-soja`.bronze.landing;

# COMMAND ----------

PASTA_ENTRADA_CEPEA = "/Volumes/agro-soja/bronze/landing/cepea/entrada"
PASTAS_LANDING = (
    "/Volumes/agro-soja/bronze/landing/bcb",
    "/Volumes/agro-soja/bronze/landing/cepea",
    PASTA_ENTRADA_CEPEA,
    "/Volumes/agro-soja/bronze/landing/cepea/paranagua/xls",
    "/Volumes/agro-soja/bronze/landing/cepea/paranagua/json",
    "/Volumes/agro-soja/bronze/landing/ibge",
)

for pasta in PASTAS_LANDING:
    if not dbutils.fs.mkdirs(pasta):
        raise RuntimeError(f"Não foi possível preparar a pasta {pasta}.")
    print(f"Pasta pronta: {pasta}")
