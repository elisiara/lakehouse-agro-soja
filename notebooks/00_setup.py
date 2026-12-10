# Databricks notebook source
# MAGIC %md
# MAGIC # 00_setup
# MAGIC Provisiona os recursos do Unity Catalog necessários para receber a planilha CEPEA.
# MAGIC Pode ser executado novamente sem recriar recursos existentes.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS `agro-soja`;
# MAGIC CREATE SCHEMA IF NOT EXISTS `agro-soja`.bronze;
# MAGIC CREATE VOLUME IF NOT EXISTS `agro-soja`.bronze.landing_cepea;

# COMMAND ----------

PASTA_ENTRADA_CEPEA = "/Volumes/agro-soja/bronze/landing_cepea/entrada"
if not dbutils.fs.mkdirs(PASTA_ENTRADA_CEPEA):
    raise RuntimeError(f"Não foi possível preparar a pasta {PASTA_ENTRADA_CEPEA}.")
print(f"Pasta de entrada CEPEA pronta: {PASTA_ENTRADA_CEPEA}")
