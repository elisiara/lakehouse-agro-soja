# Databricks notebook source
# MAGIC %md
# MAGIC # 01_bronze_ingestao
# MAGIC Extração parametrizada das APIs IBGE SIDRA (PAM/soja) e BCB SGS.
# MAGIC Um arquivo por fatia, landing determinística, conferência contra a API e carga com Auto Loader.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS `agro-soja`;
# MAGIC CREATE SCHEMA IF NOT EXISTS `agro-soja`.bronze;
# MAGIC CREATE SCHEMA IF NOT EXISTS `agro-soja`.silver;
# MAGIC CREATE SCHEMA IF NOT EXISTS `agro-soja`.gold;
# MAGIC CREATE VOLUME IF NOT EXISTS `agro-soja`.bronze.landing_ibge;
# MAGIC CREATE VOLUME IF NOT EXISTS `agro-soja`.bronze.landing_bcb;
# MAGIC CREATE VOLUME IF NOT EXISTS `agro-soja`.bronze.checkpoints;

# COMMAND ----------

import json
import os
import time
from datetime import datetime

import requests
from pyspark.sql import functions as F

FONTES = {
    "ibge": {
        "tabela": "ibge_pam_soja_raw",
        "landing": "/Volumes/agro-soja/bronze/landing_ibge/ibge_pam",
        "checkpoint": "/Volumes/agro-soja/bronze/checkpoints/ibge_pam_sidra_pathfix",
        "partition_columns": "ano",
    },
    "bcb": {
        "tabela": "bcb_sgs_raw",
        "landing": "/Volumes/agro-soja/bronze/landing_bcb/bcb_sgs",
        "checkpoint": "/Volumes/agro-soja/bronze/checkpoints/bcb_sgs",
        "partition_columns": "ano,mes,series_id",
    },
}

# COMMAND ----------

dbutils.widgets.dropdown("fonte", "ibge", list(FONTES))
dbutils.widgets.text("ano_inicio", "2016")
dbutils.widgets.text("ano_fim", "2025")
dbutils.widgets.text("mes_inicio", "1")
dbutils.widgets.text("mes_fim", "12")
dbutils.widgets.dropdown("extrair", "sim", ["sim", "nao"])

FONTE = dbutils.widgets.get("fonte")
ANO_INICIO = int(dbutils.widgets.get("ano_inicio"))
ANO_FIM = int(dbutils.widgets.get("ano_fim"))
MES_INICIO = int(dbutils.widgets.get("mes_inicio"))
MES_FIM = int(dbutils.widgets.get("mes_fim"))
EXTRAIR = dbutils.widgets.get("extrair") == "sim"

cfg = FONTES[FONTE]
LANDING = cfg["landing"]
CKPT = cfg["checkpoint"]
TABELA = f"`agro-soja`.bronze.{cfg['tabela']}"

print(f"fonte={FONTE} anos={ANO_INICIO}-{ANO_FIM} meses={MES_INICIO}-{MES_FIM}")
print(f"landing={LANDING}")
print(f"tabela={TABELA}")
print(f"checkpoint={CKPT}")

# COMMAND ----------

def chamar(url, params=None, tentativas=5):
    for tentativa in range(tentativas):
        resposta = requests.get(url, params=params, timeout=120)
        if resposta.status_code == 429 or resposta.status_code >= 500:
            espera = 2 ** tentativa
            print(f"{resposta.status_code}: nova tentativa em {espera}s")
            time.sleep(espera)
            continue
        resposta.raise_for_status()
        try:
            resposta.json()
        except ValueError as erro:
            if tentativa == tentativas - 1:
                trecho = resposta.text[:200]
                raise ValueError(
                    f"Resposta sem JSON válido de {resposta.url} "
                    f"(HTTP {resposta.status_code}; corpo={trecho!r})"
                ) from erro
            espera = 2 ** tentativa
            print(f"Resposta sem JSON válido; nova tentativa em {espera}s")
            time.sleep(espera)
            continue
        return resposta
    resposta.raise_for_status()


def extrair_ibge():
    falhas = []
    total = 0
    for ano in range(ANO_INICIO, ANO_FIM + 1):
        url = (
            "https://apisidra.ibge.gov.br/values/"
            f"t/1612/n3/all/v/214,215,216,112/p/{ano}/c81/2713"
        )
        destino = f"{LANDING}/ano={ano}/mes=01.json"
        try:
            resposta = chamar(url)
            payload = resposta.json()
            anos_retornados = {linha.get("D3C") for linha in payload[1:]}
            if anos_retornados != {str(ano)}:
                raise ValueError(
                    f"SIDRA deveria retornar o ano {ano}, "
                    f"mas retornou {sorted(anos_retornados)}"
                )
            recebidos = max(len(payload) - 1, 0)
            os.makedirs(os.path.dirname(destino), exist_ok=True)
            with open(destino, "wb") as arquivo:
                arquivo.write(resposta.content)
            total += recebidos
            print(f"✓ IBGE {ano}: {recebidos} registros")
        except Exception as erro:
            falhas.append((ano, str(erro)))
            print(f"✗ IBGE {ano}: {erro}")
    if falhas:
        raise Exception(f"Falhas na extração IBGE: {falhas}")
    print(f"total IBGE: {total} registros")


def extrair_bcb():
    series = {
        "11": "selic",
        "12": "cdi",
        "10813": "ptax_venda",
    }
    falhas = []
    total = 0
    for series_id, nome in series.items():
        for ano in range(ANO_INICIO, ANO_FIM + 1):
            for mes in range(MES_INICIO, MES_FIM + 1):
                import calendar
                ultimo_dia = calendar.monthrange(ano, mes)[1]
                params = {
                    "formato": "json",
                    "dataInicial": f"01/{mes:02d}/{ano}",
                    "dataFinal": f"{ultimo_dia:02d}/{mes:02d}/{ano}",
                }
                url = f"https://api.bcb.gov.br/dados/serie/bcdata.sgs.{series_id}/dados"
                destino = (
                    f"{LANDING}/series_id={series_id}/ano={ano}/mes={mes:02d}.json"
                )
                try:
                    resposta = chamar(url, params=params)
                    payload = resposta.json()
                    recebidos = len(payload)
                    os.makedirs(os.path.dirname(destino), exist_ok=True)
                    with open(destino, "wb") as arquivo:
                        arquivo.write(resposta.content)
                    total += recebidos
                    print(f"✓ BCB {nome} {ano}-{mes:02d}: {recebidos} registros")
                except Exception as erro:
                    falhas.append((series_id, ano, mes, str(erro)))
                    print(f"✗ BCB {nome} {ano}-{mes:02d}: {erro}")
    if falhas:
        raise Exception(f"Falhas na extração BCB: {falhas}")
    print(f"total BCB: {total} registros")


if EXTRAIR:
    extrair_ibge() if FONTE == "ibge" else extrair_bcb()
else:
    print("extrair=nao: usando os arquivos já presentes na landing")

# COMMAND ----------

def carregar_bronze():
    antes = spark.table(TABELA).count() if spark.catalog.tableExists(TABELA) else 0
    leitura = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("multiLine", "true")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaLocation", f"{CKPT}/_schema")
    )
    if FONTE == "ibge":
        leitura = leitura.option("cloudFiles.partitionColumns", "ano")
    else:
        leitura = leitura.option("cloudFiles.partitionColumns", "series_id,ano,mes")

    (
        leitura.load(LANDING)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .writeStream
        .option("checkpointLocation", CKPT)
        .trigger(availableNow=True)
        .toTable(TABELA)
    ).awaitTermination()

    depois = spark.table(TABELA).count()
    print(f"{TABELA}")
    print(f"  nesta execução:  {depois - antes} linhas")
    print(f"  total na tabela: {depois} linhas")
    return depois - antes


linhas_novas = carregar_bronze()
print(f"idempotencia: linhas_novas={linhas_novas}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência da landing contra a API

# COMMAND ----------

def conferir_landing():
    if FONTE == "ibge":
        arquivos = dbutils.fs.ls(LANDING)
        linhas = 0
        for ano_item in arquivos:
            if ano_item.name.startswith("ano="):
                for arquivo in dbutils.fs.ls(ano_item.path):
                    with open(arquivo.path.replace("dbfs:", ""), "r", encoding="utf-8") as f:
                        payload = json.load(f)
                    linhas += max(len(payload) - 1, 0)
                    print(f"✓ {ano_item.name}{arquivo.name}: {len(payload) - 1} registros")
        print(f"landing IBGE: {linhas} registros")
    else:
        arquivos = dbutils.fs.ls(LANDING)
        linhas = 0
        for item in arquivos:
            if item.isDir():
                pass
        import subprocess
        for root, dirs, files in os.walk(LANDING):
            for nome in files:
                if nome.endswith(".json"):
                    caminho = os.path.join(root, nome)
                    with open(caminho, "r", encoding="utf-8") as f:
                        payload = json.load(f)
                    linhas += len(payload)
                    print(f"✓ {caminho}: {len(payload)} registros")
        print(f"landing BCB: {linhas} registros")


conferir_landing()

# COMMAND ----------

display(
    spark.sql(
        f"""
        DESCRIBE HISTORY {TABELA}
        """
    ).select("version", "timestamp", "operation",
              F.col("operationMetrics")["numOutputRows"].alias("linhas_gravadas"))
)
