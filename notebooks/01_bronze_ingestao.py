# Databricks notebook source
# MAGIC %md
# MAGIC # 01_bronze_ingestao
# MAGIC Extração das APIs IBGE SIDRA (PAM/soja) e BCB SGS e da série XLS do CEPEA.
# MAGIC Landing versionada, conferência das fontes e carga com Auto Loader.

# COMMAND ----------

import importlib.util
from IPython import get_ipython

if importlib.util.find_spec("xlrd") is None:
    ipython = get_ipython()
    if ipython is None:
        raise RuntimeError("A instalação de xlrd requer um kernel IPython.")
    ipython.run_line_magic("pip", "install xlrd==2.0.1")

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS `agro-soja`;
# MAGIC CREATE SCHEMA IF NOT EXISTS `agro-soja`.bronze;
# MAGIC CREATE SCHEMA IF NOT EXISTS `agro-soja`.silver;
# MAGIC CREATE SCHEMA IF NOT EXISTS `agro-soja`.gold;
# MAGIC CREATE VOLUME IF NOT EXISTS `agro-soja`.bronze.landing_ibge;
# MAGIC CREATE VOLUME IF NOT EXISTS `agro-soja`.bronze.landing_bcb;
# MAGIC CREATE VOLUME IF NOT EXISTS `agro-soja`.bronze.landing_cepea;
# MAGIC CREATE VOLUME IF NOT EXISTS `agro-soja`.bronze.checkpoints;

# COMMAND ----------

import json
import os
import time
from datetime import date, datetime, timedelta, timezone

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
    "cepea": {
        "tabela": "cepea_soja_paranagua_raw",
        "landing": "/Volumes/agro-soja/bronze/landing_cepea/paranagua/json",
        "input_landing": "/Volumes/agro-soja/bronze/landing_cepea/entrada",
        "raw_landing": "/Volumes/agro-soja/bronze/landing_cepea/paranagua/xls",
        "checkpoint": "/Volumes/agro-soja/bronze/checkpoints/cepea_soja_paranagua",
        "partition_columns": "ano,mes",
    },
}

ARQUIVOS_EXTRAIDOS = []
TOTAL_FONTE = None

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
    global TOTAL_FONTE
    falhas = []
    total = 0
    ARQUIVOS_EXTRAIDOS.clear()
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
            ARQUIVOS_EXTRAIDOS.append(destino)
            total += recebidos
            print(f"✓ IBGE {ano}: {recebidos} registros")
        except Exception as erro:
            falhas.append((ano, str(erro)))
            print(f"✗ IBGE {ano}: {erro}")
    if falhas:
        raise Exception(f"Falhas na extração IBGE: {falhas}")
    TOTAL_FONTE = total
    print(f"total IBGE: {total} registros")


def extrair_bcb():
    global TOTAL_FONTE
    series = {
        "11": "selic",
        "12": "cdi",
        "10813": "ptax_venda",
    }
    falhas = []
    total = 0
    ARQUIVOS_EXTRAIDOS.clear()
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
                    ARQUIVOS_EXTRAIDOS.append(destino)
                    total += recebidos
                    print(f"✓ BCB {nome} {ano}-{mes:02d}: {recebidos} registros")
                except Exception as erro:
                    falhas.append((series_id, ano, mes, str(erro)))
                    print(f"✗ BCB {nome} {ano}-{mes:02d}: {erro}")
    if falhas:
        raise Exception(f"Falhas na extração BCB: {falhas}")
    TOTAL_FONTE = total
    print(f"total BCB: {total} registros")


def extrair_cepea():
    global TOTAL_FONTE
    import hashlib
    import math
    from decimal import Decimal

    import xlrd

    ARQUIVOS_EXTRAIDOS.clear()
    pasta_entrada = cfg["input_landing"]
    if not os.path.isdir(pasta_entrada):
        raise FileNotFoundError(
            f"Crie o diretório {pasta_entrada} no volume e envie o XLS CEPEA."
        )
    arquivos_xls = [
        os.path.join(pasta_entrada, nome)
        for nome in os.listdir(pasta_entrada)
        if nome.lower().endswith(".xls")
    ]
    if len(arquivos_xls) != 1:
        raise ValueError(
            f"Esperado exatamente um arquivo .xls em {pasta_entrada}; "
            f"encontrados {len(arquivos_xls)}."
        )
    caminho_entrada = arquivos_xls[0]
    with open(caminho_entrada, "rb") as arquivo:
        conteudo_xls = arquivo.read()
    if not conteudo_xls.startswith(bytes.fromhex("D0CF11E0A1B11AE1")):
        raise ValueError(f"Arquivo CEPEA não é uma planilha XLS válida: {caminho_entrada}")

    # O arquivo oficial tem índice CFB inconsistente, mas suas planilhas são legíveis.
    workbook = xlrd.open_workbook(
        file_contents=conteudo_xls,
        ignore_workbook_corruption=True,
    )
    cabecalho = None
    planilha = None
    for candidata in workbook.sheets():
        for indice_linha in range(min(candidata.nrows, 10)):
            valores = [
                str(valor).strip().lower()
                for valor in candidata.row_values(indice_linha)
            ]
            if "data" in valores and "à vista r$" in valores:
                planilha = candidata
                cabecalho = {
                    nome: valores.index(nome) for nome in valores if nome
                }
                indice_dados = indice_linha + 1
                break
        if planilha is not None:
            break
    if cabecalho is None:
        raise ValueError(
            "Cabeçalho Data/À vista R$ não encontrado nas planilhas CEPEA: "
            f"{workbook.sheet_names()}"
        )
    titulo = str(planilha.cell_value(0, 0)).strip().upper()
    nome_entrada = os.path.basename(caminho_entrada).upper()
    titulo_informa_outra_serie = (
        titulo not in ("", "DATA")
        and "PARANAGUÁ" not in titulo
        and "PARANAGUA" not in titulo
    )
    if titulo_informa_outra_serie or (
        titulo in ("", "DATA") and "CEPEA" not in nome_entrada
    ):
        raise ValueError(
            "O XLS carregado não identifica o indicador CEPEA/ESALQ "
            f"Paranaguá: título={titulo!r}, arquivo={nome_entrada!r}"
        )

    indice_data = cabecalho["data"]
    indice_brl = cabecalho["à vista r$"]
    indice_usd = cabecalho.get("à vista us$")
    data_inicio = date(ANO_INICIO, 3, 1)
    data_fim = date(ANO_FIM + 1, 3, 1) - timedelta(days=1)
    capturado_em = datetime.now(timezone.utc).isoformat(timespec="microseconds")
    por_mes = {}

    for indice_linha in range(indice_dados, planilha.nrows):
        linha = planilha.row_values(indice_linha)
        if not linha or linha[indice_data] in (None, ""):
            continue
        valor_data = linha[indice_data]
        if isinstance(valor_data, (int, float)):
            data_referencia = xlrd.xldate_as_datetime(
                valor_data, workbook.datemode
            ).date()
        else:
            data_referencia = datetime.strptime(
                str(valor_data).strip(), "%d/%m/%Y"
            ).date()
        if not data_inicio <= data_referencia <= data_fim:
            continue

        valor_brl = linha[indice_brl]
        if not isinstance(valor_brl, (int, float)) or not math.isfinite(valor_brl):
            raise ValueError(
                f"Preço CEPEA não numérico na data {data_referencia}: {valor_brl!r}"
            )
        valor_usd = (
            linha[indice_usd]
            if indice_usd is not None and indice_usd < len(linha)
            else None
        )
        registro = {
            "data_referencia": data_referencia.isoformat(),
            "valor_brl_saca60kg": str(Decimal(str(valor_brl)).quantize(Decimal("0.01"))),
            "valor_usd_saca60kg": (
                str(Decimal(str(valor_usd)).quantize(Decimal("0.01")))
                if isinstance(valor_usd, (int, float))
                else None
            ),
            "indicador": "CEPEA/ESALQ - PARANAGUÁ",
        }
        por_mes.setdefault((data_referencia.year, data_referencia.month), []).append(
            registro
        )

    if not por_mes:
        raise ValueError(
            f"A série CEPEA não retornou preços entre {data_inicio} e {data_fim}"
        )
    meses_esperados = {
        (ano, mes)
        for ano in range(ANO_INICIO, ANO_FIM + 2)
        for mes in range(1, 13)
        if date(ANO_INICIO, 3, 1)
        <= date(ano, mes, 1)
        <= date(ANO_FIM + 1, 2, 1)
    }
    meses_ausentes = meses_esperados - set(por_mes)
    if meses_ausentes:
        raise ValueError(
            "A planilha não cobre todos os meses das safras solicitadas; "
            f"ausentes={sorted(meses_ausentes)}"
        )

    os.makedirs(cfg["raw_landing"], exist_ok=True)
    hash_planilha = hashlib.sha256(conteudo_xls).hexdigest()
    caminho_xls = f"{cfg['raw_landing']}/cepea_soja_paranagua_{hash_planilha}.xls"
    if not os.path.exists(caminho_xls):
        with open(caminho_xls, "wb") as arquivo:
            arquivo.write(conteudo_xls)

    total = 0
    for (ano, mes), registros in sorted(por_mes.items()):
        registros.sort(key=lambda linha: linha["data_referencia"])
        hash_mes = hashlib.sha256(
            json.dumps(registros, sort_keys=True).encode("utf-8")
        ).hexdigest()
        destino = (
            f"{LANDING}/ano={ano}/mes={mes:02d}/"
            f"cepea_soja_{hash_mes}.json"
        )
        ARQUIVOS_EXTRAIDOS.append(destino)
        if os.path.exists(destino):
            continue
        payload = [
            {**registro, "capturado_em": capturado_em}
            for registro in registros
        ]
        os.makedirs(os.path.dirname(destino), exist_ok=True)
        with open(destino, "w", encoding="utf-8") as arquivo:
            json.dump(payload, arquivo, ensure_ascii=False)
        total += len(payload)
        print(f"✓ CEPEA Paranaguá {ano}-{mes:02d}: {len(payload)} registros")
    TOTAL_FONTE = sum(map(len, por_mes.values()))
    print(
        f"total CEPEA: {sum(map(len, por_mes.values()))} registros "
        f"({data_inicio} a {data_fim}), {total} registros em novos snapshots; "
        f"XLS bruto={caminho_xls}"
    )


if EXTRAIR:
    if FONTE == "ibge":
        extrair_ibge()
    elif FONTE == "bcb":
        extrair_bcb()
    else:
        extrair_cepea()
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
    elif FONTE == "bcb":
        leitura = leitura.option("cloudFiles.partitionColumns", "series_id,ano,mes")
    else:
        leitura = leitura.option("cloudFiles.partitionColumns", "ano,mes")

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
# MAGIC ## Conferência da landing contra a fonte

# COMMAND ----------

def conferir_landing():
    caminhos = list(ARQUIVOS_EXTRAIDOS)
    if not caminhos:
        caminhos = [
            os.path.join(root, nome)
            for root, _, nomes in os.walk(LANDING)
            for nome in nomes
            if nome.endswith(".json")
        ]
    linhas = 0
    for caminho in caminhos:
        with open(caminho, "r", encoding="utf-8") as arquivo:
            payload = json.load(arquivo)
        contagem = max(len(payload) - 1, 0) if FONTE == "ibge" else len(payload)
        linhas += contagem
        print(f"✓ {caminho}: {contagem} registros")
    print(f"landing {FONTE}: {linhas} registros")
    if TOTAL_FONTE is not None and linhas != TOTAL_FONTE:
        raise ValueError(
            f"Conferência {FONTE} falhou: fonte={TOTAL_FONTE}, landing={linhas}"
        )
    if TOTAL_FONTE is not None:
        print(f"conferência fonte/landing: fonte={TOTAL_FONTE}, landing={linhas}")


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
