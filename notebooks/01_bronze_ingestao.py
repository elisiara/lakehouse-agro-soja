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
# MAGIC CREATE VOLUME IF NOT EXISTS `agro-soja`.bronze.landing;
# MAGIC CREATE VOLUME IF NOT EXISTS `agro-soja`.bronze.checkpoints;
# MAGIC CREATE TABLE IF NOT EXISTS `agro-soja`.bronze.ingestion_checkpoints (
# MAGIC   source_id STRING NOT NULL,
# MAGIC   period_key STRING NOT NULL,
# MAGIC   strategy STRING NOT NULL,
# MAGIC   status STRING NOT NULL,
# MAGIC   run_started_at TIMESTAMP,
# MAGIC   last_success_at TIMESTAMP,
# MAGIC   last_reconciled_at TIMESTAMP,
# MAGIC   last_checked_at TIMESTAMP,
# MAGIC   file_hash STRING,
# MAGIC   pending_reconciliation BOOLEAN,
# MAGIC   failure_message STRING,
# MAGIC   updated_at TIMESTAMP NOT NULL
# MAGIC ) USING DELTA;
# MAGIC CREATE TABLE IF NOT EXISTS `agro-soja`.bronze.ingestion_run_history (
# MAGIC   run_id STRING NOT NULL,
# MAGIC   source_id STRING NOT NULL,
# MAGIC   period_key STRING NOT NULL,
# MAGIC   strategy STRING NOT NULL,
# MAGIC   status STRING NOT NULL,
# MAGIC   started_at TIMESTAMP,
# MAGIC   completed_at TIMESTAMP NOT NULL,
# MAGIC   records_count BIGINT,
# MAGIC   file_hash STRING,
# MAGIC   error_message STRING,
# MAGIC   api_requests BIGINT,
# MAGIC   elapsed_seconds DOUBLE
# MAGIC ) USING DELTA;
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

# MAGIC %run ./_incremental_utils

# COMMAND ----------

import json
import os
import time
import uuid
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import requests
from pyspark.sql import functions as F
from pyspark.sql import types as T


def add_missing_columns(table_name, columns):
    existing_columns = set(spark.table(table_name).columns)
    for column_name, data_type in columns:
        if column_name not in existing_columns:
            spark.sql(
                f"ALTER TABLE {table_name} "
                f"ADD COLUMNS (`{column_name}` {data_type})"
            )
            existing_columns.add(column_name)


add_missing_columns(
    "`agro-soja`.bronze.ingestion_run_history",
    [("api_requests", "BIGINT"), ("elapsed_seconds", "DOUBLE")],
)

FONTES = {
    "ibge": {
        "tabela": "ibge_pam_soja_raw",
        "landing": "/Volumes/agro-soja/bronze/landing/ibge",
        "checkpoint": "/Volumes/agro-soja/bronze/checkpoints/ibge_pam_landing",
        "partition_columns": "ano",
    },
    "bcb": {
        "tabela": "bcb_sgs_raw",
        "landing": "/Volumes/agro-soja/bronze/landing/bcb",
        "checkpoint": "/Volumes/agro-soja/bronze/checkpoints/bcb_sgs_landing",
        "partition_columns": "ano,mes,series_id",
    },
    "cepea": {
        "tabela": "cepea_soja_paranagua_raw",
        "landing": "/Volumes/agro-soja/bronze/landing/cepea/paranagua/json",
        "input_landing": "/Volumes/agro-soja/bronze/landing/cepea/entrada",
        "raw_landing": "/Volumes/agro-soja/bronze/landing/cepea/paranagua/xls",
        "checkpoint": "/Volumes/agro-soja/bronze/checkpoints/cepea_soja_paranagua_landing",
        "partition_columns": "ano,mes",
    },
}

ARQUIVOS_EXTRAIDOS = []
CONTAGENS_FONTE = {}
TOTAL_FONTE = None
CEPEA_RUN_CONTEXT = {}
API_REQUESTS = 0

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parâmetros desta execução
# MAGIC
# MAGIC A fonte selecionada determina automaticamente o caminho da landing, o
# MAGIC checkpoint e a tabela Bronze. Esses caminhos não são editáveis nos
# MAGIC widgets. Os demais parâmetros controlam o intervalo consultado e a
# MAGIC estratégia incremental; alguns se aplicam somente a determinadas fontes.
# MAGIC
# MAGIC | Widget | Uso |
# MAGIC | --- | --- |
# MAGIC | `fonte` | Define automaticamente landing, checkpoint e tabela Bronze: `ibge` → `landing/ibge` e `ibge_pam_soja_raw`; `bcb` → `landing/bcb` e `bcb_sgs_raw`; `cepea` → `landing/cepea/paranagua/json` e `cepea_soja_paranagua_raw`. |
# MAGIC | `ano_inicio`, `ano_fim` | Limites do período. IBGE usa anos civis; CEPEA usa safras de março a fevereiro; BCB usa anos civis. |
# MAGIC | `mes_inicio`, `mes_fim` | Limites mensais de consulta do BCB (1 a 12). Não alteram o intervalo de IBGE nem de CEPEA. |
# MAGIC | `lookback_meses` | Quantos meses recentes o BCB consulta novamente em cada execução. |
# MAGIC | `reconciliar_apos_dias` | Intervalo mínimo, em dias, para reconciliar períodos já carregados (IBGE e BCB). |
# MAGIC | `reprocessar_periodo` | Reprocessamento pontual: IBGE `AAAA`; BCB `AAAA-MM` ou `ID_DA_SERIE:AAAA-MM`; CEPEA `arquivo`. Deixe vazio para a execução incremental normal. |
# MAGIC | `reconciliar_historico` | Somente IBGE e BCB: `sim` força a reconciliação histórica; `nao` mantém a estratégia incremental configurada. |
# MAGIC | `extrair` | `sim` consulta a fonte e grava snapshots na landing (no CEPEA, lê o XLS enviado); `nao` reutiliza os arquivos já existentes na landing. |

# COMMAND ----------

dbutils.widgets.dropdown(
    "fonte",
    "ibge",
    list(FONTES),
    "Fonte (define landing, checkpoint e tabela Bronze)",
)
FONTE = dbutils.widgets.get("fonte")
NOW_UTC = datetime.now(timezone.utc)
dbutils.widgets.text(
    "ano_inicio",
    "2016",
    "Ano inicial (IBGE/BCB: ano civil; CEPEA: safra)",
)
dbutils.widgets.text(
    "ano_fim",
    str(NOW_UTC.year if FONTE == "bcb" else 2025),
    "Ano final (IBGE/BCB: ano civil; CEPEA: safra)",
)
dbutils.widgets.text(
    "mes_inicio",
    "1",
    "Mês inicial (somente BCB, de 1 a 12)",
)
dbutils.widgets.text(
    "mes_fim",
    str(NOW_UTC.month if FONTE == "bcb" else 12),
    "Mês final (somente BCB, de 1 a 12)",
)
dbutils.widgets.text(
    "lookback_meses",
    "2",
    "Meses recentes a reconsultar (somente BCB)",
)
dbutils.widgets.text(
    "reconciliar_apos_dias",
    "365",
    "Dias entre reconciliações de períodos carregados (IBGE/BCB)",
)
dbutils.widgets.text(
    "reprocessar_periodo",
    "",
    "Reprocessamento pontual (formato depende da fonte; vazio = normal)",
)
dbutils.widgets.dropdown(
    "reconciliar_historico",
    "nao",
    ["sim", "nao"],
    "Forçar reconciliação histórica (somente IBGE/BCB)",
)
dbutils.widgets.dropdown(
    "extrair",
    "sim",
    ["sim", "nao"],
    "Buscar a fonte e gravar snapshots na landing",
)

ANO_INICIO = int(dbutils.widgets.get("ano_inicio"))
ANO_FIM = int(dbutils.widgets.get("ano_fim"))
MES_INICIO = int(dbutils.widgets.get("mes_inicio"))
MES_FIM = int(dbutils.widgets.get("mes_fim"))
LOOKBACK_MESES = int(dbutils.widgets.get("lookback_meses"))
RECONCILIAR_APOS_DIAS = int(dbutils.widgets.get("reconciliar_apos_dias"))
REPROCESSAR_PERIODO = dbutils.widgets.get("reprocessar_periodo").strip()
RECONCILIAR_HISTORICO = (
    dbutils.widgets.get("reconciliar_historico") == "sim"
)
EXTRAIR = dbutils.widgets.get("extrair") == "sim"

cfg = FONTES[FONTE]
LANDING = cfg["landing"]
CKPT = cfg["checkpoint"]
TABELA = f"`agro-soja`.bronze.{cfg['tabela']}"

print(
    f"fonte={FONTE} anos={ANO_INICIO}-{ANO_FIM} "
    f"meses={MES_INICIO}-{MES_FIM} lookback={LOOKBACK_MESES}"
)
print(f"landing={LANDING}")
print(f"tabela={TABELA}")
print(f"checkpoint={CKPT}")

CHECKPOINT_TABLE = "`agro-soja`.bronze.ingestion_checkpoints"
HISTORY_TABLE = "`agro-soja`.bronze.ingestion_run_history"
SCHEMA_POR_FONTE = {
    "ibge": T.StructType([
        T.StructField("ano", T.StringType(), True),
        T.StructField("D1C", T.StringType(), True),
        T.StructField("D1N", T.StringType(), True),
        T.StructField("D2C", T.StringType(), True),
        T.StructField("D2N", T.StringType(), True),
        T.StructField("D3C", T.StringType(), True),
        T.StructField("D3N", T.StringType(), True),
        T.StructField("D4C", T.StringType(), True),
        T.StructField("D4N", T.StringType(), True),
        T.StructField("V", T.StringType(), True),
        T.StructField("UN", T.StringType(), True),
        T.StructField("MC", T.StringType(), True),
        T.StructField("NC", T.StringType(), True),
        T.StructField("_source_captured_at", T.StringType(), True),
    ]),
    "bcb": T.StructType([
        T.StructField("series_id", T.StringType(), True),
        T.StructField("ano", T.StringType(), True),
        T.StructField("mes", T.StringType(), True),
        T.StructField("data", T.StringType(), True),
        T.StructField("valor", T.StringType(), True),
        T.StructField("_source_captured_at", T.StringType(), True),
    ]),
    "cepea": T.StructType([
        T.StructField("ano", T.StringType(), True),
        T.StructField("mes", T.StringType(), True),
        T.StructField("data_referencia", T.StringType(), True),
        T.StructField("indicador", T.StringType(), True),
        T.StructField("valor_brl_saca60kg", T.StringType(), True),
        T.StructField("valor_usd_saca60kg", T.StringType(), True),
        T.StructField("capturado_em", T.StringType(), True),
        T.StructField("_source_captured_at", T.StringType(), True),
    ]),
}
_CHECKPOINT_SCHEMA = T.StructType([
    T.StructField("source_id", T.StringType(), False),
    T.StructField("period_key", T.StringType(), False),
    T.StructField("strategy", T.StringType(), False),
    T.StructField("status", T.StringType(), False),
    T.StructField("run_started_at", T.TimestampType(), True),
    T.StructField("last_success_at", T.TimestampType(), True),
    T.StructField("last_reconciled_at", T.TimestampType(), True),
    T.StructField("last_checked_at", T.TimestampType(), True),
    T.StructField("file_hash", T.StringType(), True),
    T.StructField("pending_reconciliation", T.BooleanType(), True),
    T.StructField("failure_message", T.StringType(), True),
    T.StructField("updated_at", T.TimestampType(), False),
])


def load_checkpoints(source_id):
    rows = (
        spark.table(CHECKPOINT_TABLE)
        .filter(F.col("source_id") == source_id)
        .collect()
    )
    return {
        row.period_key: row.asDict(recursive=True)
        for row in rows
    }


def update_checkpoint(
    period_key,
    strategy,
    status,
    *,
    reconciled=False,
    file_hash=None,
    error_message=None,
):
    now = datetime.now(timezone.utc)
    checkpoint = {
        "source_id": FONTE,
        "period_key": period_key,
        "strategy": strategy,
        "status": status,
        "run_started_at": now if status == "running" else None,
        "last_success_at": now if status == "success" else None,
        "last_reconciled_at": now if status == "success" and reconciled else None,
        "last_checked_at": now if status in ("success", "failed") else None,
        "file_hash": file_hash,
        "pending_reconciliation": status != "success",
        "failure_message": error_message,
        "updated_at": now,
    }
    spark.createDataFrame([checkpoint], _CHECKPOINT_SCHEMA).createOrReplaceTempView(
        "checkpoint_update"
    )
    spark.sql(f"""
        MERGE INTO {CHECKPOINT_TABLE} AS t
        USING checkpoint_update AS s
        ON t.source_id = s.source_id AND t.period_key = s.period_key
        WHEN MATCHED THEN UPDATE SET
          t.strategy = s.strategy,
          t.status = s.status,
          t.run_started_at = CASE WHEN s.status = 'running'
            THEN s.run_started_at ELSE t.run_started_at END,
          t.last_success_at = CASE WHEN s.status = 'success'
            THEN s.last_success_at ELSE t.last_success_at END,
          t.last_reconciled_at = CASE WHEN s.last_reconciled_at IS NOT NULL
            THEN s.last_reconciled_at ELSE t.last_reconciled_at END,
          t.last_checked_at = COALESCE(s.last_checked_at, t.last_checked_at),
          t.file_hash = COALESCE(s.file_hash, t.file_hash),
          t.pending_reconciliation = s.pending_reconciliation,
          t.failure_message = s.failure_message,
          t.updated_at = s.updated_at
        WHEN NOT MATCHED THEN INSERT *
    """)


def record_run(
    run_id,
    period_key,
    strategy,
    status,
    started_at,
    *,
    records_count=0,
    file_hash=None,
    error_message=None,
    api_requests=0,
):
    completed_at = datetime.now(timezone.utc)
    event = [(
        run_id,
        FONTE,
        period_key,
        strategy,
        status,
        started_at,
        completed_at,
        records_count,
        file_hash,
        error_message,
        api_requests,
        max((completed_at - started_at).total_seconds(), 0.0),
    )]
    schema = T.StructType([
        T.StructField("run_id", T.StringType(), False),
        T.StructField("source_id", T.StringType(), False),
        T.StructField("period_key", T.StringType(), False),
        T.StructField("strategy", T.StringType(), False),
        T.StructField("status", T.StringType(), False),
        T.StructField("started_at", T.TimestampType(), True),
        T.StructField("completed_at", T.TimestampType(), False),
        T.StructField("records_count", T.LongType(), True),
        T.StructField("file_hash", T.StringType(), True),
        T.StructField("error_message", T.StringType(), True),
        T.StructField("api_requests", T.LongType(), True),
        T.StructField("elapsed_seconds", T.DoubleType(), True),
    ])
    spark.createDataFrame(event, schema).write.mode("append").saveAsTable(HISTORY_TABLE)


def write_snapshot(destino, conteudo):
    os.makedirs(os.path.dirname(destino), exist_ok=True)
    if not os.path.exists(destino):
        temporario = f"{destino}.{uuid.uuid4().hex}.tmp"
        with open(temporario, "wb") as arquivo:
            arquivo.write(conteudo)
        os.replace(temporario, destino)
        return True
    return False


def write_json_snapshot(destino, payload):
    conteudo = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    write_snapshot(destino, conteudo)
    with open(destino, "r", encoding="utf-8") as arquivo:
        persistido = json.load(arquivo)

    def sem_metadados_captura(value):
        if isinstance(value, dict):
            return {
                key: sem_metadados_captura(item)
                for key, item in value.items()
                if key not in ("_source_captured_at", "capturado_em")
            }
        if isinstance(value, list):
            return [sem_metadados_captura(item) for item in value]
        return value

    if sem_metadados_captura(persistido) != sem_metadados_captura(payload):
        raise ValueError(f"Snapshot persistido diverge do conteúdo validado: {destino}")

# COMMAND ----------

def chamar(url, params=None, tentativas=5):
    global API_REQUESTS
    for tentativa in range(tentativas):
        API_REQUESTS += 1
        resposta = requests.get(url, params=params, timeout=120)
        if resposta.status_code == 304:
            raise requests.HTTPError(
                f"Resposta HTTP 304 sem corpo de {resposta.url}",
                response=resposta,
            )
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
    requests_start = API_REQUESTS
    ARQUIVOS_EXTRAIDOS.clear()
    CONTAGENS_FONTE.clear()
    estados = load_checkpoints(FONTE)
    anos = ibge_years_to_process(
        ANO_INICIO,
        ANO_FIM,
        estados,
        datetime.now(timezone.utc),
        RECONCILIAR_APOS_DIAS,
        requested_year=REPROCESSAR_PERIODO or None,
        full_reconcile=RECONCILIAR_HISTORICO,
    )
    if not anos:
        TOTAL_FONTE = None
        print("IBGE: nenhum ano pendente; próxima reconciliação conforme checkpoint.")
        return
    inicio = time.monotonic()
    for ano in anos:
        periodo = str(ano)
        estrategia = "consulta por ano; reconciliação histórica sob demanda/periodicidade"
        run_id = str(uuid.uuid4())
        started_at = datetime.now(timezone.utc)
        update_checkpoint(periodo, estrategia, "running")
        api_before = API_REQUESTS
        url = (
            "https://apisidra.ibge.gov.br/values/"
            f"t/1612/n3/all/v/214,215,216,112/p/{ano}/c81/2713"
        )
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
            capturado_em = datetime.now(timezone.utc).isoformat(timespec="microseconds")
            for linha in payload[1:]:
                linha["_source_captured_at"] = capturado_em
            from hashlib import sha256

            hash_arquivo = sha256(resposta.content).hexdigest()
            destino = (
                f"{LANDING}/ano={ano}/mes=01/"
                f"snapshot_{hash_arquivo}.json"
            )
            write_json_snapshot(destino, payload)
            ARQUIVOS_EXTRAIDOS.append(destino)
            CONTAGENS_FONTE[destino] = recebidos
            total += recebidos
            update_checkpoint(
                periodo, estrategia, "success", reconciled=True,
                file_hash=hash_arquivo,
            )
            record_run(
                run_id, periodo, estrategia, "success", started_at,
                records_count=recebidos, file_hash=hash_arquivo,
                api_requests=API_REQUESTS - api_before,
            )
            print(f"✓ IBGE {ano}: {recebidos} registros")
        except Exception as erro:
            update_checkpoint(
                periodo, estrategia, "failed", error_message=str(erro)
            )
            record_run(
                run_id, periodo, estrategia, "failed", started_at,
                error_message=str(erro),
                api_requests=API_REQUESTS - api_before,
            )
            falhas.append((ano, str(erro)))
            print(f"✗ IBGE {ano}: {erro}")
    if falhas:
        raise Exception(f"Falhas na extração IBGE: {falhas}")
    TOTAL_FONTE = total
    print(
        f"total IBGE: {total} registros, "
        f"requisições={API_REQUESTS - requests_start}, "
        f"segundos={time.monotonic() - inicio:.2f}"
    )


def extrair_bcb():
    global TOTAL_FONTE
    agora_bcb = datetime.now(ZoneInfo("America/Sao_Paulo"))
    series = {
        "11": "selic",
        "12": "cdi",
        "10813": "ptax_venda",
    }
    if ":" in REPROCESSAR_PERIODO:
        serie_manual, periodo_manual = REPROCESSAR_PERIODO.split(":", 1)
        if serie_manual not in series or not periodo_manual:
            raise ValueError(
                "Reprocessamento BCB deve ser AAAA-MM ou ID_DA_SERIE:AAAA-MM."
            )
    falhas = []
    total = 0
    requests_start = API_REQUESTS
    ARQUIVOS_EXTRAIDOS.clear()
    CONTAGENS_FONTE.clear()
    estados = load_checkpoints(FONTE)
    inicio = time.monotonic()
    for series_id, nome in series.items():
        estados_serie = {
            key.split(":", 1)[1]: valor
            for key, valor in estados.items()
            if key.startswith(f"{series_id}:")
        }
        periodo_solicitado = None
        if REPROCESSAR_PERIODO:
            if ":" in REPROCESSAR_PERIODO:
                serie_manual, periodo_solicitado = REPROCESSAR_PERIODO.split(":", 1)
                if serie_manual != series_id:
                    continue
            else:
                periodo_solicitado = REPROCESSAR_PERIODO
        periodos = bcb_months_to_process(
            ANO_INICIO,
            MES_INICIO,
            ANO_FIM,
            MES_FIM,
            estados_serie,
            agora_bcb,
            LOOKBACK_MESES,
            RECONCILIAR_APOS_DIAS,
            requested_period=periodo_solicitado,
            full_reconcile=RECONCILIAR_HISTORICO,
        )
        for ano, mes in periodos:
            period_key = f"{series_id}:{ano:04d}-{mes:02d}"
            strategy = (
                f"lookback de {LOOKBACK_MESES} meses; "
                f"reconciliação histórica a cada {RECONCILIAR_APOS_DIAS} dias"
            )
            run_id = str(uuid.uuid4())
            started_at = datetime.now(timezone.utc)
            update_checkpoint(period_key, strategy, "running")
            api_before = API_REQUESTS
            data_final = bcb_query_end_date(ano, mes, agora_bcb)
            params = {
                "formato": "json",
                "dataInicial": f"01/{mes:02d}/{ano}",
                "dataFinal": data_final.strftime("%d/%m/%Y"),
            }
            url = f"https://api.bcb.gov.br/dados/serie/bcdata.sgs.{series_id}/dados"
            try:
                try:
                    resposta = chamar(url, params=params)
                except requests.HTTPError as erro:
                    if (
                        erro.response is None
                        or erro.response.status_code != 304
                        or (ano, mes) != (agora_bcb.year, agora_bcb.month)
                    ):
                        raise
                    data_final = bcb_fallback_end_date(
                        ano, mes, data_final
                    )
                    params["dataFinal"] = data_final.strftime("%d/%m/%Y")
                    print(
                        f"BCB {nome} recebeu HTTP 304; "
                        f"tentando novamente até {params['dataFinal']}"
                    )
                    resposta = chamar(url, params=params)
                payload = resposta.json()
                recebidos = len(payload)
                capturado_em = datetime.now(timezone.utc).isoformat(
                    timespec="microseconds"
                )
                for linha in payload:
                    linha["_source_captured_at"] = capturado_em
                from hashlib import sha256

                hash_arquivo = sha256(resposta.content).hexdigest()
                destino = (
                    f"{LANDING}/series_id={series_id}/ano={ano}/mes={mes:02d}/"
                    f"snapshot_{hash_arquivo}.json"
                )
                write_json_snapshot(destino, payload)
                ARQUIVOS_EXTRAIDOS.append(destino)
                CONTAGENS_FONTE[destino] = recebidos
                total += recebidos
                record_run(
                    run_id, period_key, strategy, "success", started_at,
                    records_count=recebidos, file_hash=hash_arquivo,
                    api_requests=API_REQUESTS - api_before,
                )
                update_checkpoint(
                    period_key, strategy, "success", reconciled=True,
                    file_hash=hash_arquivo,
                )
                print(f"✓ BCB {nome} {ano}-{mes:02d}: {recebidos} registros")
            except Exception as erro:
                update_checkpoint(
                    period_key, strategy, "failed", error_message=str(erro)
                )
                record_run(
                    run_id, period_key, strategy, "failed", started_at,
                    error_message=str(erro),
                    api_requests=API_REQUESTS - api_before,
                )
                falhas.append((series_id, ano, mes, str(erro)))
                print(f"✗ BCB {nome} {ano}-{mes:02d}: {erro}")
    if falhas:
        raise Exception(f"Falhas na extração BCB: {falhas}")
    TOTAL_FONTE = total if ARQUIVOS_EXTRAIDOS else None
    print(
        f"total BCB: {total} registros, "
        f"requisições={API_REQUESTS - requests_start}, "
        f"segundos={time.monotonic() - inicio:.2f}"
    )


def extrair_cepea():
    global TOTAL_FONTE
    if REPROCESSAR_PERIODO not in ("", "arquivo", "all"):
        raise ValueError(
            "Para reprocessar CEPEA, use reprocessar_periodo=arquivo."
        )
    import hashlib
    import math
    from decimal import Decimal

    import xlrd

    ARQUIVOS_EXTRAIDOS.clear()
    CONTAGENS_FONTE.clear()
    run_id = str(uuid.uuid4())
    started_at = datetime.now(timezone.utc)
    period_key = "active_xls"
    strategy = "SHA-256 do conteúdo XLS; snapshots mensais imutáveis"
    CEPEA_RUN_CONTEXT.update({
        "run_id": run_id,
        "started_at": started_at,
        "period_key": period_key,
        "strategy": strategy,
        "file_hash": None,
    })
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
    hash_planilha = sha256_hex(conteudo_xls)
    CEPEA_RUN_CONTEXT["file_hash"] = hash_planilha
    estados = load_checkpoints(FONTE)
    checkpoint_cepea = estados.get(period_key, {})
    if (
        checkpoint_cepea.get("status") == "success"
        and checkpoint_cepea.get("file_hash") == hash_planilha
        and not REPROCESSAR_PERIODO
    ):
        TOTAL_FONTE = None
        record_run(
            run_id, period_key, strategy, "success", started_at,
            records_count=0, file_hash=hash_planilha,
        )
        update_checkpoint(
            period_key, strategy, "success", reconciled=True,
            file_hash=hash_planilha,
        )
        print(f"CEPEA: XLS idêntico já processado (SHA-256 {hash_planilha}); ignorado.")
        return
    update_checkpoint(period_key, strategy, "running")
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
    caminho_xls = f"{cfg['raw_landing']}/cepea_soja_paranagua_{hash_planilha}.xls"
    write_snapshot(caminho_xls, conteudo_xls)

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
        CONTAGENS_FONTE[destino] = len(registros)
        if os.path.exists(destino):
            continue
        payload = [
            {**registro, "capturado_em": capturado_em}
            for registro in registros
        ]
        write_json_snapshot(destino, payload)
        total += len(payload)
        print(f"✓ CEPEA Paranaguá {ano}-{mes:02d}: {len(payload)} registros")
    TOTAL_FONTE = sum(map(len, por_mes.values()))
    record_run(
        run_id, period_key, strategy, "success", started_at,
        records_count=TOTAL_FONTE, file_hash=hash_planilha,
    )
    update_checkpoint(
        period_key, strategy, "success", reconciled=True,
        file_hash=hash_planilha,
    )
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
        try:
            extrair_cepea()
        except Exception as erro:
            contexto = CEPEA_RUN_CONTEXT
            if contexto:
                update_checkpoint(
                    contexto["period_key"],
                    contexto["strategy"],
                    "failed",
                    file_hash=contexto["file_hash"],
                    error_message=str(erro),
                )
                record_run(
                    contexto["run_id"],
                    contexto["period_key"],
                    contexto["strategy"],
                    "failed",
                    contexto["started_at"],
                    file_hash=contexto["file_hash"],
                    error_message=str(erro),
                )
            raise
else:
    print("extrair=nao: usando os arquivos já presentes na landing")

# COMMAND ----------

def carregar_bronze():
    existe_tabela = spark.catalog.tableExists(TABELA)
    versao_anterior = None
    if existe_tabela:
        versao_anterior = int(
            spark.sql(f"DESCRIBE HISTORY {TABELA} LIMIT 1").first()["version"]
        )
    leitura = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("multiLine", "true")
        .option("cloudFiles.schemaEvolutionMode", "none")
        .option("cloudFiles.schemaLocation", f"{CKPT}/_schema")
        .schema(SCHEMA_POR_FONTE[FONTE])
    )
    if FONTE == "ibge":
        leitura = leitura.option("cloudFiles.partitionColumns", "ano")
    elif FONTE == "bcb":
        leitura = leitura.option("cloudFiles.partitionColumns", "series_id,ano,mes")
    else:
        leitura = leitura.option("cloudFiles.partitionColumns", "ano,mes")

    dados = (
        leitura.load(LANDING)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )
    if spark.catalog.tableExists(TABELA):
        add_missing_columns(
            TABELA,
            [
                (field.name, field.dataType.simpleString())
                for field in dados.schema.fields
            ],
        )

    (
        dados.writeStream
        .option("checkpointLocation", CKPT)
        .trigger(availableNow=True)
        .toTable(TABELA)
    ).awaitTermination()

    historico_ingestao = spark.sql(
        f"DESCRIBE HISTORY {TABELA} LIMIT 1"
    ).first()
    versao_ingestao = int(historico_ingestao["version"])
    metricas_ingestao = historico_ingestao["operationMetrics"] or {}

    properties = spark.sql(f"""
        SHOW TBLPROPERTIES {TABELA} ('delta.enableChangeDataFeed')
    """).first()
    if not properties or (properties[1] or "").lower() != "true":
        spark.sql(f"""
            ALTER TABLE {TABELA} SET TBLPROPERTIES (
              'delta.enableChangeDataFeed' = 'true',
              'delta.logRetentionDuration' = 'interval 90 days'
            )
        """)

    historico = spark.sql(f"DESCRIBE HISTORY {TABELA} LIMIT 1").first()
    versao_atual = int(historico["version"])
    if versao_anterior == versao_ingestao:
        linhas_novas = 0
    else:
        linhas_novas = metricas_ingestao.get("numOutputRows")
    print(f"{TABELA}")
    print(
        "  linhas gravadas nesta execução: "
        f"{linhas_novas if linhas_novas is not None else 'métrica indisponível'}"
    )
    print(f"  versão Delta: {versao_atual}")
    return linhas_novas


# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência da landing contra a fonte
# MAGIC A tabela abaixo compara, arquivo a arquivo, a contagem retornada pela API (ou lida da origem)
# MAGIC com a contagem relida do arquivo na landing. IBGE e BCB não fornecem um total separado
# MAGIC para estas consultas; nesses casos, a contagem da fonte é a quantidade de registros recebidos.
# MAGIC Esta conferência ocorre antes da carga para Bronze.

# COMMAND ----------

def conferir_landing():
    caminhos = list(ARQUIVOS_EXTRAIDOS)
    if not caminhos and EXTRAIR and TOTAL_FONTE is None:
        print(f"landing {FONTE}: nenhuma extração nova; validação integral ignorada.")
        return
    if not caminhos:
        caminhos = [
            os.path.join(root, nome)
            for root, _, nomes in os.walk(LANDING)
            for nome in nomes
            if nome.endswith(".json")
        ]
    linhas = 0
    registros_fonte = 0
    linhas_relatorio = []
    divergencias = []
    for caminho in caminhos:
        with open(caminho, "r", encoding="utf-8") as arquivo:
            payload = json.load(arquivo)
        contagem = max(len(payload) - 1, 0) if FONTE == "ibge" else len(payload)
        linhas += contagem
        contagem_fonte = CONTAGENS_FONTE.get(caminho)
        if contagem_fonte is not None:
            registros_fonte += contagem_fonte
            if contagem_fonte != contagem:
                divergencias.append(
                    (caminho, contagem_fonte, contagem)
                )
        linhas_relatorio.append((
            caminho,
            os.path.getsize(caminho),
            contagem_fonte,
            contagem,
            contagem_fonte is None or contagem_fonte == contagem,
        ))
    esquema_relatorio = T.StructType([
        T.StructField("arquivo", T.StringType(), False),
        T.StructField("bytes", T.LongType(), False),
        T.StructField("registros_fonte", T.LongType(), True),
        T.StructField("registros_landing", T.LongType(), False),
        T.StructField("conferido", T.BooleanType(), False),
    ])
    display(spark.createDataFrame(linhas_relatorio, esquema_relatorio))
    print(
        f"landing {FONTE}: arquivos={len(linhas_relatorio)}, "
        f"bytes={sum(linha[1] for linha in linhas_relatorio)}, "
        f"registros_landing={linhas}"
    )
    if CONTAGENS_FONTE:
        print(
            f"total da fonte={registros_fonte}, "
            f"total na landing={linhas}"
        )
    if divergencias:
        raise ValueError(
            f"Conferência por arquivo {FONTE} falhou "
            f"(arquivo, fonte, landing): {divergencias}"
        )
    if TOTAL_FONTE is not None and linhas != TOTAL_FONTE:
        raise ValueError(
            f"Conferência {FONTE} falhou: fonte={TOTAL_FONTE}, landing={linhas}"
        )
    if TOTAL_FONTE is not None:
        print(f"conferência fonte/landing: fonte={TOTAL_FONTE}, landing={linhas}")


conferir_landing()

# COMMAND ----------

linhas_novas = carregar_bronze()
print(f"idempotencia: linhas_novas={linhas_novas}")

# COMMAND ----------

display(
    spark.sql(
        f"""
        DESCRIBE HISTORY {TABELA}
        """
    ).select("version", "timestamp", "operation",
              F.col("operationMetrics")["numOutputRows"].alias("linhas_gravadas"))
)
