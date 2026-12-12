"""Job do Glue: Bronze -> Silver.

COMO USAR NO PAINEL DO GLUE (resumo; o passo a passo completo está em 03_aws/roteiro_passo_a_passo.md):
  1. Suba o arquivo 03_aws/scripts_para_s3/silver.py para s3://SEU-BUCKET/scripts/silver.py
  2. Crie um job "Script editor" (Spark, Python), nome job_silver, e cole ESTE arquivo inteiro.
     Em Job details, mude o "Script filename" para job_silver.py.
  3. Em Job parameters, crie:  --raiz_lake  =  s3://SEU-BUCKET
  4. Perfil IAM: LabRole. Requested number of workers: 2 (G.1X). Timeout: 15 minutos.
  (Opcional: em Advanced properties > Python library path, informe s3://SEU-BUCKET/scripts/silver.py.
   Se o campo estiver vazio ou errado, o script baixa o silver.py da pasta scripts/ sozinho.)

A lógica de transformação vive em silver.py (a mesma que roda no computador). Este arquivo só lê o
parâmetro, monta os caminhos, chama as funções e grava o resultado.
"""
import sys

# --- parâmetros: no Glue vêm do painel; localmente (para teste) vêm da linha de comando ---
try:
    from awsglue.utils import getResolvedOptions
    ARGS = getResolvedOptions(sys.argv, ["JOB_NAME", "raiz_lake"])
except ImportError:
    import argparse
    _ap = argparse.ArgumentParser()
    _ap.add_argument("--JOB_NAME", default="job_silver_local")
    _ap.add_argument("--raiz_lake", required=True)
    ARGS = vars(_ap.parse_args())

# --- sessão Spark: no Glue usa o contexto do Glue; localmente, uma sessão comum ---
try:
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from pyspark.context import SparkContext
    _glue = GlueContext(SparkContext.getOrCreate())
    spark = _glue.spark_session
    _job = Job(_glue)
    _job.init(ARGS["JOB_NAME"], ARGS)
except ImportError:
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.master("local[2]").appName(ARGS["JOB_NAME"]).getOrCreate()
    _job = None

RAIZ = ARGS["raiz_lake"].rstrip("/")


def _importar_silver(raiz):
    """Devolve o módulo com a lógica da Silver.
    1) Se um módulo 'silver' válido já estiver disponível (Python library path, ou a pasta scripts_para_s3 localmente), usa ele.
    2) Senão, baixa s3://BUCKET/scripts/silver.py para uma pasta temporária e carrega de lá, com outro
       nome de módulo ('silver_lib'). Isso evita confusão caso o próprio script do job se chame silver.py."""
    try:
        import silver as modulo
        if hasattr(modulo, "construir_silver_respondentes"):
            return modulo
    except ImportError:
        pass
    import importlib.util
    import os
    import tempfile
    import boto3
    from botocore.exceptions import ClientError
    bucket, _, prefixo = raiz.replace("s3://", "").partition("/")
    chave = (prefixo.rstrip("/") + "/scripts/silver.py").lstrip("/")
    destino = os.path.join(tempfile.gettempdir(), "silver_lib.py")
    try:
        boto3.client("s3").download_file(bucket, chave, destino)
    except ClientError as e:
        raise RuntimeError(f"Não encontrei s3://{bucket}/{chave} ({e.response['Error']['Code']}). "
                           f"Envie o silver.py para a pasta scripts/ do bucket.") from e
    spec = importlib.util.spec_from_file_location("silver_lib", destino)
    modulo = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(modulo)
    return modulo


silver = _importar_silver(RAIZ)

# Mantenha igual ao config/projeto.yaml (anos e nomes dos arquivos da Bronze)
CFG = {
    "anos": [2023, 2024, 2025],
    "arquivos_bronze": {2023: "state_of_data_2023.csv", 2024: "state_of_data_2024.csv", 2025: "state_of_data_2025.csv"},
}
CAMINHOS = {
    "bronze": f"{RAIZ}/bronze",
    "silver": f"{RAIZ}/silver",
    "docs": f"{RAIZ}/config",      # onde estão os 3 arquivos de de-para
}

print(f"[silver] raiz do lake: {RAIZ}")
df, relatorio = silver.construir_silver_respondentes(spark, CFG, CAMINHOS)
for r in relatorio:
    print(f"[silver] {r['ano']}: {r['linhas_brutas']} linhas brutas | {r['duplicadas_removidas']} duplicadas removidas")
destino = silver.gravar_silver(df, CAMINHOS["silver"])
print(f"[silver] silver_respondentes: {len(df.columns)} colunas, gravada em {destino}")

tec = silver.construir_silver_tecnologias(spark, CFG, CAMINHOS)
destino_tec = silver.gravar_silver(tec, CAMINHOS["silver"], nome="silver_tecnologias")
print(f"[silver] silver_tecnologias gravada em {destino_tec}")

print("[silver] resumo por ano (respondentes):")
silver.resumo(spark, destino).show(truncate=False)
print("[silver] respondentes que responderam cada bloco de tecnologia:")
silver.resumo_tecnologias(spark, destino_tec).show(truncate=False)

if _job is not None:
    _job.commit()
print("[silver] concluído")
