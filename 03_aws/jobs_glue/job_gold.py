"""Job do Glue: Silver -> Gold (7 tabelas analíticas).

COMO USAR NO PAINEL DO GLUE (passo a passo completo em 03_aws/roteiro_passo_a_passo.md):
  1. Suba o arquivo 03_aws/scripts_para_s3/gold.py para s3://SEU-BUCKET/scripts/gold.py
  2. Crie um job "Script editor" (Spark, Python), nome job_gold, e cole ESTE arquivo inteiro.
     Em Job details, mude o "Script filename" para job_gold.py.
  3. Em Job parameters, crie:  --raiz_lake  =  s3://SEU-BUCKET
     (opcionais: --excluir_estagiarios = true ou false, e --tamanho_minimo_grupo = 30)
  4. Perfil IAM: LabRole. Requested number of workers: 2 (G.1X). Timeout: 15 minutos.

Pré-requisito: o job da Silver já ter rodado (a Gold lê silver/silver_respondentes e silver/silver_tecnologias).
A lógica vive em gold.py (a mesma que roda no computador). Se o gold.py não estiver disponível como
módulo, este script baixa s3://SEU-BUCKET/scripts/gold.py sozinho.
"""
import sys

# --- parâmetros: no Glue vêm do painel; localmente (para teste) vêm da linha de comando ---
_OPCIONAIS = {"excluir_estagiarios": "true", "tamanho_minimo_grupo": "30"}
try:
    from awsglue.utils import getResolvedOptions
    _presentes = [k for k in _OPCIONAIS if f"--{k}" in sys.argv]   # o Glue exige que todo parâmetro listado exista
    ARGS = getResolvedOptions(sys.argv, ["JOB_NAME", "raiz_lake"] + _presentes)
    for _k, _v in _OPCIONAIS.items():
        ARGS.setdefault(_k, _v)
except ImportError:
    import argparse
    _ap = argparse.ArgumentParser()
    _ap.add_argument("--JOB_NAME", default="job_gold_local")
    _ap.add_argument("--raiz_lake", required=True)
    for _k, _v in _OPCIONAIS.items():
        _ap.add_argument(f"--{_k}", default=_v)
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


def _importar_gold(raiz):
    """Devolve o módulo com a lógica da Gold.
    1) Se um módulo 'gold' válido já estiver disponível (Python library path, ou a pasta scripts_para_s3 localmente), usa ele.
    2) Senão, baixa s3://BUCKET/scripts/gold.py para uma pasta temporária e carrega de lá, com outro nome de módulo."""
    try:
        import gold as modulo
        if hasattr(modulo, "construir_gold"):
            return modulo
    except ImportError:
        pass
    import importlib.util
    import os
    import tempfile
    import boto3
    from botocore.exceptions import ClientError
    bucket, _, prefixo = raiz.replace("s3://", "").partition("/")
    chave = (prefixo.rstrip("/") + "/scripts/gold.py").lstrip("/")
    destino = os.path.join(tempfile.gettempdir(), "gold_lib.py")
    try:
        boto3.client("s3").download_file(bucket, chave, destino)
    except ClientError as e:
        raise RuntimeError(f"Não encontrei s3://{bucket}/{chave} ({e.response['Error']['Code']}). "
                           f"Envie o gold.py para a pasta scripts/ do bucket.") from e
    spec = importlib.util.spec_from_file_location("gold_lib", destino)
    modulo = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(modulo)
    return modulo


gold = _importar_gold(RAIZ)

CFG = {"gold": {"excluir_estagiarios": str(ARGS["excluir_estagiarios"]).lower() == "true",
                "tamanho_minimo_grupo": int(ARGS["tamanho_minimo_grupo"])}}
CAMINHOS = {"silver": f"{RAIZ}/silver", "gold": f"{RAIZ}/gold"}

print(f"[gold] raiz do lake: {RAIZ}")
print(f"[gold] excluir estagiários nas comparações salariais: {CFG['gold']['excluir_estagiarios']} | "
      f"grupo mínimo: {CFG['gold']['tamanho_minimo_grupo']}")
tabelas = gold.construir_gold(spark, CFG, CAMINHOS)
gold.validar_gold(tabelas)          # para com erro claro se algum percentual ou contagem não fechar
print("[gold] validações internas: ok")
gold.gravar_gold(tabelas, CAMINHOS["gold"])
for nome in tabelas:
    n = spark.read.parquet(f"{CAMINHOS['gold']}/{nome}").count()
    print(f"[gold] {nome}: {n} linhas")

if _job is not None:
    _job.commit()
print("[gold] concluído")
