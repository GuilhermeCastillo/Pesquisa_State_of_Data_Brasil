"""Ingestão da Bronze na AWS (S3), com verificação de integridade, catálogo (Glue) e teste (Athena).

Este script é a etapa de ingestão do pipeline: faz, de forma repetível, o que seria feito à mão no console.

Uso (na raiz do projeto, com as credenciais do Learner Lab configuradas; veja o README):
    python src/aws_bronze.py --bucket NOME-DO-BUCKET                     # bucket + upload + verificação
    python src/aws_bronze.py --bucket NOME-DO-BUCKET --catalogar         # + Glue Crawler (custa ~US$ 0,15 por execução)
    python src/aws_bronze.py --bucket NOME-DO-BUCKET --testar-athena     # + COUNT(*) em cada tabela da Bronze

É seguro rodar mais de uma vez: o que já foi enviado e confere (tamanho e md5) é pulado.
As credenciais NUNCA ficam no código: o boto3 as lê do ambiente ou de ~/.aws/credentials.
"""
import argparse
import csv
import hashlib
import re
import sys
import time
from pathlib import Path

import boto3
from botocore.exceptions import ClientError

sys.path.insert(0, str(Path(__file__).resolve().parent))
from config import RAIZ_PROJETO, carregar_config  # noqa: E402

BANCO_BRONZE = "state_of_data_bronze"
CRAWLER = "crawler_bronze"
DEPARAS = ["02_de_para_colunas.csv", "02_de_para_categorias.csv", "02_de_para_tecnologias.csv"]


# ----------------------------------------------------------------------------- utilidades locais
def md5_arquivo(caminho, bloco=1 << 20):
    h = hashlib.md5()
    with open(caminho, "rb") as f:
        for parte in iter(lambda: f.read(bloco), b""):
            h.update(parte)
    return h.hexdigest()


def contar_registros(caminho):
    """Registros de dados do CSV (sem o cabeçalho), lendo como CSV de verdade (respeita aspas)."""
    with open(caminho, newline="", encoding="utf-8") as f:
        leitor = csv.reader(f)
        next(leitor)
        return sum(1 for _ in leitor)


def pastas_locais(cfg):
    base = cfg["local"]
    return RAIZ_PROJETO / base["raiz_raw"], RAIZ_PROJETO / base["raiz_docs"]


def esperar(condicao, descricao, limite_s=1200, intervalo_s=15):
    """Repete a consulta até a condição ser verdadeira ou estourar o tempo."""
    inicio = time.time()
    while True:
        resultado = condicao()
        if resultado:
            return resultado
        if time.time() - inicio > limite_s:
            sys.exit(f"Tempo esgotado esperando: {descricao}")
        time.sleep(intervalo_s)


# ----------------------------------------------------------------------------- S3
def criar_bucket(s3, bucket, regiao):
    try:
        s3.head_bucket(Bucket=bucket)
        print(f"[s3] bucket {bucket} já existe e é seu: seguindo")
    except ClientError as e:
        codigo = e.response["Error"]["Code"]
        if codigo in ("404", "NoSuchBucket"):
            args = {"Bucket": bucket}
            if regiao != "us-east-1":      # us-east-1 é a única região que não aceita LocationConstraint
                args["CreateBucketConfiguration"] = {"LocationConstraint": regiao}
            s3.create_bucket(**args)
            print(f"[s3] bucket {bucket} criado em {regiao}")
        elif codigo in ("403", "AccessDenied"):
            sys.exit(f"O nome '{bucket}' já pertence a outra conta (nomes de bucket são únicos no mundo todo). "
                     f"Escolha outro, por exemplo acrescentando suas iniciais e um número.")
        else:
            raise
    try:
        s3.put_public_access_block(Bucket=bucket, PublicAccessBlockConfiguration={
            "BlockPublicAcls": True, "IgnorePublicAcls": True, "BlockPublicPolicy": True, "RestrictPublicBuckets": True})
        print("[s3] acesso público bloqueado")
    except ClientError as e:   # o perfil do lab pode não ter essa permissão; não vale parar o pipeline por isso
        print(f"[s3] AVISO: não consegui bloquear o acesso público ({e.response['Error']['Code']}). "
              f"Confira no console: S3 > bucket > Permissões > Bloquear todo o acesso público.")


def _objeto(s3, bucket, chave):
    try:
        return s3.head_object(Bucket=bucket, Key=chave)
    except ClientError as e:
        if e.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
            return None
        raise


def enviar_bronze(s3, bucket, cfg, raw_dir):
    """Envia os CSVs como vieram para bronze/ano_pesquisa=AAAA/. Guarda o md5 como metadado do objeto."""
    registros = []
    for ano in cfg["anos"]:
        nome = cfg["arquivos_bronze"][ano]
        origem = raw_dir / nome
        if not origem.exists():
            sys.exit(f"Arquivo não encontrado: {origem}\nColoque os 3 CSVs em 01_dados/raw/ (nomes em config/projeto.yaml).")
        chave = f"{cfg['camadas']['bronze']}/ano_pesquisa={ano}/{nome}"
        tamanho, md5 = origem.stat().st_size, md5_arquivo(origem)
        atual = _objeto(s3, bucket, chave)
        if atual and atual["ContentLength"] == tamanho and atual.get("Metadata", {}).get("md5") == md5:
            print(f"[bronze] {ano}: já enviado e confere, pulando ({tamanho:,} bytes)")
        else:
            s3.upload_file(str(origem), bucket, chave, ExtraArgs={"Metadata": {"md5": md5}})
            print(f"[bronze] {ano}: enviado ({tamanho:,} bytes) para s3://{bucket}/{chave}")
        registros.append({"ano": ano, "chave": chave, "bytes": tamanho, "md5": md5, "registros": contar_registros(origem)})
    return registros


def enviar_deparas(s3, bucket, docs_dir):
    for nome in DEPARAS:
        origem = docs_dir / nome
        if not origem.exists():
            sys.exit(f"De-para não encontrado: {origem}")
        s3.upload_file(str(origem), bucket, f"config/{nome}")
        print(f"[config] {nome} enviado")


def verificar_bronze(s3, bucket, registros):
    """Compara o que está no S3 com o arquivo local (tamanho e md5). Falha alto se algo divergir."""
    problemas = []
    for r in registros:
        o = _objeto(s3, bucket, r["chave"])
        if o is None:
            problemas.append(f"{r['ano']}: objeto ausente no S3")
            continue
        if o["ContentLength"] != r["bytes"]:
            problemas.append(f"{r['ano']}: tamanho no S3 {o['ContentLength']:,} != local {r['bytes']:,}")
        if o.get("Metadata", {}).get("md5") != r["md5"]:
            problemas.append(f"{r['ano']}: md5 do objeto diverge do arquivo local")
        print(f"[verificação] {r['ano']}: {o['ContentLength']:,} bytes no S3 | {r['registros']:,} registros no arquivo local")
    if problemas:
        sys.exit("Verificação da Bronze FALHOU:\n  " + "\n  ".join(problemas))
    print("[verificação] Bronze confere com os arquivos locais")


# ----------------------------------------------------------------------------- Glue e Athena
def catalogar(glue, sts, bucket, cfg):
    conta = sts.get_caller_identity()["Account"]
    papel = f"arn:aws:iam::{conta}:role/LabRole"
    try:
        glue.create_database(DatabaseInput={"Name": BANCO_BRONZE})
        print(f"[glue] banco {BANCO_BRONZE} criado")
    except ClientError as e:
        if e.response["Error"]["Code"] != "AlreadyExistsException":
            raise
    alvos = [{"Path": f"s3://{bucket}/{cfg['camadas']['bronze']}/ano_pesquisa={a}/"} for a in cfg["anos"]]
    params = dict(Name=CRAWLER, Role=papel, DatabaseName=BANCO_BRONZE, TablePrefix="bronze_",
                  Targets={"S3Targets": alvos}, Description="Cataloga as 3 pesquisas da Bronze (uma tabela por ano)")
    try:
        glue.create_crawler(**params)
        print(f"[glue] crawler {CRAWLER} criado (um alvo por ano, perfil LabRole)")
    except ClientError as e:
        if e.response["Error"]["Code"] != "AlreadyExistsException":
            raise
        glue.update_crawler(**params)
        print(f"[glue] crawler {CRAWLER} já existia: atualizado")
    print("[glue] executando o crawler (custo aproximado: US$ 0,15; cobrança mínima de 10 minutos por execução)")
    glue.start_crawler(Name=CRAWLER)
    esperar(lambda: glue.get_crawler(Name=CRAWLER)["Crawler"]["State"] == "READY", "o crawler terminar")
    ultimo = glue.get_crawler(Name=CRAWLER)["Crawler"].get("LastCrawl", {})
    if ultimo.get("Status") != "SUCCEEDED":
        sys.exit(f"Crawler terminou com status {ultimo.get('Status')}: {ultimo.get('ErrorMessage', 'sem detalhes')}")
    tabelas = [t["Name"] for t in glue.get_tables(DatabaseName=BANCO_BRONZE)["TableList"]]
    print(f"[glue] tabelas criadas em {BANCO_BRONZE}: {sorted(tabelas)}")
    return tabelas


def testar_athena(athena, glue, bucket, registros):
    """COUNT(*) de cada tabela da Bronze comparado com a contagem de registros do arquivo local."""
    esperado = {r["ano"]: r["registros"] for r in registros}
    saida = f"s3://{bucket}/athena-results/"
    tabelas = [t["Name"] for t in glue.get_tables(DatabaseName=BANCO_BRONZE)["TableList"]]
    divergencias = []
    for nome in sorted(tabelas):
        m = re.search(r"(\d{4})$", nome)
        if not m or int(m.group(1)) not in esperado:
            continue
        ano = int(m.group(1))
        qid = athena.start_query_execution(
            QueryString=f'SELECT COUNT(*) FROM "{BANCO_BRONZE}"."{nome}"',
            ResultConfiguration={"OutputLocation": saida})["QueryExecutionId"]
        esperar(lambda: athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]["State"]
                in ("SUCCEEDED", "FAILED", "CANCELLED"), f"a consulta de {nome}", limite_s=300, intervalo_s=3)
        estado = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
        if estado["State"] != "SUCCEEDED":
            divergencias.append(f"{nome}: consulta {estado['State']} ({estado.get('StateChangeReason', '')})")
            continue
        linhas = athena.get_query_results(QueryExecutionId=qid)["ResultSet"]["Rows"]
        obtido = int(linhas[1]["Data"][0]["VarCharValue"])
        marca = "OK" if obtido == esperado[ano] else "DIVERGENTE"
        extra = " (+1: provavelmente o cabeçalho foi contado como dado)" if obtido == esperado[ano] + 1 else ""
        print(f"[athena] {nome}: {obtido:,} (esperado {esperado[ano]:,}) {marca}{extra}")
        if marca != "OK":
            divergencias.append(f"{nome}: {obtido} != {esperado[ano]}")
    if divergencias:
        sys.exit("Teste no Athena com divergências:\n  " + "\n  ".join(divergencias))


# ----------------------------------------------------------------------------- principal
def principal():
    ap = argparse.ArgumentParser(description="Ingestão da Bronze na AWS")
    ap.add_argument("--bucket", help="nome do bucket (se omitido, usa o de config/projeto.yaml)")
    ap.add_argument("--regiao", help="região (se omitida, usa a das suas credenciais/configuração)")
    ap.add_argument("--catalogar", action="store_true", help="cria e executa o Glue Crawler (tem custo)")
    ap.add_argument("--testar-athena", action="store_true", help="roda COUNT(*) nas tabelas da Bronze")
    args = ap.parse_args()

    cfg = carregar_config()
    bucket = args.bucket or cfg["aws"]["raiz_lake"].replace("s3://", "").split("/")[0]
    if not bucket or bucket == "SEU-BUCKET":
        sys.exit("Informe o bucket: python src/aws_bronze.py --bucket NOME-DO-BUCKET")
    sessao = boto3.session.Session(region_name=args.regiao)
    if not sessao.region_name:
        sys.exit("Região não definida. Use --regiao us-east-1 (ou a região do seu Learner Lab).")
    if sessao.get_credentials() is None:
        sys.exit("Credenciais AWS não encontradas. Copie as credenciais do Learner Lab (AWS Details > AWS CLI).")
    s3, glue, sts, athena = (sessao.client(x) for x in ("s3", "glue", "sts", "athena"))
    raw_dir, docs_dir = pastas_locais(cfg)

    print(f"Conta {sts.get_caller_identity()['Account']} | região {sessao.region_name} | bucket {bucket}\n")
    criar_bucket(s3, bucket, sessao.region_name)
    registros = enviar_bronze(s3, bucket, cfg, raw_dir)
    enviar_deparas(s3, bucket, docs_dir)
    verificar_bronze(s3, bucket, registros)
    if args.catalogar:
        catalogar(glue, sts, bucket, cfg)
    if args.testar_athena:
        testar_athena(athena, glue, bucket, registros)
    print(f"\nConcluído. Lembre de colocar s3://{bucket} em aws.raiz_lake (e s3://{bucket}/config em aws.raiz_docs) no projeto.yaml.")


if __name__ == "__main__":
    principal()
