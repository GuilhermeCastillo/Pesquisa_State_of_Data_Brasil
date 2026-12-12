"""Executa o pipeline no seu computador.

Uso (de dentro da pasta ferramentas_opcionais):
    python src/run_local.py --etapa bronze    # copia os CSVs de 01_dados/raw para o lake e registra os hashes
    python src/run_local.py --etapa silver    # gera silver_respondentes e silver_tecnologias (Parquet)
    python src/run_local.py --etapa gold      # gera as 7 tabelas da Gold a partir da Silver
    python src/run_local.py --etapa tudo

Este arquivo é só a "casquinha" local: cria a sessão Spark e chama as funções de silver.py.
No Glue (Fase 3) o script do job fará o mesmo, com outra sessão e outros caminhos.
"""
import argparse
import csv
import hashlib
import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
# a lógica da Silver e da Gold vive em 03_aws/scripts_para_s3 (a mesma que sobe para o S3)
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "03_aws" / "scripts_para_s3"))
from config import carregar_config, caminhos  # noqa: E402
import silver  # noqa: E402
import gold  # noqa: E402


def criar_spark():
    from pyspark.sql import SparkSession
    return (SparkSession.builder.master("local[*]").appName("state_of_data_local")
            .config("spark.driver.memory", "2g")
            .config("spark.sql.shuffle.partitions", "4")     # dados pequenos: poucas partições
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "false")
            .config("spark.ui.showConsoleProgress", "false")
            .getOrCreate())


def md5(arquivo, bloco=1 << 20):
    h = hashlib.md5()
    with open(arquivo, "rb") as f:
        for parte in iter(lambda: f.read(bloco), b""):
            h.update(parte)
    return h.hexdigest()


def etapa_bronze(cfg, cam):
    """Bronze = o dado como veio. Copia, sem alterar, para bronze/ano_pesquisa=AAAA/ e anota o hash."""
    registros = []
    for ano in cfg["anos"]:
        nome = cfg["arquivos_bronze"][ano]
        origem = cam["raw_dir"] / nome
        if not origem.exists():
            sys.exit(f"Arquivo não encontrado: {origem}\nColoque os 3 CSVs em 01_dados/raw/ com os nomes de config/projeto.yaml.")
        destino_dir = cam["bronze_dir"] / f"ano_pesquisa={ano}"
        destino_dir.mkdir(parents=True, exist_ok=True)
        shutil.copy2(origem, destino_dir / nome)
        registros.append({"ano_pesquisa": ano, "arquivo": nome, "bytes": origem.stat().st_size, "md5": md5(origem)})
        print(f"[bronze] {ano}: {nome} ({registros[-1]['bytes']:,} bytes, md5 {registros[-1]['md5']})")
    hashes = cam["docs_dir"].parent / "hashes_bronze.csv"   # fica em 01_dados/
    with open(hashes, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(registros[0]))
        w.writeheader()
        w.writerows(registros)
    print("[bronze] hashes registrados em 01_dados/hashes_bronze.csv")


def etapa_silver(cfg, cam):
    spark = criar_spark()
    spark.sparkContext.setLogLevel("ERROR")
    df, relatorio = silver.construir_silver_respondentes(spark, cfg, cam)
    for r in relatorio:
        print(f"[silver] {r['ano']}: {r['linhas_brutas']} linhas brutas | {r['duplicadas_removidas']} duplicadas removidas")
    destino = silver.gravar_silver(df, cam["silver"])
    print(f"[silver] silver_respondentes: {len(df.columns)} colunas, gravada em {destino}")
    tec = silver.construir_silver_tecnologias(spark, cfg, cam)
    destino_tec = silver.gravar_silver(tec, cam["silver"], nome="silver_tecnologias")
    print(f"[silver] silver_tecnologias gravada em {destino_tec}")
    print("\nResumo por ano (respondentes):")
    silver.resumo(spark, destino).show(truncate=False)
    print("Respondentes que responderam cada bloco de tecnologia:")
    silver.resumo_tecnologias(spark, destino_tec).show(truncate=False)
    spark.stop()


def etapa_gold(cfg, cam):
    spark = criar_spark()
    spark.sparkContext.setLogLevel("ERROR")
    tabelas = gold.construir_gold(spark, cfg, cam)
    gold.validar_gold(tabelas)
    gold.gravar_gold(tabelas, cam["gold"])
    print(f"[gold] filtro de estagiários nas comparações salariais: {cfg['gold']['excluir_estagiarios']} | "
          f"grupo mínimo: {cfg['gold']['tamanho_minimo_grupo']}")
    for nome in tabelas:
        n = spark.read.parquet(f"{cam['gold']}/{nome}").count()
        print(f"[gold] {nome}: {n} linhas")
    spark.stop()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--etapa", choices=["bronze", "silver", "gold", "tudo"], default="tudo")
    args = ap.parse_args()
    cfg = carregar_config()
    cam = caminhos(cfg)
    if cam["ambiente"] != "local":
        sys.exit("run_local.py é só para ambiente: local. Para a AWS use o script do job do Glue.")
    if args.etapa in ("bronze", "tudo"):
        etapa_bronze(cfg, cam)
    if args.etapa in ("silver", "tudo"):
        etapa_silver(cfg, cam)
    if args.etapa in ("gold", "tudo"):
        etapa_gold(cfg, cam)
