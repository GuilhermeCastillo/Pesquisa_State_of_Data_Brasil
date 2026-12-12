"""Simula o Athena localmente: roda um arquivo .sql sobre as tabelas da Gold usando DuckDB.

Uso (de dentro da pasta ferramentas_opcionais):
    python src/consultar_local.py ../03_aws/consultas_athena/01_adocao_ia_por_ano.sql
    python src/consultar_local.py --todas          # roda todos os .sql da pasta sql/

Por quê DuckDB: lê os mesmos arquivos Parquet que o Athena lê no S3, com SQL quase idêntico.
Diferenças pequenas de dialeto podem existir; por isso o checklist do lab inclui rodar cada .sql no Athena.
"""
import sys
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent))
from config import RAIZ_PROJETO, carregar_config, caminhos  # noqa: E402


def conectar():
    cam = caminhos(carregar_config())
    if cam["ambiente"] != "local":
        sys.exit("consultar_local.py é só para ambiente: local. Na AWS, use o Athena.")
    con = duckdb.connect()
    for pasta in sorted(cam["gold_dir"].iterdir()):
        if pasta.is_dir():  # cada tabela é uma pasta de Parquet; vira uma "view" com o mesmo nome
            con.execute(f"CREATE VIEW {pasta.name} AS SELECT * FROM read_parquet('{pasta.as_posix()}/*.parquet')")
    return con


def rodar(con, arquivo):
    print(f"\n=== {arquivo.name} ===")
    print(con.sql(arquivo.read_text(encoding="utf-8")).df().to_string(index=False))


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    con = conectar()
    arquivos = sorted((RAIZ_PROJETO.parent / "03_aws" / "consultas_athena").glob("*.sql")) if sys.argv[1] == "--todas" else [Path(sys.argv[1])]
    for a in arquivos:
        rodar(con, a)
