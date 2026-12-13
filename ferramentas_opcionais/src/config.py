"""Leitura da configuração e resolução de caminhos, para a simulação local.

Por quê: o código de transformação nunca escreve um caminho "na mão". Ele recebe os
caminhos daqui, então a mesma função roda no seu computador e no Glue (lá, o job monta
seus próprios caminhos a partir do parâmetro raiz_lake; veja 03_aws/jobs_glue).
"""
from pathlib import Path
import yaml

RAIZ_PROJETO = Path(__file__).resolve().parents[1]


def _uri(caminho: Path) -> str:
    """URI 'file:///' SEM codificação de caracteres. O as_uri do pathlib troca espaço por %20, e o Spark
    então procura uma pasta chamada literalmente 'FASE%203' (que não existe). Esta versão funciona no
    Windows (file:///C:/Users/...) e no Linux (file:///home/...), inclusive com espaços no caminho."""
    return "file:///" + caminho.as_posix().lstrip("/")


def carregar_config(arquivo="config/projeto.yaml"):
    with open(RAIZ_PROJETO / arquivo, encoding="utf-8") as f:
        return yaml.safe_load(f)


def caminhos(cfg):
    """Devolve os caminhos usados pelo Spark (strings) e as pastas (Path), para o ambiente local."""
    base = cfg["local"]
    camadas = cfg["camadas"]
    lake = (RAIZ_PROJETO / base["raiz_lake"]).resolve()
    return {
        "ambiente": "local",
        "raw_dir": (RAIZ_PROJETO / base["raiz_raw"]).resolve(),
        "docs_dir": (RAIZ_PROJETO / base["raiz_docs"]).resolve(),
        "bronze_dir": lake / camadas["bronze"],
        "silver_dir": lake / camadas["silver"],
        "gold_dir": lake / camadas["gold"],
        "bronze": _uri(lake / camadas["bronze"]),
        "silver": _uri(lake / camadas["silver"]),
        "gold": _uri(lake / camadas["gold"]),
        "docs": _uri((RAIZ_PROJETO / base["raiz_docs"]).resolve()),
    }
