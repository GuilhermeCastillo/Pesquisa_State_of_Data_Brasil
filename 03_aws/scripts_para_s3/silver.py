"""Silver de respondentes: harmoniza as 3 pesquisas (2023, 2024, 2025) em uma tabela única.

Princípios:
- Só PySpark (DataFrame API). Nada de GlueContext, então o mesmo código roda local e no Glue.
- O código não "sabe" nomes de coluna: tudo vem do de-para (docs/02_de_para_*.csv).
- Falha alto: se algum valor não tiver destino no mapa ou virar nulo na conversão,
  o processamento para com uma mensagem clara, em vez de gerar dado errado em silêncio.
"""
from functools import reduce

from pyspark.sql import DataFrame, SparkSession, functions as F

_VERDADEIROS = ["1", "1.0", "TRUE", "SIM"]
_FALSOS = ["0", "0.0", "FALSE", "NAO", "NÃO"]
_MAPAS_NO_LUGAR = ["faixa_salarial", "numero_de_funcionarios", "area_de_formacao", "funcao_de_atuacao"]


# ----------------------------------------------------------------------------- utilidades
def _bt(nome):
    """Coloca crases no nome da coluna. Necessário porque os nomes têm ponto, aspas e parênteses
    (ex.: '1.a_idade', "('P1_b ', 'Genero')"), que o Spark interpretaria como sintaxe."""
    return "`" + nome.replace("`", "``") + "`"


def _ler_csv(spark, caminho):
    return (spark.read.option("header", True).option("multiLine", True)
            .option("escape", '"').option("encoding", "UTF-8").csv(caminho))


def _mapear(coluna, dicionario):
    """Traduz valores com uma cadeia de WHEN. Valor ausente do dicionário vira nulo.
    (Não usa mapa/element_at porque o comportamento para chave ausente muda entre versões do Spark.)"""
    expr = None
    for chave, valor in dicionario.items():
        cond = coluna == F.lit(chave)
        expr = F.when(cond, valor) if expr is None else expr.when(cond, valor)
    return expr if expr is not None else F.lit(None)


# ----------------------------------------------------------------------------- de-para
def _carregar_lista(spark, caminho):
    """Lê um CSV pequeno de de-para para uma lista de dicionários."""
    df = _ler_csv(spark, caminho)
    for c in df.columns:                           # arquivos salvos com BOM trazem um caractere invisível no 1º nome
        limpo = c.replace("\ufeff", "").strip()
        if limpo != c:
            df = df.withColumnRenamed(c, limpo)
    return [r.asDict() for r in df.collect()]


def ler_depara(spark, pasta_docs):
    """Lê os dois CSVs do de-para de respondentes."""
    colunas = _carregar_lista(spark, f"{pasta_docs}/02_de_para_colunas.csv")
    categorias = _carregar_lista(spark, f"{pasta_docs}/02_de_para_categorias.csv")
    colunas.sort(key=lambda r: int(r["ordem"]))
    return colunas, categorias


def montar_mapas(categorias):
    """{variavel_destino: {'origem': coluna de origem, 'valores': {valor_origem: harmonizado},
    'faixas': {valor_origem: (min, max, ponto_medio)}}}"""
    mapas = {}
    for r in categorias:
        m = mapas.setdefault(r["variavel_destino"], {"origem": r["variavel_origem"], "valores": {}, "faixas": {}})
        m["valores"][r["valor_origem"]] = r["valor_harmonizado"]
        if r.get("limite_min") not in (None, ""):
            maximo = None if r.get("limite_max") in (None, "") else int(float(r["limite_max"]))
            m["faixas"][r["valor_origem"]] = (int(float(r["limite_min"])), maximo, float(r["ponto_medio"]))
    return mapas


# ----------------------------------------------------------------------------- leitura e tipagem
def ler_bronze(spark, caminho_bronze, ano, arquivo):
    """Lê o CSV bruto de um ano. Tudo entra como texto: a tipagem é decidida pelo de-para."""
    return _ler_csv(spark, f"{caminho_bronze}/ano_pesquisa={ano}/{arquivo}")


def _binario(coluna_trim):
    """0/1 a partir dos dois formatos do dataset: 0/1 (2023, 2025) e TRUE/FALSE (2024). Outro valor vira nulo."""
    u = F.upper(coluna_trim)
    return F.when(u.isin(_VERDADEIROS), F.lit(1)).when(u.isin(_FALSOS), F.lit(0))


def _expr_tipada(nome_origem, tipo):
    c = F.trim(F.col(_bt(nome_origem)))
    if tipo in ("categoria", "string"):
        return F.when(c == "", F.lit(None)).otherwise(c)
    if tipo == "inteiro":
        return F.expr(f"try_cast(try_cast(trim({_bt(nome_origem)}) as double) as int)")
    if tipo in ("0/1", "booleano"):
        binario = _binario(c)
        return binario if tipo == "0/1" else (binario == 1)
    raise ValueError(f"tipo desconhecido no de-para: {tipo}")


def selecionar_e_tipar(df, ano, colunas):
    """Seleciona só as colunas do de-para, renomeia e converte o tipo."""
    saida = [
        _expr_tipada(r[f"origem_{ano}"], r["tipo"]).alias(r["coluna_silver"])
        for r in colunas if r[f"origem_{ano}"] != "derivada"
    ]
    return df.select(*saida).withColumn("ano_pesquisa", F.lit(ano).cast("int"))


def validar_conversao(df_bruto, df_tipado, ano, colunas):
    """Compara, coluna a coluna, quantos valores não nulos existiam antes e depois da conversão.
    Se algum valor virou nulo, o formato não foi reconhecido (ex.: um novo jeito de escrever TRUE)."""
    fontes = [(r["coluna_silver"], r[f"origem_{ano}"]) for r in colunas if r[f"origem_{ano}"] != "derivada"]
    antes = df_bruto.agg(*[F.count(F.col(_bt(o))).alias(n) for n, o in fontes]).collect()[0].asDict()
    depois = df_tipado.agg(*[F.count(F.col(n)).alias(n) for n, _ in fontes]).collect()[0].asDict()
    perdas = {n: (antes[n], depois[n]) for n, _ in fontes if depois[n] < antes[n]}
    if perdas:
        raise ValueError(f"[{ano}] valores perdidos na conversão de tipo (antes, depois): {perdas}")


def deduplicar(df, ano):
    """Remove linhas repetidas do mesmo respondente. Só remove se forem cópias exatas; se um
    mesmo ID tiver respostas diferentes, para e avisa (decisão humana)."""
    por_id = df.dropDuplicates(["id_respondente"])
    n_antes, n_ids = df.count(), por_id.count()
    if df.dropDuplicates().count() != n_ids:
        raise ValueError(f"[{ano}] há IDs repetidos com respostas diferentes; revisar antes de deduplicar")
    return por_id, n_antes - n_ids


# ----------------------------------------------------------------------------- mapas e derivadas
def aplicar_mapas_e_derivadas(df, mapas):
    # 1) salário em números, a partir da faixa ORIGINAL (a tabela de-para tem os limites por valor de origem)
    faixas = mapas["faixa_salarial"]["faixas"]
    df = (df
          .withColumn("salario_min", _mapear(F.col("faixa_salarial"), {k: F.lit(v[0]) for k, v in faixas.items()}).cast("int"))
          .withColumn("salario_max", _mapear(F.col("faixa_salarial"), {k: F.lit(v[1]) for k, v in faixas.items()}).cast("int"))
          .withColumn("salario_ponto_medio", _mapear(F.col("faixa_salarial"), {k: F.lit(v[2]) for k, v in faixas.items()}).cast("double")))

    # 2) colunas novas a partir de uma coluna de origem
    originais = {  # coluna nova -> coluna da qual vem
        "cargo_harmonizado": "cargo_atual",
        "tempo_experiencia_dados_comparavel": "tempo_experiencia_dados",
    }
    verificacoes = []
    for destino, origem in originais.items():
        df = df.withColumn(destino, _mapear(F.col(origem), mapas[destino]["valores"]))
        verificacoes.append((origem, destino))

    # 3) rótulos equivalentes padronizados no lugar (guarda a original só para conferir)
    for nome in _MAPAS_NO_LUGAR:
        df = df.withColumn(f"_orig_{nome}", F.col(nome)).withColumn(nome, _mapear(F.col(nome), mapas[nome]["valores"]))
        verificacoes.append((f"_orig_{nome}", nome))

    # 4) indicadores e nível de carreira
    df = df.withColumn("flag_trabalhando", F.col("setor").isNotNull())
    carreira = (F.when(~F.col("flag_trabalhando"), F.lit(None).cast("string"))
                .when(F.col("atua_como_gestor") == 1, F.lit("Gestor"))
                .otherwise(F.col("nivel")))
    df = df.withColumn("nivel_carreira", carreira)
    df = df.withColumn("nivel_comparavel",
                       F.coalesce(_mapear(F.col("nivel_carreira"), mapas["nivel_comparavel"]["valores"]), F.col("nivel_carreira")))

    # 5) todo valor de origem precisa ter ganhado destino
    contagem = df.agg(*[
        F.sum(F.when(F.col(o).isNotNull() & F.col(d).isNull(), 1).otherwise(0)).alias(f"{o}->{d}")
        for o, d in verificacoes
    ] + [F.sum(F.when(F.col("faixa_salarial").isNotNull() & F.col("salario_min").isNull(), 1).otherwise(0)).alias("faixa->salario")]
    ).collect()[0].asDict()
    sem_destino = {k: v for k, v in contagem.items() if v}
    if sem_destino:
        raise ValueError(f"valores sem destino no de-para de categorias: {sem_destino}")
    return df.drop(*[f"_orig_{n}" for n in _MAPAS_NO_LUGAR])


# ----------------------------------------------------------------------------- orquestração
def construir_silver_respondentes(spark, cfg, caminhos):
    """Lê os 3 anos da Bronze e devolve (DataFrame da Silver, relatório por ano)."""
    colunas, categorias = ler_depara(spark, caminhos["docs"])
    mapas = montar_mapas(categorias)
    partes, relatorio = [], []
    for ano in cfg["anos"]:
        bruto = ler_bronze(spark, caminhos["bronze"], ano, cfg["arquivos_bronze"][ano])
        tipado = selecionar_e_tipar(bruto, ano, colunas)
        validar_conversao(bruto, tipado, ano, colunas)
        tipado = tipado.withColumn("id_respondente", F.concat_ws("_", F.col("ano_pesquisa").cast("string"), F.col("id_original")))
        linhas_brutas = bruto.count()
        tipado, removidas = deduplicar(tipado, ano)
        relatorio.append({"ano": ano, "linhas_brutas": linhas_brutas, "duplicadas_removidas": removidas})
        partes.append(tipado)

    df = aplicar_mapas_e_derivadas(reduce(DataFrame.unionByName, partes), mapas)

    esperadas = [r["coluna_silver"] for r in colunas]
    if set(esperadas) != set(df.columns):
        raise ValueError(f"código e de-para fora de sincronia. Só no de-para: {set(esperadas) - set(df.columns)}; "
                         f"só no código: {set(df.columns) - set(esperadas)}")
    return df.select(*esperadas), relatorio


def gravar_silver(df, caminho_silver, nome="silver_respondentes"):
    """Parquet particionado por ano_pesquisa. 'overwrite' torna a execução repetível."""
    destino = f"{caminho_silver}/{nome}"
    df.write.mode("overwrite").partitionBy("ano_pesquisa").parquet(destino)
    return destino


def resumo(spark, caminho_tabela):
    """Lê a Silver gravada e devolve um resumo por ano (conferência rápida)."""
    df = spark.read.parquet(caminho_tabela)
    return df.groupBy("ano_pesquisa").agg(
        F.count("*").alias("linhas"),
        F.sum(F.col("flag_trabalhando").cast("int")).alias("trabalhando"),
        F.sum((F.col("nivel_carreira") == "Gestor").cast("int")).alias("gestores"),
        F.round(F.avg("salario_ponto_medio"), 0).alias("salario_medio_faixas"),
    ).orderBy("ano_pesquisa")


# ----------------------------------------------------------------------------- silver_tecnologias
def construir_silver_tecnologias(spark, cfg, caminhos):
    """Formato longo: uma linha por respondente, bloco, opção e uso (0/1).

    Por quê: cada bloco de múltipla escolha é um conjunto de colunas 1/0 (bancos de dados tem 33).
    Em formato longo, "% de adoção por tecnologia e ano" vira um GROUP BY, e uma opção nova não exige
    mudar o schema. Valor nulo (pergunta não exibida ao respondente) não gera linha; o 0 gera, porque
    é ele que dá o denominador correto do percentual.
    """
    colunas, _ = ler_depara(spark, caminhos["docs"])
    id_origem = {a: next(r[f"origem_{a}"] for r in colunas if r["coluna_silver"] == "id_original") for a in cfg["anos"]}
    regras = _carregar_lista(spark, f"{caminhos['docs']}/02_de_para_tecnologias.csv")
    partes = []
    for ano in cfg["anos"]:
        mapa = [r for r in regras if int(r["ano_pesquisa"]) == ano]
        bruto = ler_bronze(spark, caminhos["bronze"], ano, cfg["arquivos_bronze"][ano])
        opcoes = [F.struct(F.lit(r["bloco"]).alias("bloco"),
                           F.lit(r["opcao_harmonizada"]).alias("opcao"),
                           _binario(F.trim(F.col(_bt(r["coluna_origem"])))).alias("usa")) for r in mapa]
        longo = (bruto.select(F.col(_bt(id_origem[ano])).alias("id_original"), F.explode(F.array(*opcoes)).alias("x"))
                 .select("id_original", "x.bloco", "x.opcao", "x.usa").where(F.col("usa").isNotNull()))
        # nenhum valor pode ter se perdido por formato desconhecido
        esperado = bruto.agg(*[F.count(F.col(_bt(r["coluna_origem"]))).alias(f"c{i}") for i, r in enumerate(mapa)]).collect()[0]
        esperado = sum(esperado)
        obtido = longo.count()
        if obtido != esperado:
            raise ValueError(f"[{ano}] tecnologias: {esperado - obtido} valores não reconhecidos (esperado {esperado}, obtido {obtido})")
        longo = longo.withColumn("ano_pesquisa", F.lit(ano).cast("int")).withColumn(
            "id_respondente", F.concat_ws("_", F.col("ano_pesquisa").cast("string"), F.col("id_original")))
        chave = ["id_respondente", "bloco", "opcao"]
        sem_repeticao = longo.dropDuplicates(chave)
        if longo.dropDuplicates().count() != sem_repeticao.count():
            raise ValueError(f"[{ano}] tecnologias: mesmo respondente com respostas diferentes; revisar")
        partes.append(sem_repeticao.select("id_respondente", "ano_pesquisa", "bloco", "opcao", F.col("usa").cast("int")))
    return reduce(DataFrame.unionByName, partes)


def resumo_tecnologias(spark, caminho_tabela):
    """Respondentes distintos por bloco e ano (o denominador da adoção) e nº de opções."""
    df = spark.read.parquet(caminho_tabela)
    return df.groupBy("bloco").pivot("ano_pesquisa").agg(F.countDistinct("id_respondente")).orderBy("bloco")
