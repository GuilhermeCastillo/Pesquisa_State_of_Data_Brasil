"""Gold: uma tabela por pergunta de negócio, a partir da Silver.

Regra do projeto: a Silver preserva todas as linhas e a Gold decide a população de cada análise.
Os parâmetros (filtro de estagiários, tamanho mínimo de grupo) vêm de config/projeto.yaml.

Definições que valem para todas as tabelas:
- Remuneração = ponto médio da faixa salarial (a pesquisa só tem faixas). Cuidado: a MEDIANA de dado em
  faixas anda "em degraus" (ela cai numa faixa ou na vizinha sem que a distribuição tenha mudado de
  verdade), então comparar medianas entre anos ou grupos pode enganar. Por isso as tabelas trazem também
  a média e o % acima de R$ 12 mil (pct_acima_12k), que variam de forma mais estável.
- Grupos com menos de `tamanho_minimo_grupo` respondentes ficam marcados como amostra_pequena = true.
- Nível comparável inclui "Gestor" e soma Staff+ a Sênior (ver de-para).
"""
from functools import reduce

from pyspark.sql import DataFrame, Window, functions as F

LIMITE_ALTA = 12001   # início da faixa "de R$ 12.001 a R$ 16.000": acima de R$ 12 mil por mês


def ler_silver(spark, caminhos):
    resp = spark.read.parquet(f"{caminhos['silver']}/silver_respondentes")
    tec = spark.read.parquet(f"{caminhos['silver']}/silver_tecnologias")
    return resp, tec


def base_salario(resp, excluir_estagiarios):
    """Quem trabalha e tem faixa salarial. Estagiários saem só se o parâmetro mandar."""
    df = resp.where(F.col("flag_trabalhando") & F.col("salario_ponto_medio").isNotNull())
    if excluir_estagiarios:
        df = df.where(F.col("situacao_de_trabalho") != "Estagiário")
    return df


def _uniao(partes):
    return reduce(DataFrame.unionByName, partes)


# ----------------------------------------------------------------------------- 1. estrutura do mercado
def gold_perfil_mercado(resp):
    """Distribuição de perfis por ano. Perfil pessoal usa todos os respondentes; dimensões do
    trabalho usam só quem trabalha. pct = n / n_base (respondentes com a dimensão preenchida)."""
    trabalhando = resp.where("flag_trabalhando")
    dims = [  # (dimensão, coluna, população)
        ("genero", "genero", "todos"), ("faixa_idade", "faixa_idade", "todos"),
        ("regiao", "regiao_onde_mora", "todos"), ("nivel_de_ensino", "nivel_de_ensino", "todos"),
        ("area_de_formacao", "area_de_formacao", "todos"), ("situacao_de_trabalho", "situacao_de_trabalho", "todos"),
        ("setor", "setor", "trabalhando"), ("porte_empresa", "numero_de_funcionarios", "trabalhando"),
        ("modelo_trabalho_atual", "modelo_trabalho_atual", "trabalhando"), ("nivel", "nivel_comparavel", "trabalhando"),
        ("cargo", "cargo_harmonizado", "trabalhando"), ("tempo_experiencia_dados", "tempo_experiencia_dados_comparavel", "trabalhando"),
    ]
    partes = []
    for dim, col, pop in dims:
        base = trabalhando if pop == "trabalhando" else resp
        g = base.where(F.col(col).isNotNull()).groupBy("ano_pesquisa", col).agg(F.count("*").alias("n"))
        w = Window.partitionBy("ano_pesquisa")
        partes.append(g.select("ano_pesquisa", F.lit(dim).alias("dimensao"), F.lit(pop).alias("populacao"),
                               F.col(col).cast("string").alias("categoria"), "n", F.sum("n").over(w).alias("n_base")))
    return _uniao(partes).withColumn("pct", F.round(F.col("n") / F.col("n_base") * 100, 2))


# ----------------------------------------------------------------------------- 2 e 6. remuneração
_CORTES = [
    ("geral", []), ("nivel", ["nivel_comparavel"]), ("cargo", ["cargo_harmonizado"]),
    ("cargo x nivel", ["cargo_harmonizado", "nivel_comparavel"]),
    ("regiao", ["regiao_onde_mora"]), ("regiao x nivel", ["regiao_onde_mora", "nivel_comparavel"]),
    ("modelo_trabalho", ["modelo_trabalho_atual"]), ("modelo x nivel", ["modelo_trabalho_atual", "nivel_comparavel"]),
    ("regiao x modelo", ["regiao_onde_mora", "modelo_trabalho_atual"]),
    ("setor", ["setor"]), ("porte_empresa", ["numero_de_funcionarios"]),
    ("tempo_experiencia", ["tempo_experiencia_dados_comparavel"]),
]


def gold_remuneracao(base, minimo):
    """Estatísticas de remuneração em vários cortes (formato longo: corte, categoria_1, categoria_2).
    Cortes por cargo excluem gestores (eles respondem cargo_como_gestor, não cargo_atual)."""
    partes = []
    for nome, dims in _CORTES:
        d = base
        for c in dims:
            d = d.where(F.col(c).isNotNull())
        g = d.groupBy("ano_pesquisa", *dims).agg(
            F.count("*").alias("n"),
            F.round(F.avg("salario_ponto_medio"), 0).alias("media_salario"),
            F.expr("percentile(salario_ponto_medio, 0.5)").alias("mediana_salario"),
            F.expr("percentile(salario_ponto_medio, 0.25)").alias("p25_salario"),
            F.expr("percentile(salario_ponto_medio, 0.75)").alias("p75_salario"),
            F.round(F.avg((F.col("salario_min") >= LIMITE_ALTA).cast("int")) * 100, 1).alias("pct_acima_12k"))
        c1 = F.col(dims[0]).cast("string") if len(dims) > 0 else F.lit("Todos")
        c2 = F.col(dims[1]).cast("string") if len(dims) > 1 else F.lit(None).cast("string")
        partes.append(g.select("ano_pesquisa", F.lit(nome).alias("corte"), c1.alias("categoria_1"), c2.alias("categoria_2"),
                               "n", "media_salario", "mediana_salario", "p25_salario", "p75_salario", "pct_acima_12k"))
    return _uniao(partes).withColumn("amostra_pequena", F.col("n") < minimo)


# ----------------------------------------------------------------------------- 3. diversidade de gênero
_DIMENSOES_GENERO = [("geral", None), ("nivel", "nivel_comparavel"), ("cargo", "cargo_harmonizado")]


def gold_genero(resp, minimo):
    """Composição por gênero entre quem trabalha, no geral, por nível e por cargo."""
    base = resp.where(F.col("flag_trabalhando") & F.col("genero").isNotNull())
    partes = []
    for dim, col in _DIMENSOES_GENERO:
        d = base if col is None else base.where(F.col(col).isNotNull())
        chaves = ["ano_pesquisa"] + ([col] if col else [])
        g = d.groupBy(*chaves, "genero").agg(F.count("*").alias("n"))
        w = Window.partitionBy(*chaves)
        cat = F.col(col).cast("string") if col else F.lit("Todos")
        partes.append(g.select("ano_pesquisa", F.lit(dim).alias("dimensao"), cat.alias("categoria"), "genero", "n",
                               F.sum("n").over(w).alias("n_base")))
    return (_uniao(partes).withColumn("pct", F.round(F.col("n") / F.col("n_base") * 100, 2))
            .withColumn("amostra_pequena", F.col("n_base") < minimo))


def gold_gap_salarial(base, minimo):
    """Diferença de remuneração entre homens e mulheres, por três métricas (use mais de uma):
    - gap_media_pct: (média masc - média fem) / média masc
    - dif_pp_acima_12k: pontos percentuais a mais de homens do que de mulheres ganhando mais de R$ 12 mil
    - gap_mediana_pct: baseado na mediana. Atenção: em dado de faixas ele salta de forma enganosa
      (ex.: 30% em um ano e 0% no seguinte só porque a mediana mudou de faixa). Não use sozinho.
    Só Masculino e Feminino: os demais grupos são pequenos demais."""
    sal = base.where(F.col("genero").isin("Masculino", "Feminino"))
    masc, fem = F.col("genero") == "Masculino", F.col("genero") == "Feminino"
    alta = (F.col("salario_min") >= LIMITE_ALTA).cast("int")
    partes = []
    for dim, col in _DIMENSOES_GENERO:
        d = sal if col is None else sal.where(F.col(col).isNotNull())
        chaves = ["ano_pesquisa"] + ([col] if col else [])
        g = d.groupBy(*chaves).agg(
            F.sum(masc.cast("int")).alias("n_masculino"), F.sum(fem.cast("int")).alias("n_feminino"),
            F.avg(F.when(masc, F.col("salario_ponto_medio"))).alias("media_masculino"),
            F.avg(F.when(fem, F.col("salario_ponto_medio"))).alias("media_feminino"),
            F.expr("percentile(CASE WHEN genero = 'Masculino' THEN salario_ponto_medio END, 0.5)").alias("mediana_masculino"),
            F.expr("percentile(CASE WHEN genero = 'Feminino' THEN salario_ponto_medio END, 0.5)").alias("mediana_feminino"),
            (F.avg(F.when(masc, alta)) * 100).alias("pct_acima_12k_masculino"),
            (F.avg(F.when(fem, alta)) * 100).alias("pct_acima_12k_feminino"))
        cat = F.col(col).cast("string") if col else F.lit("Todos")
        partes.append(g.select("ano_pesquisa", F.lit(dim).alias("dimensao"), cat.alias("categoria"), "n_masculino", "n_feminino",
                               F.round("media_masculino", 0).alias("media_masculino"), F.round("media_feminino", 0).alias("media_feminino"),
                               "mediana_masculino", "mediana_feminino",
                               F.round("pct_acima_12k_masculino", 1).alias("pct_acima_12k_masculino"),
                               F.round("pct_acima_12k_feminino", 1).alias("pct_acima_12k_feminino")))
    return (_uniao(partes)
            .withColumn("gap_media_pct", F.round((F.col("media_masculino") - F.col("media_feminino")) / F.col("media_masculino") * 100, 1))
            .withColumn("dif_pp_acima_12k", F.round(F.col("pct_acima_12k_masculino") - F.col("pct_acima_12k_feminino"), 1))
            .withColumn("gap_mediana_pct", F.round((F.col("mediana_masculino") - F.col("mediana_feminino")) / F.col("mediana_masculino") * 100, 1))
            .withColumn("amostra_pequena", F.least(F.col("n_masculino"), F.col("n_feminino")) < minimo))


# ----------------------------------------------------------------------------- 4. tecnologias
def gold_tecnologias_adocao(tec):
    """% de adoção por tecnologia. Denominador = respondentes que responderam aquele bloco no ano
    (quem não viu a pergunta não entra). Opções que só existem em alguns anos aparecem só nesses anos."""
    denom = tec.groupBy("ano_pesquisa", "bloco").agg(F.countDistinct("id_respondente").alias("n_respondentes"))
    num = tec.groupBy("ano_pesquisa", "bloco", "opcao").agg(F.sum("usa").alias("n_usa"))
    w = Window.partitionBy("ano_pesquisa", "bloco").orderBy(F.desc("pct_adocao"))
    return (num.join(denom, ["ano_pesquisa", "bloco"])
            .withColumn("pct_adocao", F.round(F.col("n_usa") / F.col("n_respondentes") * 100, 2))
            .withColumn("ranking", F.rank().over(w)))


# ----------------------------------------------------------------------------- 5. inteligência artificial
def gold_ia_adocao(resp, minimo):
    """Adoção de IA no trabalho entre quem respondeu o bloco. "Usa alguma" = marcou ao menos uma das
    4 opções de uso. Quem marcou "não uso" e também alguma ferramenta conta como usuário e é
    contabilizado em n_contradicoes (para ficar visível, não escondido)."""
    ia = resp.where(F.col("ia_nao_usa").isNotNull())
    usa = F.when((F.col("ia_usa_gratuita") == 1) | (F.col("ia_usa_paga_propria") == 1) |
                 (F.col("ia_empresa_paga") == 1) | (F.col("ia_usa_copilot") == 1), 1).otherwise(0)
    ia = ia.withColumn("usa_alguma", usa).withColumn("contradicao", ((F.col("ia_nao_usa") == 1) & (usa == 1)).cast("int"))
    partes = []
    for dim, col in _DIMENSOES_GENERO:
        d = ia if col is None else ia.where(F.col(col).isNotNull())
        chaves = ["ano_pesquisa"] + ([col] if col else [])
        g = d.groupBy(*chaves).agg(
            F.count("*").alias("n_respondentes"),
            F.round(F.avg("usa_alguma") * 100, 1).alias("pct_usa_alguma"),
            F.round(F.avg("ia_nao_usa") * 100, 1).alias("pct_nao_usa"),
            F.round(F.avg("ia_usa_gratuita") * 100, 1).alias("pct_gratuita"),
            F.round(F.avg("ia_usa_paga_propria") * 100, 1).alias("pct_paga_propria"),
            F.round(F.avg("ia_empresa_paga") * 100, 1).alias("pct_empresa_paga"),
            F.round(F.avg("ia_usa_copilot") * 100, 1).alias("pct_copilot"),
            F.sum("contradicao").alias("n_contradicoes"))
        cat = F.col(col).cast("string") if col else F.lit("Todos")
        partes.append(g.select("ano_pesquisa", F.lit(dim).alias("dimensao"), cat.alias("categoria"), "n_respondentes",
                               "pct_usa_alguma", "pct_nao_usa", "pct_gratuita", "pct_paga_propria", "pct_empresa_paga",
                               "pct_copilot", "n_contradicoes"))
    return _uniao(partes).withColumn("amostra_pequena", F.col("n_respondentes") < minimo)


# ----------------------------------------------------------------------------- 7. oportunidades e desafios
def gold_satisfacao_mobilidade(resp, minimo):
    """Satisfação e intenção de mudar de emprego: indicador de risco de retenção para quem contrata."""
    base = resp.where("flag_trabalhando")
    p = F.col("planos_mudar_emprego_6m")
    base = (base
            .withColumn("em_busca", p.startswith("Estou em busca").cast("int"))
            .withColumn("busca_so_exterior", p.contains("apenas fora do Brasil").cast("int"))
            .withColumn("aberto", p.startswith("Não estou buscando, mas").cast("int"))
            .withColumn("nao_pretende", p.startswith("Não estou buscando e").cast("int")))
    partes = []
    for dim, col in _DIMENSOES_GENERO:
        d = base if col is None else base.where(F.col(col).isNotNull())
        chaves = ["ano_pesquisa"] + ([col] if col else [])
        g = d.groupBy(*chaves).agg(
            F.count("*").alias("n"),
            F.round(F.avg("satisfeito_atualmente") * 100, 1).alias("pct_satisfeito"),
            F.round(F.avg("em_busca") * 100, 1).alias("pct_em_busca"),
            F.round(F.avg("busca_so_exterior") * 100, 1).alias("pct_busca_so_exterior"),
            F.round(F.avg("aberto") * 100, 1).alias("pct_aberto"),
            F.round(F.avg("nao_pretende") * 100, 1).alias("pct_nao_pretende"))
        cat = F.col(col).cast("string") if col else F.lit("Todos")
        partes.append(g.select("ano_pesquisa", F.lit(dim).alias("dimensao"), cat.alias("categoria"), "n", "pct_satisfeito",
                               "pct_em_busca", "pct_busca_so_exterior", "pct_aberto", "pct_nao_pretende"))
    return _uniao(partes).withColumn("amostra_pequena", F.col("n") < minimo)


# ----------------------------------------------------------------------------- orquestração
def construir_gold(spark, cfg, caminhos):
    """Devolve {nome_da_tabela: DataFrame}. Lê só da Silver."""
    resp, tec = ler_silver(spark, caminhos)
    excluir = bool(cfg["gold"]["excluir_estagiarios"])
    minimo = int(cfg["gold"]["tamanho_minimo_grupo"])
    sal = base_salario(resp, excluir)
    return {
        "gold_perfil_mercado": gold_perfil_mercado(resp),
        "gold_remuneracao": gold_remuneracao(sal, minimo),
        "gold_genero": gold_genero(resp, minimo),
        "gold_gap_salarial": gold_gap_salarial(sal, minimo),
        "gold_tecnologias_adocao": gold_tecnologias_adocao(tec),
        "gold_ia_adocao": gold_ia_adocao(resp, minimo),
        "gold_satisfacao_mobilidade": gold_satisfacao_mobilidade(resp, minimo),
    }


def validar_gold(tabelas):
    """Verificações de consistência interna. Falha alto se algo não fechar."""
    erros = []
    p = tabelas["gold_perfil_mercado"].groupBy("ano_pesquisa", "dimensao").agg(
        F.sum("n").alias("soma"), F.first("n_base").alias("base"), F.sum("pct").alias("pct")).collect()
    erros += [f"perfil {r.ano_pesquisa}/{r.dimensao}: soma de n != n_base" for r in p if r.soma != r.base]
    erros += [f"perfil {r.ano_pesquisa}/{r.dimensao}: pct soma {r.pct}" for r in p if abs(r.pct - 100) > 0.5]
    g = tabelas["gold_genero"].groupBy("ano_pesquisa", "dimensao", "categoria").agg(F.sum("pct").alias("pct")).collect()
    erros += [f"genero {r.ano_pesquisa}/{r.dimensao}/{r.categoria}: pct soma {r.pct}" for r in g if abs(r.pct - 100) > 0.5]
    m = tabelas["gold_satisfacao_mobilidade"].where(F.col("dimensao") == "geral").collect()
    erros += [f"mobilidade {r.ano_pesquisa}: busca+aberto+nao_pretende = "
              f"{round(r.pct_em_busca + r.pct_aberto + r.pct_nao_pretende, 1)}" for r in m
              if abs(r.pct_em_busca + r.pct_aberto + r.pct_nao_pretende - 100) > 0.5]
    t = tabelas["gold_tecnologias_adocao"].where("pct_adocao > 100 OR pct_adocao < 0").count()
    if t:
        erros.append(f"tecnologias: {t} linhas com pct fora de 0..100")
    if erros:
        raise ValueError("Gold inconsistente:\n  " + "\n  ".join(erros))


def gravar_gold(tabelas, caminho_gold):
    """Uma pasta Parquet por tabela (poucas linhas, então um arquivo só)."""
    for nome, df in tabelas.items():
        df.coalesce(1).write.mode("overwrite").parquet(f"{caminho_gold}/{nome}")
