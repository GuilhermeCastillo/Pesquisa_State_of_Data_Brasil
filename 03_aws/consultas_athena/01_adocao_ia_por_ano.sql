-- Pergunta 5: qual é o índice de adoção de IA e como evolui?
-- SQL simples (ANSI) para rodar igual no DuckDB (local) e no Athena (no Athena, selecione o banco "gold").
SELECT ano_pesquisa, n_respondentes, pct_usa_alguma, pct_nao_usa,
       pct_gratuita, pct_paga_propria, pct_empresa_paga, pct_copilot
FROM gold_ia_adocao
WHERE dimensao = 'geral'
ORDER BY ano_pesquisa
