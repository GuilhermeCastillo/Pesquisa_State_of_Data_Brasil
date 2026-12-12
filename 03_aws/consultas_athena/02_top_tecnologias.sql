-- Pergunta 4: quais tecnologias têm maior adoção? Top 3 de bancos de dados e cloud em cada ano.
SELECT bloco, ano_pesquisa, ranking, opcao, pct_adocao, n_respondentes
FROM gold_tecnologias_adocao
WHERE bloco IN ('bancos_de_dados', 'cloud') AND ranking <= 3
ORDER BY bloco, ano_pesquisa, ranking
