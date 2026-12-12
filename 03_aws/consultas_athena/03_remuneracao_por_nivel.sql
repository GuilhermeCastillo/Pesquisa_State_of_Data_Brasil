-- Perguntas 2 e 6: remuneração por nível. Use média e pct_acima_12k; a mediana de dado em faixas é "em degraus".
SELECT categoria_1 AS nivel, ano_pesquisa, n, media_salario, pct_acima_12k, amostra_pequena
FROM gold_remuneracao
WHERE corte = 'nivel'
ORDER BY nivel, ano_pesquisa
