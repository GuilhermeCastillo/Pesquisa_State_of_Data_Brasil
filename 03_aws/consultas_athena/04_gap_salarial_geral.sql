-- Pergunta 3: diferença de remuneração entre homens e mulheres (três métricas; a da mediana não deve ser usada sozinha).
SELECT ano_pesquisa, n_masculino, n_feminino, media_masculino, media_feminino, gap_media_pct,
       pct_acima_12k_masculino, pct_acima_12k_feminino, dif_pp_acima_12k, gap_mediana_pct
FROM gold_gap_salarial
WHERE dimensao = 'geral'
ORDER BY ano_pesquisa
