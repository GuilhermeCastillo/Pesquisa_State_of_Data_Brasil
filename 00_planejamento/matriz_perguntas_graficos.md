# Perguntas do desafio, tabelas e gráficos

Para cada pergunta do enunciado, o que a responde e o que lembrar ao ler os números. Os gráficos estão em 04_analises/graficos e são gerados pelo notebook 04_analises_graficos.ipynb.

## Como está estruturado o mercado brasileiro de dados?

Tabela: gold_perfil_mercado. Gráficos 1 a 4 (região, nível de carreira, cargos e modelo de trabalho).
Cuidado: perfil pessoal usa todos os respondentes, e nível, cargo e modelo de trabalho usam só quem trabalha. Gestores aparecem em nível, mas não em cargo.

## Quais perfis profissionais são mais valorizados?

Tabela: gold_remuneracao. Gráficos 5 a 7 (remuneração por cargo, por nível e por cargo e nível).
Cuidado: a remuneração vem em faixas, então usamos o ponto médio. Prefira a média e o percentual acima de R$ 12 mil à mediana, que anda em degraus. Estagiários ficam fora dessas comparações, e grupos com menos de 30 pessoas também.

## Qual é o cenário de diversidade de gênero?

Tabelas: gold_genero e gold_gap_salarial. Gráficos 8 a 10 (proporção de mulheres, por nível e por cargo, e diferença de remuneração).
Cuidado: a diferença pela mediana não é usada, porque dava 30% em 2023 e 0% nos anos seguintes por efeito das faixas. Pela média a diferença é estável, em torno de 16%.

## Quais tecnologias apresentam maior adoção?

Tabela: gold_tecnologias_adocao. Gráficos 11 a 14 (bancos de dados, cloud, ferramentas de BI e linguagens).
Cuidado: linguagens só têm uso diário em 2023 e 2024. Os rótulos de cloud de 2023 estavam deslocados no arquivo original e foram corrigidos (veja o log de decisões).

## Qual é o índice de adoção de IA e seu impacto?

Tabelas: gold_ia_adocao e o bloco de uso de IA na empresa de gold_tecnologias_adocao. Gráficos 15 a 17.
Cuidado: a pesquisa mede adoção e quem paga pela ferramenta, mas não mede ganho de produtividade. O "impacto" deve ser apresentado como mudança na adoção e no investimento das empresas. Gestores não respondem o bloco individual de IA.

## Existem diferenças relevantes entre regiões, senioridades ou modelos de trabalho?

Tabela: gold_remuneracao. Gráficos 6, 18 e 19 (nível, região e modelo de trabalho, e região por nível).
Cuidado: as mesmas das comparações de remuneração.

## Quais oportunidades e desafios para empresas que querem investir em dados e IA?

Tabela: gold_satisfacao_mobilidade. Gráfico 20 (satisfação e busca ativa por oportunidades), combinado com as conclusões das perguntas anteriores.
Cuidado: satisfação e intenção de mudar de emprego indicam risco de retenção.
