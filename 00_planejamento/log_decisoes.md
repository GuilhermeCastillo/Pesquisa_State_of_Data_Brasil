# Log de decisões

Este arquivo registra o que decidimos no projeto e por quê, além dos problemas que encontramos nos dados. Serve para defender as escolhas na apresentação e para retomar o trabalho sem depender da memória de ninguém.

## Escopo e dados

Usamos as três últimas pesquisas, como o enunciado pede: 2023, 2024 e 2025. No Kaggle elas aparecem como State of Data Brazil 2023-2024, 2024-2025 e 2025-2026. As edições de 2021 e 2022 existem, mas ficaram de fora de propósito, para não arriscar a comparabilidade da entrega obrigatória.

Cada edição é identificada pelo ano da coleta (coluna ano_pesquisa), porque os títulos do Kaggle trazem dois anos e confundem os gráficos. As datas de envio confirmam 2024 (14/10 a 18/12 de 2024) e 2025 (20/10 a 22/12 de 2025). O arquivo de 2023 não tem coluna de data, então esse ano é uma inferência. Atenção ao comparar com os relatórios oficiais: o relatório mais novo chama a edição 2024-2025 de "edição de 2025".

Arquivos usados, com o hash md5 de cada um:

- state_of_data_2023.csv, 15.241.470 bytes, 5.293 linhas, md5 58a7902a45e2c9db285a9385304a141d
- state_of_data_2024.csv, 16.262.191 bytes, 5.217 linhas, md5 6681c80895efe2cd620ea7d55e1368e3
- state_of_data_2025.csv, 10.361.791 bytes, 3.495 linhas, md5 43a5b7fbd86634b7911a77140201f316

O arquivo de 2024 bate com o número de respondentes divulgado no relatório oficial (5.217). O de 2025 tem bem menos linhas que o de 2024, e não conseguimos confirmar o total oficial dessa edição. Ficou como pendência.

## Arquitetura

Um bucket no S3 com um prefixo por camada (bronze, silver, gold, config). A Bronze guarda os CSVs como vieram. Silver e Gold ficam em Parquet. A Silver é particionada por ano_pesquisa. O Glue Data Catalog tem um banco por camada. A Silver usa PySpark e a Gold usa Spark SQL e PySpark, em jobs do Glue. A análise usa o Athena para SQL e gráficos em notebook. Não usamos orquestrador: os jobs rodam manualmente, em ordem.

O código de transformação usa só a API de DataFrame do PySpark, sem recursos específicos do Glue, para rodar igual no computador e na AWS. Na AWS, os caminhos vêm do parâmetro --raiz_lake de cada job. No computador, vêm de ferramentas_opcionais/config/projeto.yaml.

A ingestão para o S3 foi feita pelo painel, com upload manual, por causa das limitações do laboratório. O script ferramentas_opcionais/src/aws_bronze.py faz o mesmo de forma automática, conferindo tamanho e md5 de cada arquivo, e ficou como alternativa.

## Decisões sobre os dados

A Silver mantém todas as linhas e a Gold decide a população de cada análise. Por isso estagiários ficam na Silver e saem das comparações salariais por um parâmetro da Gold (excluir_estagiarios). O motivo é que de 97% a 98% deles estão em faixas até R$ 4.000, contra 10% a 15% dos demais, e isso derrubaria a faixa de Júnior.

Gestores não respondem cargo atual nem nível: respondem "cargo como gestor". São 19% de quem trabalha em 2023 e 23% em 2025. Criamos nivel_carreira, que inclui a categoria Gestor, para eles não ficarem de fora das análises por nível.

Em 2025 aparece o nível Especialista/Staff+ (349 pessoas, cerca de 14% dos não gestores). Mantemos o nivel original e criamos nivel_comparavel, que soma Staff+ a Sênior, para comparar os três anos sem fingir que a queda de Sêniores é real.

Os cargos mudaram entre as edições. A categoria de engenharia e arquitetura de dados de 2023 foi dividida em duas em 2024, e juntamos as duas em cargo_harmonizado. Três cargos só existem em 2023 (Inteligência de Mercado, DBA e Economista, 64 pessoas) e foram mapeados por julgamento: Inteligência de Mercado para Analista de Negócios, DBA para Engenheiro/Arquiteto de Dados e Economista para Outra Opção. Esses três mapeamentos precisam de validação.

Tempo de experiência em dados tem faixas sobrepostas em 2023 (3 a 4, 4 a 6 e 5 a 6 anos). A coluna comparável junta as três em "de 3 a 6 anos".

Linguagens de programação: o uso diário só foi perguntado em 2023 e 2024. Em 2025 a pergunta virou "linguagem preferida", com várias respostas por pessoa. Tratamos como limitação e não montamos série de três anos para linguagens. A decisão é reversível, porque a Bronze guarda tudo.

A remuneração vem em faixas. Usamos o ponto médio de cada faixa e, na faixa aberta (acima de R$ 40.001), o limite inferior, que é conservador.

## Problemas encontrados nos dados

Os booleanos vêm como 0/1 em 2023 e 2025 e como TRUE/FALSE em 2024. O código normaliza os dois formatos e para se algum valor for perdido na conversão.

Os rótulos das três primeiras clouds do arquivo de 2023 estão deslocados. As colunas vêm rotuladas Azure, AWS e GCP, mas os dados seguem a ordem AWS, GCP, Azure, como em 2024 e 2025. A evidência é o cruzamento com a cloud preferida: quem prefere AWS marcou a coluna rotulada Azure em 63% dos casos, quem prefere Azure marcou a rotulada GCP em 62%, e quem prefere GCP marcou a rotulada AWS em 69%. Em 2024 e 2025, quem prefere uma cloud marca a coluna dela em cerca de 70% dos casos. O de-para de tecnologias corrige isso por posição. Sem a correção, pareceria que a AWS saltou 13 pontos em um ano.

A diferença salarial entre homens e mulheres calculada pela mediana engana, porque os dados são faixas: dava 30% em 2023 e 0% em 2024 e 2025 só porque a mediana caía em faixas diferentes. A Gold traz três métricas e a mediana não deve ser usada sozinha. Pela média, a diferença é estável (16,2%, 17,4% e 16,1%). Pelo percentual acima de R$ 12 mil, a diferença entre homens e mulheres é de 9,0, 12,3 e 6,6 pontos percentuais.

Há linhas duplicadas: 0 em 2023, 2 em 2024 e 1 em 2025. São cópias exatas e foram removidas. Se um mesmo ID tivesse respostas diferentes, o processamento pararia.

No bloco de IA, 44 respondentes marcaram "não uso" e também alguma ferramenta (26, 13 e 5 por ano). Contamos como usuários e deixamos o número visível em n_contradicoes.

As ferramentas de BI têm cinco opções que só existem em 2023 (Birst, IBM Analytics/Cognos, MicroStrategy, Mode e Tibco Spotfire). A categoria "Ciência de Dados / Inteligência Artificial" em área de formação só existe em 2025, e "Não atuo na área de dados" em função de atuação só existe em 2024 e 2025.

A maior parte dos nulos (de 57% a 62% das células) é estrutural: o questionário ramifica e muitas perguntas só aparecem para quem se encaixa. A faixa salarial, o setor e o modelo de trabalho ficam nulos exatamente nas mesmas linhas, e essas são as pessoas que não trabalham.

## Como rodamos na AWS

Por causa das limitações do Learner Lab, fizemos tudo pelo painel da AWS, sem credenciais de linha de comando. O código continua versionado nesta pasta e é enviado ou colado no painel. A Bronze foi montada no S3 por upload manual, em um bucket único com os prefixos bronze, silver, gold, config, scripts e athena-results. A Silver e a Gold rodaram como jobs do Glue Studio (editor de script), com perfil LabRole, 2 workers G.1X e timeout de 15 minutos. A lógica fica em silver.py e gold.py, enviados para a pasta scripts do bucket. Cada job é um arquivo pequeno (job_silver.py e job_gold.py) que lê o parâmetro --raiz_lake e chama essa lógica. As tabelas da Silver e da Gold foram catalogadas por crawlers e consultadas no Athena.

Os gráficos são feitos no computador, a partir de CSVs exportados do Athena. O Glue Notebook não foi confirmado no laboratório, e o enunciado não exige ferramenta de visualização.

## O que aprendemos na execução

O crawler da Bronze contou uma linha a mais por tabela, porque leu o cabeçalho como dado. Além disso, partiu a linha de nomes no meio dos nomes que têm vírgula entre aspas, o que indica que o leitor de CSV usado ignora aspas. Por isso a tabela da Bronze no catálogo não serve para análise. Os arquivos no S3 estão intactos, e a Silver lê os CSVs direto do S3, respeitando as aspas. Decidimos deixar a Bronze como está.

O primeiro erro do job da Silver foi "No module named silver": o Glue não encontrou a biblioteca. Corrigimos fazendo o script baixar o silver.py da pasta scripts do bucket quando não o encontra. O segundo erro foi a falta do parâmetro --raiz_lake nos Job parameters.

Na primeira execução o job usou 15 workers, que é o padrão do Glue, e passamos a usar 2. O timeout também veio em 480 minutos e foi reduzido para 15. Para evitar confusão, o arquivo do script do job não deve ter o mesmo nome da biblioteca: usamos job_silver.py e job_gold.py.

## Custos na AWS

O crédito do laboratório é limitado. Pelas tarifas de tabela, um job do Glue com 2 DPUs por 10 minutos custa cerca de US$ 0,15, e uma execução de crawler custa cerca de US$ 0,15 (cobrança mínima de 10 minutos). O risco real é a sessão interativa de notebook: com 5 DPUs por padrão, custa cerca de US$ 2,20 por hora aberta. Por isso preferimos jobs a notebooks e encerramos qualquer sessão ao terminar.

## Pendências

- Confirmar o número oficial de respondentes de 2025.
- Validar os três mapeamentos de cargo feitos por julgamento (Inteligência de Mercado, DBA e Economista).
- Rever a decisão sobre linguagens quando for escrever a parte de tecnologia da apresentação.
- Conferir no Athena as consultas da Gold e guardar os prints em 03_aws/evidencias.
- Montar o material executivo, com a narrativa das sete perguntas e recomendações para a instituição financeira do enunciado.
- Consolidar o código em 06_entrega/codigos.
