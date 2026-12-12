# Roteiro passo a passo na AWS

Este roteiro reúne o que fizemos no painel do Learner Lab, na ordem. Onde aparece SEU-BUCKET, use o nome do seu bucket. Os nomes dos botões podem aparecer traduzidos.

## 1. Abrir o laboratório

No AWS Academy, abra o Learner Lab, clique em Start Lab, espere o indicador ficar verde e clique nele para abrir o console. Anote a região mostrada no canto superior direito e use sempre a mesma, porque bucket, Glue e Athena precisam estar nela.

## 2. S3: bucket, pastas e arquivos

Crie um bucket com nome único no mundo, só com minúsculas, números e hífens. Deixe o bloqueio de acesso público ligado.

Dentro dele, crie as pastas bronze, silver, gold, config, scripts e athena-results. Dentro de bronze, crie ano_pesquisa=2023, ano_pesquisa=2024 e ano_pesquisa=2025, com o sinal de igual e sem espaços. O código lê exatamente esse caminho.

Envie os arquivos:

- Cada CSV para a pasta do seu ano, com os nomes state_of_data_2023.csv, state_of_data_2024.csv e state_of_data_2025.csv. Não edite os arquivos.
- Os três arquivos de 01_dados/de_para para a pasta config.
- silver.py e gold.py (de 03_aws/scripts_para_s3) para a pasta scripts.

Confira o tamanho dos CSVs: 15.241.470 bytes (2023), 16.262.191 bytes (2024) e 10.361.791 bytes (2025).

## 3. Catálogo da Bronze (opcional)

No Glue, em Crawlers, crie o crawler_bronze com três fontes S3, uma por pasta de ano, perfil LabRole, banco novo state_of_data_bronze e prefixo de tabela bronze_. Execute uma vez.

No Athena, configure o local de resultados como s3://SEU-BUCKET/athena-results/ e rode um SELECT COUNT(*) em cada tabela. Esperado: uma linha a mais que o número de respostas (5.294, 5.218 e 3.496), porque o crawler lê o cabeçalho como dado. Isso é conhecido e não afeta a Silver (veja o log de decisões).

## 4. Job da Silver

Em Glue, ETL jobs, crie um job pelo Script editor (Spark, Start fresh) e cole o conteúdo de jobs_glue/job_silver.py. Nome do job: job_silver.

Em Job details:

- IAM Role: LabRole
- Worker type: G.1X, Requested number of workers: 2
- Job timeout: 15 minutos, Retries: 0
- Advanced properties, Script filename: job_silver.py
- Job parameters: chave --raiz_lake, valor s3://SEU-BUCKET

Salve e execute. Nos Output logs, o esperado é:

```
2023: 5293 linhas brutas | 0 duplicadas removidas
2024: 5217 linhas brutas | 2 duplicadas removidas
2025: 3495 linhas brutas | 1 duplicadas removidas
silver_respondentes: 45 colunas
```

No S3, devem aparecer silver/silver_respondentes (com ano_pesquisa=2023, 2024 e 2025) e silver/silver_tecnologias.

## 5. Job da Gold

Mesmo procedimento, com o conteúdo de jobs_glue/job_gold.py, nome job_gold e Script filename job_gold.py. Os parâmetros opcionais --excluir_estagiarios (true ou false) e --tamanho_minimo_grupo (30) podem ficar de fora.

Esperado nos Output logs: validações internas ok e as 7 tabelas com 310, 482, 171, 57, 257, 54 e 57 linhas. No S3, a pasta gold deve ter 7 subpastas.

## 6. Catálogo da Silver e da Gold

Crie dois crawlers com perfil LabRole, sob demanda e sem prefixo de tabela:

- crawler_silver, fonte s3://SEU-BUCKET/silver/, banco state_of_data_silver
- crawler_gold, fonte s3://SEU-BUCKET/gold/, banco state_of_data_gold

Execute cada um. Esperado: 2 tabelas na Silver e 7 na Gold.

## 7. Conferir no Athena

Com o banco state_of_data_silver selecionado, rode:

```
SELECT ano_pesquisa, COUNT(*) AS linhas FROM silver_respondentes GROUP BY ano_pesquisa ORDER BY ano_pesquisa
```

Esperado: 5.293, 5.215 e 3.494.

Com o banco state_of_data_gold, rode as consultas de 03_aws/consultas_athena. Valores esperados: uso de alguma ferramenta de IA de 81,0%, 93,8% e 98,1%; adoção de AWS em cloud de 42,32%, 44,13% e 48,26%; diferença de remuneração média entre homens e mulheres de 16,2%, 17,4% e 16,1%.

## 8. Exportar a Gold para os gráficos

No Athena, com o banco state_of_data_gold, rode SELECT * FROM nome_da_tabela para cada uma das 7 tabelas e clique em Baixar CSV dos resultados. Renomeie cada arquivo para o nome da tabela (por exemplo gold_ia_adocao.csv) e guarde em 01_dados/athena_exports.

## 9. Evidências para a entrega

Tire prints e guarde em 03_aws/evidencias: o bucket com as pastas, cada job com status Succeeded e seus logs, as tabelas no catálogo e as consultas com resultado.

## 10. Custos e cuidados

Pelas tarifas de tabela, um job curto com 2 workers custa centavos. Cada execução de crawler custa cerca de US$ 0,15, porque a cobrança mínima é de 10 minutos. Sessões interativas de notebook são o maior risco de gasto (cerca de US$ 2,20 por hora aberta com 5 DPUs), e por isso não as usamos. Ao terminar de trabalhar, clique em End Lab.

## Problemas que já encontramos

O job da Silver falhou com "No module named silver". O Glue não achou a biblioteca. O script agora baixa o silver.py da pasta scripts quando não o encontra; confira que o arquivo está em s3://SEU-BUCKET/scripts/silver.py.

O job falhou com "the following arguments are required: --raiz_lake". Falta o parâmetro em Job parameters. A chave leva dois hífens no começo.

O job usou 15 workers na primeira execução porque esse é o padrão. Mude para 2 em Job details. Reduza também o timeout, que vem com 480 minutos.

Não dê ao arquivo do script do job o mesmo nome da biblioteca. Use job_silver.py e job_gold.py.
