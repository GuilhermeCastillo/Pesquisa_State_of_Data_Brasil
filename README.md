# Pipeline State of Data Brasil (Tech Challenge, Fase 3)

Este projeto lê as pesquisas State of Data Brasil de 2023, 2024 e 2025, organiza os dados em camadas (Bronze, Silver e Gold) na AWS e produz os gráficos e as conclusões que respondem às perguntas do desafio.

As pastas seguem a ordem do trabalho, da esquerda para a direita: planejamento, dados, exploração, processamento na AWS, análises, arquitetura e entrega.

## Estrutura

```
pipeline_state_of_data_brasil/
  README.md
  00_planejamento/
    enunciado_tech_challenge_fase3.pdf
    log_decisoes.md                 o que decidimos, por quê, e o que descobrimos nos dados
    matriz_perguntas_graficos.md    cada pergunta do desafio, as tabelas e os gráficos que a respondem
  01_dados/
    raw/                            os 3 CSVs originais do Kaggle (não vão para o Git)
    de_para/                        regras de harmonização entre os anos (vão para o S3, pasta config/)
    athena_exports/                 as 7 tabelas da Gold exportadas do Athena em CSV
  02_exploracao/
    00_exploracao_dados.ipynb       primeira leitura dos dados, local, só com pandas
  03_aws/
    roteiro_passo_a_passo.md        o que clicar no painel da AWS, na ordem
    scripts_para_s3/                silver.py e gold.py: a lógica, enviada para o S3 (pasta scripts/)
    jobs_glue/                      job_silver.py e job_gold.py: coladas no editor do Glue Studio
    consultas_athena/               consultas SQL para colar no Athena
    evidencias/                     prints do console (bucket, jobs, tabelas, consultas)
  04_analises/
    04_analises_graficos.ipynb      lê os CSVs da Gold e gera os gráficos
    graficos/                       os PNGs gerados
  05_arquitetura/
    arquitetura_aws.drawio          diagrama da solução
  06_entrega/
    apresentacao/                   material executivo final (PowerPoint ou PDF)
    codigos/                        cópia consolidada do código, para entregar
  ferramentas_opcionais/            simulação local e envio automático para a AWS (não são necessários)
```

## Como o trabalho flui

1. Os três CSVs baixados do Kaggle ficam em 01_dados/raw, com os nomes indicados no LEIA-ME daquela pasta.
2. O notebook de 02_exploracao mostra o que há em cada pesquisa e foi a base do de-para.
3. O processamento roda no painel da AWS. O roteiro em 03_aws/roteiro_passo_a_passo.md traz cada passo: bucket e pastas no S3, upload dos arquivos, os dois jobs do Glue (Silver e Gold), os crawlers e as consultas no Athena.
4. As 7 tabelas da Gold são exportadas do Athena em CSV e guardadas em 01_dados/athena_exports.
5. O notebook de 04_analises lê esses CSVs e gera os gráficos em 04_analises/graficos.
6. Em 06_entrega ficam a apresentação e a cópia consolidada do código.

## O que vai para a AWS e o que fica só no computador

Vai para o S3: os CSVs brutos (pasta bronze/), os arquivos de de_para (pasta config/) e os dois arquivos de scripts_para_s3 (pasta scripts/).

Vai colado no painel: os arquivos de jobs_glue (no editor de script do Glue Studio) e os de consultas_athena (no editor de consultas do Athena).

Fica só no computador: os notebooks, os gráficos, a documentação e as ferramentas opcionais.

## Ferramentas opcionais

A pasta ferramentas_opcionais tem dois recursos que não são necessários para a entrega. Um deles roda o pipeline inteiro no computador, o que exige Java e serve para testar sem gastar crédito do laboratório. O outro envia os arquivos para a AWS por script, o que exige as credenciais do Learner Lab. Veja o LEIA-ME da pasta.

## Cuidados

Credenciais da AWS nunca entram no projeto. Os jobs e os crawlers do Glue têm custo, então use poucos recursos (2 workers) e timeout curto. Mantenha sempre a cópia local de tudo, porque o laboratório pode ser reiniciado.
