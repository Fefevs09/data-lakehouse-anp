# Data Lakehouse com Delta Lake

Projeto de arquitetura lakehouse local usando **MinIO**, **PySpark**, **Delta Lake** e **DuckDB**,
com dados abertos de preços de combustíveis da ANP (Agência Nacional do Petróleo).

## Por que lakehouse e não data warehouse?

- Os dados brutos ficam em object storage (MinIO/S3) em formato aberto (Delta/Parquet), sem exigir
  carga prévia em um banco proprietário para começar a explorar.
- O Delta Lake dá transações ACID, schema enforcement e time travel sobre arquivos — o melhor dos
  dois mundos entre data lake (barato, flexível) e data warehouse (confiável, consultável).
- O mesmo dado é consumido tanto por Spark (processamento pesado, MERGE/upsert) quanto por DuckDB
  (consultas ad-hoc leves), sem duplicar armazenamento.

## Stack

| Camada | Tecnologia |
|--------|-----------|
| Object storage local | MinIO (S3-compatível) |
| Processamento | PySpark 3.5 |
| Formato de tabela | Delta Lake 3.1 |
| Consultas leves | DuckDB |

## Arquitetura

```
Bronze  →  dado bruto, imutável, append-only, schema flexível
Silver  →  dado limpo, tipado, deduplicado, upsert via MERGE
Gold    →  mart analítico, particionado, pronto para BI e ML
```

## Estrutura do projeto

```
.
├── docker-compose.yml
├── Dockerfile
├── Makefile
├── src/
│   ├── spark_session.py    # configuração central do Spark + MinIO
│   ├── ingest.py           # extração da fonte (CSV da ANP)
│   ├── bronze.py           # escrita raw sem transformações
│   ├── silver.py           # limpeza, tipagem e merge (upsert)
│   └── gold.py             # marts analíticos particionados
├── queries/
│   └── analise_duckdb.py   # SQL ad-hoc sem Spark
└── notebooks/
    ├── 01_bronze.ipynb
    ├── 02_silver.ipynb
    └── 03_gold.ipynb
```

## Subir o ambiente

```bash
docker compose up -d
```

- MinIO console: http://localhost:9001 (`minioadmin` / `minioadmin`)
- JupyterLab: http://localhost:8888 (token `lakehouse`)
- Spark UI: http://localhost:8080

O bucket `lakehouse` é criado automaticamente pelo serviço `createbuckets`.

## Rodar o pipeline

A URL do CSV mais recente é publicada na página de Levantamento de Preços de Combustíveis
do site da ANP (gov.br/anp).

```bash
make run URL="<URL_CSV_ANP>"
```

Ou camada por camada:

```bash
make bronze URL="<URL_CSV_ANP>"
make silver
make gold
```

Também é possível rodar cada etapa interativamente pelos notebooks em `notebooks/`.

## Consultar com DuckDB

Sem precisar do Spark, direto nas tabelas Delta no MinIO:

```bash
pip install -r requirements.txt
python3 queries/analise_duckdb.py
```

## Time travel

Diferencial do lakehouse: auditabilidade nativa do Delta Lake, com consulta por versão,
por timestamp e histórico completo de operações (`DeltaTable.history()`). Veja o exemplo em
`notebooks/03_gold.ipynb`.

## Deploy na AWS (opcional)

Trocando o endpoint do MinIO pelo S3 real e usando credenciais IAM da instância (via
`InstanceProfileCredentialsProvider`), o mesmo código roda em produção. Use o **AWS Glue Data
Catalog** como metastore para que Athena e Redshift Spectrum enxerguem as tabelas Delta
automaticamente.
