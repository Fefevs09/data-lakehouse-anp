# Data Lakehouse com Delta Lake — Guia de Portfólio

Projeto de arquitetura lakehouse local usando MinIO, PySpark, Delta Lake e DuckDB.
Dados: preços de combustíveis da ANP (dados abertos brasileiros).

---

## Stack

| Camada | Tecnologia |
|--------|-----------|
| Object storage local | MinIO (S3-compatível) |
| Processamento | PySpark 3.5 |
| Formato de tabela | Delta Lake 3.1 |
| Consultas leves | DuckDB |
| Orquestração opcional | Apache Airflow |

---

## Estrutura do projeto

```
lakehouse-portfolio/
├── docker-compose.yml
├── src/
│   ├── spark_session.py    # configuração central do Spark + MinIO
│   ├── ingest.py           # extração da fonte
│   ├── bronze.py           # escrita raw sem transformações
│   ├── silver.py           # limpeza, tipagem e merge (upsert)
│   └── gold.py             # marts analíticos particionados
├── queries/
│   └── analise_duckdb.py   # SQL ad-hoc sem Spark
├── notebooks/
│   ├── 01_bronze.ipynb
│   ├── 02_silver.ipynb
│   └── 03_gold.ipynb
└── README.md
```

---

## Subir o ambiente

```bash
docker compose up -d
# MinIO console: http://localhost:9001  (minioadmin / minioadmin)
# JupyterLab:   http://localhost:8888
# Spark UI:     http://localhost:8080
```

Crie o bucket `lakehouse` no console do MinIO antes de rodar os scripts.

---

## SparkSession (src/spark_session.py)

```python
from pyspark.sql import SparkSession

def get_spark(app_name: str = "lakehouse") -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.jars.packages",
                "io.delta:delta-spark_2.12:3.1.0,"
                "org.apache.hadoop:hadoop-aws:3.3.4")
        .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )
```

---

## Camada Bronze (src/bronze.py)

Dado bruto preservado. Sem transformações. Sempre append.

```python
import pandas as pd
from pyspark.sql.functions import current_timestamp, lit
from spark_session import get_spark

BRONZE_PATH = "s3a://lakehouse/bronze/combustiveis"

def ingest_to_bronze(spark, url: str):
    df = spark.createDataFrame(pd.read_csv(url, sep=';', encoding='latin1'))
    df = (
        df
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_source", lit(url))
    )
    (
        df.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")   # schema evolution automático
        .save(BRONZE_PATH)
    )
    print(f"Bronze: {df.count()} linhas gravadas.")

if __name__ == "__main__":
    spark = get_spark("bronze")
    ingest_to_bronze(spark, url="<URL_CSV_ANP>")
```

---

## Camada Silver (src/silver.py)

Limpeza, tipagem, deduplicação e upsert via MERGE.

```python
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType
from delta.tables import DeltaTable
from spark_session import get_spark

BRONZE_PATH = "s3a://lakehouse/bronze/combustiveis"
SILVER_PATH = "s3a://lakehouse/silver/combustiveis"

def bronze_to_silver(spark):
    df = spark.read.format("delta").load(BRONZE_PATH)

    df_clean = (
        df
        .withColumnRenamed("Data da Coleta",       "data_coleta")
        .withColumnRenamed("Produto",              "produto")
        .withColumnRenamed("Estado - Sigla",       "uf")
        .withColumnRenamed("Município",            "municipio")
        .withColumnRenamed("Preço Médio Revenda",  "preco_medio")
        .withColumnRenamed("Preço Mínimo Revenda", "preco_minimo")
        .withColumnRenamed("Preço Máximo Revenda", "preco_maximo")
        .withColumn("data_coleta",
                    F.to_date("data_coleta", "dd/MM/yyyy"))
        .withColumn("preco_medio",
                    F.regexp_replace("preco_medio",  ",", ".").cast(DoubleType()))
        .withColumn("preco_minimo",
                    F.regexp_replace("preco_minimo", ",", ".").cast(DoubleType()))
        .withColumn("preco_maximo",
                    F.regexp_replace("preco_maximo", ",", ".").cast(DoubleType()))
        .filter(F.col("preco_medio").isNotNull())
        .filter(F.col("preco_medio").between(0.5, 30.0))
        .filter(F.col("data_coleta").isNotNull())
        .dropDuplicates(["data_coleta", "municipio", "produto"])
        .drop("_ingested_at", "_source")
        .withColumn("_updated_at", F.current_timestamp())
    )

    if DeltaTable.isDeltaTable(spark, SILVER_PATH):
        (
            DeltaTable.forPath(spark, SILVER_PATH).alias("existing")
            .merge(
                df_clean.alias("new"),
                "existing.data_coleta = new.data_coleta AND "
                "existing.municipio   = new.municipio AND "
                "existing.produto     = new.produto"
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        df_clean.write.format("delta").save(SILVER_PATH)

    print(f"Silver: {df_clean.count()} linhas após limpeza.")

if __name__ == "__main__":
    silver_to_gold(get_spark("silver"))
```

---

## Camada Gold (src/gold.py)

Mart analítico particionado por mês e UF, pronto para BI.

```python
from pyspark.sql import functions as F
from spark_session import get_spark

SILVER_PATH = "s3a://lakehouse/silver/combustiveis"
GOLD_PATH   = "s3a://lakehouse/gold/preco_mensal_uf"

def silver_to_gold(spark):
    df = spark.read.format("delta").load(SILVER_PATH)

    mart = (
        df
        .withColumn("mes", F.date_trunc("month", "data_coleta"))
        .groupBy("mes", "uf", "produto")
        .agg(
            F.round(F.avg("preco_medio"),  3).alias("preco_medio_mensal"),
            F.round(F.min("preco_minimo"), 3).alias("menor_preco"),
            F.round(F.max("preco_maximo"), 3).alias("maior_preco"),
            F.count("*").alias("num_registros"),
        )
        .orderBy("mes", "uf", "produto")
    )

    (
        mart.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("mes", "uf")
        .save(GOLD_PATH)
    )

    print(f"Gold: {mart.count()} linhas no mart.")

if __name__ == "__main__":
    silver_to_gold(get_spark("gold"))
```

---

## Consultas com DuckDB (queries/analise_duckdb.py)

SQL direto nas tabelas Delta sem precisar do Spark.

```python
import duckdb

con = duckdb.connect()
con.execute("INSTALL delta; LOAD delta;")
con.execute("""
    SET s3_endpoint='localhost:9000';
    SET s3_access_key_id='minioadmin';
    SET s3_secret_access_key='minioadmin';
    SET s3_use_ssl=false;
    SET s3_url_style='path';
""")

df = con.execute("""
    SELECT
        strftime(mes, '%Y-%m') AS mes,
        uf,
        produto,
        preco_medio_mensal,
        maior_preco - menor_preco AS amplitude
    FROM delta_scan('s3://lakehouse/gold/preco_mensal_uf')
    WHERE produto = 'GASOLINA COMUM'
      AND uf IN ('SP', 'RJ', 'MG', 'DF')
    ORDER BY mes DESC, preco_medio_mensal DESC
    LIMIT 20
""").df()

print(df)
```

---

## Time Travel (diferencial do lakehouse)

Demonstre auditabilidade — isso impressiona em qualquer entrevista.

```python
from delta.tables import DeltaTable
from spark_session import get_spark

spark = get_spark("time-travel")
SILVER_PATH = "s3a://lakehouse/silver/combustiveis"

# Versão específica
df_v0 = (
    spark.read
    .format("delta")
    .option("versionAsOf", 0)
    .load(SILVER_PATH)
)

# Por timestamp
df_passado = (
    spark.read
    .format("delta")
    .option("timestampAsOf", "2024-11-01")
    .load(SILVER_PATH)
)

# Histórico completo de operações
DeltaTable.forPath(spark, SILVER_PATH).history().show(truncate=False)
```

---

## Camadas — resumo de responsabilidades

```
Bronze  →  dado bruto, imutável, append-only, schema flexível
Silver  →  dado limpo, tipado, deduplicado, upsert via MERGE
Gold    →  mart analítico, particionado, pronto para BI e ML
```

---

## Deploy na AWS (opcional, para nível avançado)

Troque o endpoint MinIO pelo S3 real:

```python
# Em produção: remova as configs de endpoint e path style
# O Spark vai usar as credenciais IAM da instância EC2 / role
.config("spark.hadoop.fs.s3a.aws.credentials.provider",
        "com.amazonaws.auth.InstanceProfileCredentialsProvider")
```

Use **AWS Glue Data Catalog** como metastore para que o Athena e o Redshift Spectrum consigam enxergar as tabelas Delta automaticamente.

---

## O que destacar no README do GitHub

- Print do MinIO console mostrando as pastas `bronze/`, `silver/`, `gold/`
- Print do `delta.history()` mostrando time travel em ação
- Diagrama da arquitetura (Bronze → Silver → Gold → BI)
- Seção "por que lakehouse e não data warehouse" com 3 linhas explicando a decisão
- Comando único para rodar: `docker compose up && make run`
