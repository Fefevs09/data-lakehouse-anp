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
    bronze_to_silver(get_spark("silver"))
