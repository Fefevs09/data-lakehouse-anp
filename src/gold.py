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
