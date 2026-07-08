import os
import sys

from pyspark.sql.functions import current_timestamp, lit

from ingest import fetch_anp_csv
from spark_session import get_spark

BRONZE_PATH = "s3a://lakehouse/bronze/combustiveis"


def ingest_to_bronze(spark, url: str):
    pdf = fetch_anp_csv(url)
    df = spark.createDataFrame(pdf)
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
    url = os.environ.get("ANP_CSV_URL") or (sys.argv[1] if len(sys.argv) > 1 else None)
    if not url:
        raise SystemExit(
            "Informe a URL do CSV da ANP via variável de ambiente ANP_CSV_URL "
            "ou como argumento: python bronze.py <URL_CSV_ANP>\n"
            "A URL do arquivo mais recente é publicada na página de Levantamento "
            "de Preços de Combustíveis do site da ANP (gov.br/anp)."
        )
    spark = get_spark("bronze")
    ingest_to_bronze(spark, url=url)
