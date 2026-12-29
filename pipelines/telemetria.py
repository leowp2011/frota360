"""Telemetria: da chegada dos arquivos aos alertas, em um único pipeline."""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

from regras_telemetria import alertas, interpretar

BRONZE = spark.conf.get("frota360.bronze")
SILVER = spark.conf.get("frota360.silver")
LANDING = spark.conf.get("frota360.landing")
SCHEMA_ARQUIVO = "topico STRING, particao INT, posicao BIGINT, publicado_ms BIGINT, chave STRING, valor STRING"


@dp.table(name=f"{BRONZE}.telemetria", comment="Leituras brutas dos sensores, com o JSON original")
def bronze():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .schema(SCHEMA_ARQUIVO)
        .load(f"{LANDING}/telemetria")
        .withColumn("publicado_em", F.timestamp_millis("publicado_ms"))
        .withColumn("_arquivo", F.col("_metadata.file_path"))
        .withColumn("_ingerido_em", F.current_timestamp())
    )


@dp.table(name=f"{SILVER}.telemetria", comment="Leituras válidas e sem repetição")
def silver():
    return (
        interpretar(spark.readStream.table(f"{BRONZE}.telemetria"))
        .where("_valido")
        # Guarda os ids da última hora para achar repetidos; mais atrasado que isso é descartado
        .withWatermark("medido_em", "1 hour")
        .dropDuplicatesWithinWatermark(["evento_id"])
        .drop("_valido", "topico", "particao", "posicao", "valor")
    )


@dp.table(name=f"{SILVER}.quarentena_telemetria", comment="Leituras rejeitadas, com o JSON original")
def quarentena():
    return (
        interpretar(spark.readStream.table(f"{BRONZE}.telemetria"))
        .where("NOT _valido")
        .select("topico", "particao", "posicao", "publicado_em", "valor",
                F.current_timestamp().alias("_rejeitado_em"))
    )


@dp.materialized_view(name=f"{SILVER}.alerta_telemetria",
                      comment="Máquinas com temperatura ou vibração média acima do limite em 5 minutos")
def alerta():
    return alertas(spark.read.table(f"{SILVER}.telemetria"))
