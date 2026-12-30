"""Fontes batch: câmbio PTAX e tabela de preços do fornecedor, da chegada até a silver."""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

from regras_batch import cambio_diario, precos_vigentes

BRONZE = spark.conf.get("frota360.bronze")
SILVER = spark.conf.get("frota360.silver")
LANDING = spark.conf.get("frota360.landing")


def chegada(leitor, pasta):
    return (
        leitor.load(f"{LANDING}/batch/{pasta}")
        .withColumn("_arquivo", F.col("_metadata.file_path"))
        .withColumn("_ingerido_em", F.current_timestamp())
    )


@dp.table(name=f"{BRONZE}.cambio_ptax", comment="Resposta original da API PTAX do Banco Central")
def bronze_cambio():
    leitor = (spark.readStream.format("cloudFiles").option("cloudFiles.format", "text")
              .option("wholetext", "true").schema("value STRING"))
    return chegada(leitor, "cambio").withColumnRenamed("value", "valor")


@dp.table(name=f"{BRONZE}.preco_peca", comment="Tabela mensal de preços do fornecedor, tudo como texto")
def bronze_preco():
    leitor = (spark.readStream.format("cloudFiles").option("cloudFiles.format", "csv").option("header", "true")
              .schema("peca_id STRING, descricao STRING, preco_usd STRING, vigente_desde STRING"))
    return chegada(leitor, "preco_peca")


@dp.materialized_view(name=f"{SILVER}.cambio_dia", comment="Dólar PTAX de venda, um valor para cada dia do calendário")
@dp.expect_or_fail("tem_cotacao", "dolar_venda IS NOT NULL")
def silver_cambio():
    hoje = F.to_date(F.from_utc_timestamp(F.current_timestamp(), "America/Sao_Paulo"))
    return cambio_diario(spark.read.table(f"{BRONZE}.cambio_ptax"), hoje)


@dp.materialized_view(name=f"{SILVER}.preco_peca", comment="Preço em dólar de cada peça por período de vigência")
def silver_preco():
    return precos_vigentes(spark.read.table(f"{BRONZE}.preco_peca"))
