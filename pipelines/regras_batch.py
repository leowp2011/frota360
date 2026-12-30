"""Regras do câmbio e da tabela de preços, separadas do pipeline para poderem ser testadas."""
from pyspark.sql import Window
from pyspark.sql import functions as F

SCHEMA_PTAX = "value ARRAY<STRUCT<cotacaoCompra: DECIMAL(10,5), cotacaoVenda: DECIMAL(10,5), dataHoraCotacao: STRING>>"


def cambio_diario(bronze, ate):
    """Uma cotação por dia. Fim de semana e feriado repetem o último dia útil.

    Se o mesmo dia veio em mais de um arquivo, vale o recebido por último.
    """
    cotacoes = (
        bronze.select(F.explode(F.from_json("valor", SCHEMA_PTAX)["value"]).alias("c"), "_ingerido_em")
        .select(F.to_date(F.substring("c.dataHoraCotacao", 1, 10)).alias("data"),
                F.col("c.cotacaoVenda").alias("dolar_venda"), "_ingerido_em")
        .where("data IS NOT NULL AND dolar_venda > 0")
        .groupBy("data").agg(F.max_by("dolar_venda", "_ingerido_em").alias("dolar_venda"))
    )
    dias = cotacoes.agg(F.min("data").alias("de")).select(F.explode(F.sequence("de", ate)).alias("data"))
    anteriores = Window.orderBy("data").rowsBetween(Window.unboundedPreceding, 0)
    return (
        dias.join(cotacoes, "data", "left")
        .select("data", F.last("dolar_venda", ignorenulls=True).over(anteriores).alias("dolar_venda"),
                F.col("dolar_venda").isNotNull().alias("dia_util"))
    )


def precos_vigentes(bronze):
    """Preço de cada peça com o período em que valeu (vigente_ate é exclusivo)."""
    linhas = (
        bronze.selectExpr("try_cast(peca_id AS INT) peca_id", "try_cast(preco_usd AS DECIMAL(12,2)) preco_usd",
                          "try_cast(vigente_desde AS DATE) vigente_desde", "_ingerido_em")
        .where("peca_id IS NOT NULL AND preco_usd > 0 AND vigente_desde IS NOT NULL")
        .groupBy("peca_id", "vigente_desde").agg(F.max_by("preco_usd", "_ingerido_em").alias("preco_usd"))
    )
    return linhas.withColumn(
        "vigente_ate", F.lead("vigente_desde").over(Window.partitionBy("peca_id").orderBy("vigente_desde")))
