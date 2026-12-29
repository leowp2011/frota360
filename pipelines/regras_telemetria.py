"""Regras da telemetria, separadas do pipeline para poderem ser testadas."""
from pyspark.sql import functions as F

SCHEMA = ("evento_id STRING, equipamento_id INT, medido_em TIMESTAMP, temperatura_c DOUBLE, "
          "vibracao_mm_s DOUBLE, horimetro_h DOUBLE, bateria_pct DOUBLE, codigo_falha STRING")

VALIDO = """coalesce(
    evento_id IS NOT NULL AND equipamento_id IS NOT NULL AND medido_em IS NOT NULL
    AND temperatura_c BETWEEN -30 AND 200
    AND vibracao_mm_s BETWEEN 0 AND 100
    AND (bateria_pct IS NULL OR bateria_pct BETWEEN 0 AND 100), false)"""

# Limites fictícios, definidos para este projeto
TEMPERATURA = {"atencao": 90, "critico": 100}
VIBRACAO = {"atencao": 6, "critico": 8}


def interpretar(bronze):
    return (
        bronze.withColumn("_leitura", F.from_json("valor", SCHEMA))
        .select("_leitura.*", "publicado_em", "topico", "particao", "posicao", "valor")
        .withColumn("_valido", F.expr(VALIDO))
    )


def alertas(silver):
    """Uma linha por máquina e janela de 5 minutos em que a média passou do limite.

    Usar a média evita alertar por causa de uma única leitura fora da curva.
    """
    def acima(nivel):
        return (F.col("temperatura_media_c") >= TEMPERATURA[nivel]) | (F.col("vibracao_media_mm_s") >= VIBRACAO[nivel])

    return (
        silver.groupBy("equipamento_id", F.window("medido_em", "5 minutes").alias("janela"))
        .agg(
            F.count("*").alias("leituras"),
            F.round(F.avg("temperatura_c"), 1).alias("temperatura_media_c"),
            F.round(F.avg("vibracao_mm_s"), 2).alias("vibracao_media_mm_s"),
            F.max("codigo_falha").alias("codigo_falha"),
        )
        .where((F.col("leituras") >= 3) & acima("atencao"))
        .select(
            "equipamento_id",
            F.col("janela.start").alias("janela_inicio"),
            F.col("janela.end").alias("janela_fim"),
            F.when(acima("critico"), "CRITICO").otherwise("ATENCAO").alias("severidade"),
            "leituras", "temperatura_media_c", "vibracao_media_mm_s", "codigo_falha",
        )
    )
