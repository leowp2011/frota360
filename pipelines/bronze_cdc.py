"""Bronze do CDC: uma streaming table por tabela do ERP, com o evento intacto."""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

TABELAS = ["cliente", "equipamento", "contrato", "contrato_valor", "peca", "ordem_servico", "os_peca"]
LANDING = spark.conf.get("frota360.landing")
SCHEMA = "topico STRING, particao INT, posicao BIGINT, publicado_ms BIGINT, chave STRING, valor STRING"


def criar_bronze(tabela):
    @dp.table(
        name=f"erp_{tabela}",
        comment=f"Eventos CDC brutos de erp.{tabela}. A coluna valor guarda o JSON do Debezium.",
    )
    @dp.expect("evento_com_valor", "valor IS NOT NULL")
    def bronze():
        return (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .schema(SCHEMA)
            .load(f"{LANDING}/cdc/{tabela}")
            .withColumn("publicado_em", F.timestamp_millis("publicado_ms"))
            .withColumn("_arquivo", F.col("_metadata.file_path"))
            .withColumn("_ingerido_em", F.current_timestamp())
        )


for tabela in TABELAS:
    criar_bronze(tabela)
