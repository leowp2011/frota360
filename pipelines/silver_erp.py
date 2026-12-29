"""Silver do ERP: aplica o CDC, guarda histórico (SCD2) e separa eventos inválidos."""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

from regras_erp import TABELAS, interpretar

BRONZE = spark.conf.get("frota360.bronze")
CONTROLE = ["_op", "_sequencia", "_valido", "topico", "particao", "posicao", "valor"]


def ler(nome):
    return interpretar(spark.readStream.table(f"{BRONZE}.erp_{nome}"), nome)


dp.create_streaming_table(
    name="quarentena_erp",
    comment="Eventos do ERP rejeitados pelas regras da silver, com o JSON original",
)


def criar_silver(nome, tabela):
    @dp.temporary_view(name=f"mudancas_{nome}")
    def mudancas():
        # O exportador pode repetir eventos; tópico, partição e posição identificam cada um
        return ler(nome).where("_valido").dropDuplicates(["topico", "particao", "posicao"])

    dp.create_streaming_table(name=nome, comment=f"erp.{nome} atualizado por CDC (SCD tipo {tabela.scd})")
    historico = {"track_history_except_column_list": ["atualizado_em"]} if tabela.scd == 2 else {}
    dp.create_auto_cdc_flow(
        target=nome,
        source=f"mudancas_{nome}",
        keys=list(tabela.chaves),
        sequence_by=F.col("_sequencia"),
        apply_as_deletes=F.expr("_op = 'd'"),
        except_column_list=CONTROLE,
        stored_as_scd_type=tabela.scd,
        **historico,
    )

    @dp.append_flow(target="quarentena_erp", name=f"quarentena_{nome}")
    def quarentena():
        return ler(nome).where("NOT _valido").select(
            F.lit(nome).alias("tabela"), "topico", "particao", "posicao", "valor",
            F.current_timestamp().alias("_rejeitado_em"))


for nome, tabela in TABELAS.items():
    criar_silver(nome, tabela)
