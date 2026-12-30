"""Gold: modelo estrela que responde quais máquinas param, quanto custa e qual contrato dá prejuízo."""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

import regras_gold as r

SILVER = spark.conf.get("frota360.silver")


def silver(nome):
    return spark.read.table(f"{SILVER}.{nome}")


def hoje():
    return r.data_local(F.current_timestamp())


@dp.materialized_view(comment="Calendário")
def dim_data():
    return r.dim_data("2025-01-01", "2027-12-31", spark)


@dp.materialized_view(comment="Clientes com histórico de cidade e segmento. Uma linha por versão")
def dim_cliente():
    return r.dim_cliente(silver("cliente"))


@dp.materialized_view(comment="Empilhadeiras, com a situação atual")
def dim_equipamento():
    return r.dim_equipamento(silver("equipamento"))


@dp.materialized_view(comment="Contratos de locação. O contrato 0 reúne o que ocorreu com a máquina no pátio")
def dim_contrato():
    return r.dim_contrato(silver("contrato"))


@dp.materialized_view(comment="Ordens de serviço ligadas ao contrato que valia na abertura")
@dp.expect_or_fail("tem_chaves", "os_id IS NOT NULL AND contrato_id IS NOT NULL AND cliente_sk IS NOT NULL")
@dp.expect("cliente_encontrado", "contrato_id = 0 OR cliente_sk <> 0")
def f_ordem_servico():
    return r.f_ordem_servico(silver("ordem_servico"), silver("os_peca"), silver("preco_peca"), silver("cambio_dia"),
                             silver("contrato"), spark.read.table("dim_cliente"))


@dp.materialized_view(comment="Paradas não programadas e se o sensor avisou antes")
def f_parada():
    return r.f_parada(spark.read.table("f_ordem_servico"), silver("alerta_telemetria"), silver("telemetria"))


@dp.materialized_view(comment="Faturamento, custo de manutenção e margem por contrato e mês")
@dp.expect("contrato_com_faturamento", "contrato_id = 0 OR faturamento > 0")
def f_faturamento_contrato():
    return r.f_faturamento_contrato(silver("contrato"), silver("contrato_valor"), spark.read.table("f_ordem_servico"),
                                    spark.read.table("dim_cliente"), hoje())


@dp.materialized_view(comment="Sensores resumidos por máquina e hora")
def f_telemetria_hora():
    return r.f_telemetria_hora(silver("telemetria"), silver("alerta_telemetria"), silver("contrato"),
                               spark.read.table("dim_cliente"))
