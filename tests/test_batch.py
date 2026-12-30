import json
from datetime import date
from decimal import Decimal

from enviar import tabela_precos

PECAS = [("Filtro de óleo", 85), ("Pneu maciço", 980)]


def test_tabela_de_precos_e_sempre_a_mesma():
    a = tabela_precos(PECAS, date(2025, 12, 1), date(2026, 2, 10))
    assert list(a) == ["precos-2025-12.csv", "precos-2026-01.csv", "precos-2026-02.csv"]
    assert a == tabela_precos(PECAS, date(2025, 12, 1), date(2026, 2, 10))


def ptax(spark, *arquivos):
    linhas = [(json.dumps({"value": [{"cotacaoCompra": v, "cotacaoVenda": v, "dataHoraCotacao": f"{d} 13:00:00.1"}
                                     for d, v in cotacoes]}), i) for i, cotacoes in enumerate(arquivos)]
    return spark.createDataFrame(linhas, "valor string, _ingerido_em int")


def test_fim_de_semana_repete_a_sexta_e_o_ultimo_arquivo_vence(spark):
    from pyspark.sql import functions as F
    from regras_batch import cambio_diario
    bronze = ptax(spark, [("2026-01-02", 5.0), ("2026-01-05", 5.2)], [("2026-01-05", 5.3)])
    r = {x.data.day: x for x in cambio_diario(bronze, F.lit(date(2026, 1, 6))).collect()}
    assert [r[d].dolar_venda for d in (2, 3, 4, 5, 6)] == [Decimal(x) for x in ("5.0", "5.0", "5.0", "5.3", "5.3")]
    assert r[2].dia_util and not r[3].dia_util


def test_preco_invalido_sai_e_vigencia_termina_na_troca(spark):
    from regras_batch import precos_vigentes
    bronze = spark.createDataFrame(
        [("1", "10.00", "2026-01-01", 1), ("1", "11.00", "2026-02-01", 1), ("1", "abc", "2026-03-01", 1)],
        "peca_id string, preco_usd string, vigente_desde string, _ingerido_em int")
    r = precos_vigentes(bronze).orderBy("vigente_desde").collect()
    assert [(x.preco_usd, x.vigente_ate) for x in r] == [(Decimal("10.00"), date(2026, 2, 1)), (Decimal("11.00"), None)]
