"""Testes das regras da silver. Precisam de Java; vão rodar no GitHub Actions na etapa 5."""
import json
from datetime import date, datetime
from decimal import Decimal

import pytest
from regras_erp import TABELAS, interpretar

CONTRATO = {"contrato_id": 7, "cliente_id": 1, "equipamento_id": 3, "valor_mensal": "4350.75", "sla_horas": 24,
            "data_inicio": 20000, "data_fim": None, "status": "ATIVO",
            "criado_em": "2026-12-29T17:00:00.123456Z", "atualizado_em": "2026-12-29T17:00:00.123456Z"}


def rodar(spark, nome, op, before=None, after=None, valor=None):
    valor = valor or json.dumps({"op": op, "before": before, "after": after,
                                 "source": {"lsn": 100, "ts_ms": 1798565783493}})
    df = spark.createDataFrame([("t", 0, 1, valor)], "topico string, particao int, posicao bigint, valor string")
    return interpretar(df, nome).first()


def test_converte_tipos(spark):
    r = rodar(spark, "contrato", "c", after=CONTRATO)
    assert r._valido
    assert r.valor_mensal == Decimal("4350.75")
    assert r.data_inicio == date(2024, 10, 4)
    assert r.data_fim is None
    assert r.criado_em.microsecond == 123456
    assert r._sequencia.lsn == 100 and isinstance(r._sequencia.ocorrido_em, datetime)


def test_delete_usa_a_linha_anterior(spark):
    r = rodar(spark, "contrato", "d", before=CONTRATO)
    assert r._valido and r.contrato_id == 7


def test_update_usa_a_linha_nova(spark):
    r = rodar(spark, "contrato", "u", before=CONTRATO, after={**CONTRATO, "valor_mensal": "5000.00"})
    assert r.valor_mensal == Decimal("5000.00")


@pytest.mark.parametrize("mudanca", [{"valor_mensal": "0"}, {"valor_mensal": "abc"}, {"contrato_id": None}])
def test_linha_invalida_vai_para_quarentena(spark, mudanca):
    assert rodar(spark, "contrato", "c", after={**CONTRATO, **mudanca})._valido is False


def test_json_quebrado_vai_para_quarentena(spark):
    assert rodar(spark, "cliente", None, valor="{quebrado")._valido is False


def test_todas_as_tabelas_compilam(spark):
    for nome in TABELAS:
        assert rodar(spark, nome, "c", after={})._valido is False
