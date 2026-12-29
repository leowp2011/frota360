import json

import pytest
from regras_telemetria import alertas, interpretar

LEITURA = {"evento_id": "a", "equipamento_id": 3, "medido_em": "2026-12-29T18:01:00.250+00:00", "temperatura_c": 70.5,
           "vibracao_mm_s": 2.1, "horimetro_h": 1200.4, "bateria_pct": None, "codigo_falha": None}


def ler(spark, leituras):
    linhas = [("t", 0, i, json.dumps(x)) for i, x in enumerate(leituras)]
    df = spark.createDataFrame(linhas, "topico string, particao int, posicao bigint, valor string")
    return interpretar(df.selectExpr("*", "current_timestamp() AS publicado_em"))


def test_leitura_valida(spark):
    r = ler(spark, [LEITURA]).first()
    assert r._valido and r.medido_em.microsecond == 250000


@pytest.mark.parametrize("mudanca", [
    {"temperatura_c": -999}, {"equipamento_id": None}, {"medido_em": "ontem"}, {"bateria_pct": 140}])
def test_leitura_invalida(spark, mudanca):
    assert ler(spark, [{**LEITURA, **mudanca}]).first()._valido is False


@pytest.mark.parametrize("temperaturas, esperado", [
    ([70, 71, 72], None), ([70, 70, 120], None), ([92, 93, 94], "ATENCAO"), ([101, 102, 103], "CRITICO"),
    ([110, 110], None)])
def test_alerta_usa_a_media_da_janela(spark, temperaturas, esperado):
    r = alertas(ler(spark, [{**LEITURA, "temperatura_c": t} for t in temperaturas])).first()
    assert (r.severidade if r else None) == esperado
