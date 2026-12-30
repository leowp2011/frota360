"""Cenário pequeno com o resultado calculado à mão."""
from datetime import date, datetime
from decimal import Decimal

import pytest

SEQ = "struct<lsn:bigint,ocorrido_em:timestamp>"
D, T = date, datetime


@pytest.fixture(scope="module")
def s(spark):
    def df(linhas, schema):
        return spark.createDataFrame(linhas, schema)

    ini = (1, T(2026, 1, 1))
    troca = (2, T(2026, 1, 20, 12))
    return {
        "cliente": df([(1, "A", "Varejo", "Curitiba", "PR", "a@x", ini, troca),
                       (1, "A", "Varejo", "Joinville", "SC", "a@x", troca, None)],
                      f"cliente_id int, razao_social string, segmento string, cidade string, uf string, "
                      f"email_contato string, __START_AT {SEQ}, __END_AT {SEQ}"),
        # Máquina 5: contrato 1 até 10/01, contrato 2 a partir de 16/01. A versão antiga do 1 não pode contar.
        "contrato": df([(1, 1, 5, Decimal("3100"), 24, D(2025, 6, 1), None, "ATIVO", ini, troca),
                        (1, 1, 5, Decimal("3100"), 24, D(2025, 6, 1), D(2026, 1, 10), "ENCERRADO", troca, None),
                        (2, 1, 5, Decimal("6200"), 8, D(2026, 1, 16), None, "ATIVO", ini, None)],
                       f"contrato_id int, cliente_id int, equipamento_id int, valor_mensal decimal(12,2), sla_horas int, "
                       f"data_inicio date, data_fim date, status string, __START_AT {SEQ}, __END_AT {SEQ}"),
        "contrato_valor": df([(1, D(2025, 6, 1), Decimal("3100")), (2, D(2026, 1, 16), Decimal("3100")),
                              (2, D(2026, 1, 22), Decimal("6200"))],
                             "contrato_id int, vigente_desde date, valor_mensal decimal(12,2)"),
        "ordem": df([
            # 02h UTC do dia 11 ainda é dia 10 em São Paulo: contrato 1
            (10, 5, "CORRETIVA", "Freio", "CONCLUIDA", T(2026, 1, 11, 2), T(2026, 1, 11, 12), Decimal("100")),
            (11, 5, "PREVENTIVA", "Revisão", "CONCLUIDA", T(2026, 1, 13, 12), T(2026, 1, 13, 14), Decimal("50")),
            (12, 5, "CORRETIVA", "Vibração", "CONCLUIDA", T(2026, 1, 21, 12, 7), T(2026, 1, 21, 22, 7), Decimal("9000")),
            (13, 5, "CORRETIVA", "Vibração", "ABERTA", T(2026, 1, 25, 12, 2), None, None)],
            "os_id int, equipamento_id int, tipo string, descricao string, status string, aberta_em timestamp, "
            "concluida_em timestamp, custo_mao_obra decimal(12,2)"),
        "os_peca": df([(10, 1, 2, Decimal("30")), (10, 2, 1, Decimal("40"))],
                      "os_id int, peca_id int, quantidade int, custo_unitario decimal(12,2)"),
        "preco": df([(1, D(2026, 1, 1), D(2026, 2, 1), Decimal("10")), (1, D(2026, 2, 1), None, Decimal("99")),
                     (2, D(2026, 1, 1), None, Decimal("20"))],
                    "peca_id int, vigente_desde date, vigente_ate date, preco_usd decimal(12,2)"),
        "cambio": df([(D(2026, 1, 10), Decimal("5"))], "data date, dolar_venda decimal(10,5)"),
        "alerta": df([(5, T(2026, 1, 21, 12, 0), T(2026, 1, 21, 12, 5), "CRITICO"),
                      (5, T(2026, 1, 25, 12, 0), T(2026, 1, 25, 12, 5), "ATENCAO")],
                     "equipamento_id int, janela_inicio timestamp, janela_fim timestamp, severidade string"),
        "telemetria": df([(5, T(2026, 1, 21, 12, 1), 90.0, 7.0, 10.0, None), (5, T(2026, 1, 25, 12, 1), 90.0, 7.0, 11.0, None)],
                         "equipamento_id int, medido_em timestamp, temperatura_c double, vibracao_mm_s double, "
                         "horimetro_h double, bateria_pct double"),
    }


@pytest.fixture(scope="module")
def ordens(s):
    import regras_gold as r
    return r.f_ordem_servico(s["ordem"], s["os_peca"], s["preco"], s["cambio"], s["contrato"],
                             r.dim_cliente(s["cliente"])).cache()


def test_os_liga_ao_contrato_e_ao_cliente_da_epoca(ordens):
    r = {x.os_id: x for x in ordens.collect()}
    assert len(r) == 4
    assert {k: v.contrato_id for k, v in r.items()} == {10: 1, 11: 0, 12: 2, 13: 2}
    assert {k: v.cliente_sk for k, v in r.items()} == {10: 1001, 11: 0, 12: 1002, 13: 1002}


def test_custo_sla_e_reposicao(ordens):
    r = {x.os_id: x for x in ordens.collect()}
    assert r[10].custo_total == Decimal("200.00")                # 100 + 2x30 + 40
    assert r[10].custo_pecas_reposicao == Decimal("200.00")      # (2x10 + 20) x 5
    assert r[10].dentro_sla and r[12].dentro_sla is False        # 10h: prazo de 24h e de 8h
    assert r[13].horas_reparo is None and r[13].custo_total == 0


def test_alerta_so_conta_como_aviso_se_fechou_antes(s, ordens):
    import regras_gold as r
    p = {x.os_id: x for x in r.f_parada(ordens, s["alerta"], s["telemetria"]).collect()}
    assert {k: v.aviso_sensor for k, v in p.items()} == {10: "SEM TELEMETRIA", 12: "ANTES", 13: "NA HORA"}
    assert p[12].antecedencia_min == 2.0 and p[13].antecedencia_min is None


def test_faturamento_proporcional_com_reajuste(s, ordens):
    import regras_gold as r
    from pyspark.sql import functions as F
    linhas = r.f_faturamento_contrato(s["contrato"], s["contrato_valor"], ordens, r.dim_cliente(s["cliente"]),
                                      F.lit(D(2026, 1, 25))).collect()
    f = {x.contrato_id: x for x in linhas}
    assert len(linhas) == 3 and all(x.mes == D(2026, 1, 1) for x in linhas)
    assert (f[1].dias_faturados, f[1].faturamento, f[1].margem) == (10, Decimal("1000.00"), Decimal("800.00"))
    assert f[2].faturamento == Decimal("1400.00")                # 6 dias a 100 + 4 dias a 200
    assert f[2].margem == Decimal("-7600.00")
    assert (f[0].faturamento, f[0].custo_manutencao) == (0, Decimal("50.00"))


def test_dimensoes_tem_a_linha_sem_contrato_e_nao_expoem_email(s):
    import regras_gold as r
    assert r.dim_contrato(s["contrato"]).count() == 3
    c = r.dim_cliente(s["cliente"])
    assert c.count() == 3 and "email_contato" not in c.columns


def test_telemetria_por_hora(s):
    import regras_gold as r
    t = r.f_telemetria_hora(s["telemetria"], s["alerta"], s["contrato"], r.dim_cliente(s["cliente"])).orderBy("hora").collect()
    assert [(x.contrato_id, x.leituras, x.alertas, x.alertas_criticos) for x in t] == [(2, 1, 1, 1), (2, 1, 1, 0)]
