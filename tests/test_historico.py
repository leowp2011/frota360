from collections import defaultdict
from datetime import date, datetime

import pytest
from historico import FUSO, gerar, meses_antes

AGORA = datetime(2026, 12, 29, 15, tzinfo=FUSO)
EQUIPAMENTOS = [{"equipamento_id": i, "ano_fabricacao": 2017 + i % 9, "valor_aquisicao": 150000} for i in range(1, 201)]
PECAS = [{"peca_id": i, "custo_unitario": c} for i, c in enumerate([85, 420, 1350, 980, 3900, 7200, 260, 190], 1)]


@pytest.fixture(scope="module")
def dados():
    return gerar(EQUIPAMENTOS, list(range(1, 41)), PECAS, ["Superaquecimento"], AGORA)


def por_maquina(linhas):
    grupos = defaultdict(list)
    for x in linhas:
        grupos[x["equipamento_id"]].append(x)
    return grupos.values()


def test_meses_antes_vira_o_ano():
    assert meses_antes(date(2026, 12, 29), 12) == date(2025, 12, 1)
    assert meses_antes(date(2026, 1, 31), 1) == date(2025, 12, 1)


def test_maquina_nunca_tem_dois_contratos_no_mesmo_dia(dados):
    for contratos in por_maquina(dados["contrato"]):
        for anterior, seguinte in zip(contratos, contratos[1:]):
            assert anterior["data_fim"] < seguinte["data_inicio"]


def test_valor_atual_do_contrato_e_o_ultimo_reajuste(dados):
    ultimo = {v["contrato_id"]: v["valor_mensal"] for v in dados["contrato_valor"]}
    assert {c["contrato_id"]: c["valor_mensal"] for c in dados["contrato"]} == ultimo
    assert len(dados["contrato_valor"]) > len(dados["contrato"])


def test_os_da_mesma_maquina_nao_se_sobrepoem(dados):
    for ordens in por_maquina(dados["ordem_servico"]):
        for anterior, seguinte in zip(ordens, ordens[1:]):
            assert anterior["concluida_em"] and anterior["concluida_em"] <= seguinte["aberta_em"]


def test_nada_acontece_no_futuro(dados):
    assert all(o["aberta_em"] <= AGORA and (o["concluida_em"] or AGORA) <= AGORA for o in dados["ordem_servico"])
    assert all(v["vigente_desde"] <= AGORA.date() for v in dados["contrato_valor"])


def test_historico_cobre_todos_os_meses(dados):
    assert len({(o["aberta_em"].year, o["aberta_em"].month) for o in dados["ordem_servico"]}) == 13
