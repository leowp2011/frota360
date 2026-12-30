"""Gera o passado da locadora: contratos, reajustes e ordens de serviço.

Só monta as linhas, sem acessar o banco, para poder ser testado.
"""
import random
from datetime import date, datetime, time, timedelta, timezone

FUSO = timezone(timedelta(hours=-3))
FROTA_PROBLEMATICA = 0.10  # máquinas que quebram muito mais que as outras


def meses_antes(dia, meses):
    """Primeiro dia do mês, N meses antes."""
    total = dia.year * 12 + dia.month - 1 - meses
    return date(total // 12, total % 12 + 1, 1)


def carimbo(dia, hora=9):
    return datetime.combine(dia, time(hora), FUSO)


def gerar_contratos(rng, equipamentos, clientes, inicio, hoje):
    """Contratos em sequência, sem sobreposição, e a tabela de valores de cada um.

    Alguns começam até um ano antes da janela, para haver reajuste de aniversário dentro dela.
    """
    contratos, valores = [], []
    for eq in equipamentos:
        dia = max(inicio + timedelta(days=rng.randint(-365, 60)), date(eq["ano_fabricacao"], 1, 1))
        while dia < hoje:
            fim = dia + timedelta(days=rng.randint(150, 720))
            encerrado = fim < hoje
            contrato_id = len(contratos) + 1
            valor = round(eq["valor_aquisicao"] * rng.uniform(0.025, 0.04), 2)
            vigencia, ultima = dia, dia
            while vigencia <= min(fim, hoje):
                valores.append({"contrato_id": contrato_id, "vigente_desde": vigencia, "valor_mensal": valor,
                                "criado_em": carimbo(vigencia), "atualizado_em": carimbo(vigencia)})
                ultima, valor_atual = vigencia, valor
                vigencia += timedelta(days=365)
                valor = round(valor * rng.uniform(1.03, 1.10), 2)
            contratos.append({
                "contrato_id": contrato_id, "cliente_id": rng.choice(clientes),
                "equipamento_id": eq["equipamento_id"], "valor_mensal": valor_atual,
                "sla_horas": rng.choice([8, 24, 48]), "data_inicio": dia, "data_fim": fim if encerrado else None,
                "status": "ENCERRADO" if encerrado else "ATIVO",
                "criado_em": carimbo(dia), "atualizado_em": carimbo(fim if encerrado else ultima)})
            dia = fim + timedelta(days=rng.randint(1, 60))
    return contratos, valores


def gerar_ordens(rng, equipamentos, contratos, pecas, falhas, inicio, agora):
    """OS de cada máquina, uma por vez. Máquina locada quebra mais do que máquina no pátio."""
    ordens, os_pecas = [], []
    locacoes = {}
    for c in contratos:
        locacoes.setdefault(c["equipamento_id"], []).append((c["data_inicio"], c["data_fim"] or date.max))

    for eq in equipamentos:
        idade = agora.year - eq["ano_fabricacao"]
        problematica = rng.random() < FROTA_PROBLEMATICA
        corretivas_mes = rng.uniform(0.9, 1.6) if problematica else 0.08 + 0.02 * idade
        periodos = locacoes.get(eq["equipamento_id"], [])
        proxima_preventiva = inicio + timedelta(days=rng.randint(0, 90))
        livre_em = carimbo(inicio, 0)
        dia = inicio
        while dia <= agora.date():
            locada = any(i <= dia <= f for i, f in periodos)
            tipo = None
            if rng.random() < corretivas_mes / 30 * (1 if locada else 0.15):
                tipo = "CORRETIVA"
            elif dia >= proxima_preventiva:
                tipo = "PREVENTIVA"
            aberta = carimbo(dia, 0) + timedelta(minutes=rng.randint(6 * 60, 20 * 60))
            if tipo and livre_em <= aberta <= agora:
                if tipo == "PREVENTIVA":
                    proxima_preventiva = dia + timedelta(days=90)
                    horas = rng.uniform(2, 6)
                else:
                    horas = min(rng.lognormvariate(2.5, 0.9), 240)
                concluida = aberta + timedelta(hours=horas)
                aberta_ainda = concluida > agora
                ordens.append({
                    "equipamento_id": eq["equipamento_id"], "tipo": tipo,
                    "descricao": rng.choice(falhas) if tipo == "CORRETIVA" else "Revisão programada",
                    "status": "ABERTA" if aberta_ainda else "CONCLUIDA", "aberta_em": aberta,
                    "concluida_em": None if aberta_ainda else concluida,
                    "custo_mao_obra": None if aberta_ainda else round(rng.uniform(60, 120) * (horas ** 0.7 + 1), 2),
                    "criado_em": aberta, "atualizado_em": aberta if aberta_ainda else concluida})
                livre_em = concluida
            dia += timedelta(days=1)

    ordens.sort(key=lambda o: o["aberta_em"])
    for os_id, o in enumerate(ordens, 1):
        o["os_id"] = os_id
        if o["status"] == "ABERTA":
            continue
        # Preventiva troca só item barato; corretiva pode levar qualquer peça
        opcoes = [p for p in pecas if o["tipo"] == "CORRETIVA" or p["custo_unitario"] < 500]
        for p in rng.sample(opcoes, rng.randint(1, 2)):
            os_pecas.append({"os_id": os_id, "peca_id": p["peca_id"], "quantidade": rng.choice([1, 1, 1, 2]),
                             "custo_unitario": p["custo_unitario"],
                             "criado_em": o["concluida_em"], "atualizado_em": o["concluida_em"]})
    return ordens, os_pecas


def gerar(equipamentos, clientes, pecas, falhas, agora, meses=12, semente=360):
    rng = random.Random(semente)
    inicio = meses_antes(agora.date(), meses)
    contratos, valores = gerar_contratos(rng, equipamentos, clientes, inicio, agora.date())
    ordens, os_pecas = gerar_ordens(rng, equipamentos, contratos, pecas, falhas, inicio, agora)
    return {"contrato": contratos, "contrato_valor": valores, "ordem_servico": ordens, "os_peca": os_pecas}
