"""Simulador do ERP da Frota 360.

python simulador/erp.py carga     -> cadastros e 12 meses de histórico (roda uma vez)
python simulador/erp.py operar    -> gera mudanças até Ctrl+C
"""
import argparse
import os
import random
import time
from datetime import date, datetime

import psycopg
from dotenv import load_dotenv

from historico import FUSO, gerar

SEGMENTOS = ["Logística", "Alimentos", "Metalurgia", "Varejo", "Papel e Celulose"]
CIDADES = [("Porto Alegre", "RS"), ("Caxias do Sul", "RS"), ("Joinville", "SC"),
           ("Curitiba", "PR"), ("Campinas", "SP"), ("Contagem", "MG")]
MODELOS = [("FX-E18", "ELETRICA", 1800, 145000), ("FX-E25", "ELETRICA", 2500, 182000),
           ("FX-G25", "GLP", 2500, 138000), ("FX-G35", "GLP", 3500, 176000),
           ("FX-D50", "DIESEL", 5000, 265000)]
PECAS = [("Filtro de óleo", 85), ("Kit de vedação hidráulica", 420), ("Corrente do mastro", 1350),
         ("Pneu maciço", 980), ("Bomba hidráulica", 3900), ("Módulo de bateria", 7200),
         ("Pastilha de freio", 260), ("Sensor de temperatura", 190)]
FALHAS = ["Superaquecimento", "Vazamento hidráulico", "Falha no freio",
          "Vibração anormal", "Bateria não segura carga"]


def conectar():
    load_dotenv()
    return psycopg.connect(
        host=os.environ["PG_HOST"], port=os.environ["PG_PORT"], dbname=os.environ["PG_DB"],
        user=os.environ["PG_USER"], password=os.environ["PG_PASSWORD"])


def registrar_valor(cur, contrato_id, valor, desde):
    cur.execute(
        "INSERT INTO erp.contrato_valor (contrato_id, vigente_desde, valor_mensal) VALUES (%s, %s, %s) "
        "ON CONFLICT (contrato_id, vigente_desde) DO UPDATE SET valor_mensal = excluded.valor_mensal",
        (contrato_id, desde, valor))


def inserir_contrato(cur, cliente_id, equipamento_id, valor_aquisicao, inicio):
    valor = round(float(valor_aquisicao) * random.uniform(0.025, 0.04), 2)
    contrato_id = cur.execute(
        "INSERT INTO erp.contrato (cliente_id, equipamento_id, valor_mensal, sla_horas, data_inicio) "
        "VALUES (%s, %s, %s, %s, %s) RETURNING contrato_id",
        (cliente_id, equipamento_id, valor, random.choice([8, 24, 48]), inicio)).fetchone()[0]
    registrar_valor(cur, contrato_id, valor, inicio)
    cur.execute("UPDATE erp.equipamento SET status = 'LOCADO' WHERE equipamento_id = %s", (equipamento_id,))


def copiar(cur, tabela, linhas):
    colunas = list(linhas[0])
    with cur.copy(f"COPY erp.{tabela} ({', '.join(colunas)}) FROM STDIN") as copia:
        for linha in linhas:
            copia.write_row([linha[c] for c in colunas])


def carga(conn, n_clientes=40, n_equipamentos=200, meses=12):
    random.seed(360)
    with conn.transaction(), conn.cursor() as cur:
        if cur.execute("SELECT count(*) FROM erp.cliente").fetchone()[0]:
            raise SystemExit("A carga inicial já foi feita. Use: python simulador/erp.py operar")
        clientes, equipamentos = [], []
        for i in range(1, n_clientes + 1):
            cidade, uf = random.choice(CIDADES)
            cur.execute(
                "INSERT INTO erp.cliente (razao_social, segmento, cidade, uf, email_contato) "
                "VALUES (%s, %s, %s, %s, %s) RETURNING cliente_id",
                (f"Cliente Fictício {i:03d} Ltda", random.choice(SEGMENTOS), cidade, uf,
                 f"contato{i:03d}@example.com"))
            clientes.append(cur.fetchone()[0])
        cur.executemany("INSERT INTO erp.peca (descricao, custo_unitario) VALUES (%s, %s)", PECAS)
        pecas = [{"peca_id": i, "custo_unitario": c} for i, c in
                 cur.execute("SELECT peca_id, custo_unitario FROM erp.peca ORDER BY peca_id").fetchall()]
        for i in range(1, n_equipamentos + 1):
            modelo, energia, capacidade, valor = random.choice(MODELOS)
            ano = random.randint(2017, 2025)
            equipamento_id = cur.execute(
                "INSERT INTO erp.equipamento (numero_serie, modelo, tipo_energia, capacidade_kg, "
                "ano_fabricacao, valor_aquisicao) VALUES (%s, %s, %s, %s, %s, %s) RETURNING equipamento_id",
                (f"F360-{i:05d}", modelo, energia, capacidade, ano, valor)).fetchone()[0]
            equipamentos.append({"equipamento_id": equipamento_id, "ano_fabricacao": ano, "valor_aquisicao": valor})

        linhas = gerar(equipamentos, clientes, pecas, FALHAS, datetime.now(FUSO), meses)
        for tabela, registros in linhas.items():
            copiar(cur, tabela, registros)
        # O COPY traz os ids prontos; a sequência precisa continuar a partir deles
        for tabela, chave in (("contrato", "contrato_id"), ("ordem_servico", "os_id")):
            cur.execute(f"SELECT setval(pg_get_serial_sequence('erp.{tabela}', '{chave}'), max({chave})) "
                        f"FROM erp.{tabela}")
        cur.execute(
            "UPDATE erp.equipamento e SET status = CASE "
            "WHEN EXISTS (SELECT 1 FROM erp.ordem_servico o WHERE o.equipamento_id = e.equipamento_id "
            "AND o.status = 'ABERTA') THEN 'MANUTENCAO' ELSE 'LOCADO' END "
            "WHERE EXISTS (SELECT 1 FROM erp.ordem_servico o WHERE o.equipamento_id = e.equipamento_id "
            "AND o.status = 'ABERTA') OR EXISTS (SELECT 1 FROM erp.contrato c "
            "WHERE c.equipamento_id = e.equipamento_id AND c.status = 'ATIVO')")
    print(f"Carga concluída: {n_clientes} clientes, {n_equipamentos} empilhadeiras e {meses} meses de histórico "
          f"({len(linhas['contrato'])} contratos, {len(linhas['ordem_servico'])} OS).")


def abrir_os(cur):
    eq = cur.execute("SELECT equipamento_id FROM erp.equipamento WHERE status <> 'MANUTENCAO' "
                     "ORDER BY random() LIMIT 1").fetchone()
    if not eq:
        return None
    corretiva = random.random() < 0.7
    os_id = cur.execute(
        "INSERT INTO erp.ordem_servico (equipamento_id, tipo, descricao) VALUES (%s, %s, %s) RETURNING os_id",
        (eq[0], "CORRETIVA" if corretiva else "PREVENTIVA",
         random.choice(FALHAS) if corretiva else "Revisão programada")).fetchone()[0]
    cur.execute("UPDATE erp.equipamento SET status = 'MANUTENCAO' WHERE equipamento_id = %s", eq)
    return f"OS {os_id} aberta para o equipamento {eq[0]}"


def liberar_equipamento(cur, equipamento_id):
    cur.execute(
        "UPDATE erp.equipamento e SET status = CASE WHEN EXISTS (SELECT 1 FROM erp.contrato c "
        "WHERE c.equipamento_id = e.equipamento_id AND c.status = 'ATIVO') THEN 'LOCADO' ELSE 'DISPONIVEL' END "
        "WHERE e.equipamento_id = %s", (equipamento_id,))


def sortear_os_aberta(cur):
    return cur.execute("SELECT os_id, equipamento_id FROM erp.ordem_servico WHERE status = 'ABERTA' "
                       "ORDER BY random() LIMIT 1").fetchone()


def concluir_os(cur):
    os_aberta = sortear_os_aberta(cur)
    if not os_aberta:
        return None
    os_id, equipamento_id = os_aberta
    cur.execute(
        "INSERT INTO erp.os_peca (os_id, peca_id, quantidade, custo_unitario) "
        "SELECT %s, peca_id, %s, custo_unitario FROM erp.peca ORDER BY random() LIMIT %s",
        (os_id, random.randint(1, 3), random.randint(1, 3)))
    cur.execute("UPDATE erp.ordem_servico SET status = 'CONCLUIDA', concluida_em = now(), custo_mao_obra = %s "
                "WHERE os_id = %s", (round(random.uniform(150, 1800), 2), os_id))
    liberar_equipamento(cur, equipamento_id)
    return f"OS {os_id} concluída"


def excluir_os(cur):
    """OS aberta por engano: gera um DELETE real para o CDC tratar."""
    os_aberta = sortear_os_aberta(cur)
    if not os_aberta:
        return None
    cur.execute("DELETE FROM erp.ordem_servico WHERE os_id = %s", (os_aberta[0],))
    liberar_equipamento(cur, os_aberta[1])
    return f"OS {os_aberta[0]} excluída (aberta por engano)"


def reajustar_contrato(cur):
    r = cur.execute(
        "UPDATE erp.contrato SET valor_mensal = round(valor_mensal * %s::numeric, 2) WHERE contrato_id = "
        "(SELECT contrato_id FROM erp.contrato WHERE status = 'ATIVO' ORDER BY random() LIMIT 1) "
        "RETURNING contrato_id, valor_mensal", (round(random.uniform(1.03, 1.10), 4),)).fetchone()
    if not r:
        return None
    registrar_valor(cur, r[0], r[1], date.today())
    return f"Contrato {r[0]} reajustado para R$ {r[1]}"


def encerrar_contrato(cur):
    r = cur.execute(
        "UPDATE erp.contrato SET status = 'ENCERRADO', data_fim = %s WHERE contrato_id = "
        "(SELECT c.contrato_id FROM erp.contrato c JOIN erp.equipamento e USING (equipamento_id) "
        "WHERE c.status = 'ATIVO' AND e.status = 'LOCADO' ORDER BY random() LIMIT 1) "
        "RETURNING contrato_id, equipamento_id", (date.today(),)).fetchone()
    if not r:
        return None
    liberar_equipamento(cur, r[1])
    return f"Contrato {r[0]} encerrado"


def novo_contrato(cur):
    eq = cur.execute("SELECT equipamento_id, valor_aquisicao FROM erp.equipamento e WHERE status = 'DISPONIVEL' "
                     # Um contrato por dia em cada máquina, para a parada nunca cair em dois
                     "AND NOT EXISTS (SELECT 1 FROM erp.contrato c WHERE c.equipamento_id = e.equipamento_id "
                     "AND c.data_fim >= %s) ORDER BY random() LIMIT 1", (date.today(),)).fetchone()
    cli = cur.execute("SELECT cliente_id FROM erp.cliente ORDER BY random() LIMIT 1").fetchone()
    if not eq or not cli:
        return None
    inserir_contrato(cur, cli[0], eq[0], eq[1], date.today())
    return f"Novo contrato: cliente {cli[0]}, equipamento {eq[0]}"


def mudar_cliente(cur):
    cidade, uf = random.choice(CIDADES)
    r = cur.execute("UPDATE erp.cliente SET cidade = %s, uf = %s WHERE cliente_id = "
                    "(SELECT cliente_id FROM erp.cliente ORDER BY random() LIMIT 1) RETURNING cliente_id",
                    (cidade, uf)).fetchone()
    return f"Cliente {r[0]} agora em {cidade}/{uf}" if r else None


EVENTOS = {abrir_os: 32, concluir_os: 30, reajustar_contrato: 14, novo_contrato: 9,
           encerrar_contrato: 7, mudar_cliente: 5, excluir_os: 3}


def operar(conn, intervalo, eventos):
    if not conn.execute("SELECT count(*) FROM erp.cliente").fetchone()[0]:
        raise SystemExit("Banco vazio. Rode antes: python simulador/erp.py carga")
    conn.commit()
    feitos = 0
    while eventos is None or feitos < eventos:
        evento = random.choices(list(EVENTOS), weights=list(EVENTOS.values()))[0]
        with conn.transaction(), conn.cursor() as cur:
            mensagem = evento(cur)
        if mensagem:
            print(time.strftime("%H:%M:%S"), mensagem, flush=True)
            feitos += 1
            time.sleep(intervalo)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Simulador do ERP da Frota 360")
    p.add_argument("comando", choices=["carga", "operar"])
    p.add_argument("--intervalo", type=float, default=2, help="segundos entre eventos")
    p.add_argument("--eventos", type=int, help="para após N eventos (padrão: até Ctrl+C)")
    a = p.parse_args()
    with conectar() as conexao:
        try:
            carga(conexao) if a.comando == "carga" else operar(conexao, a.intervalo, a.eventos)
        except KeyboardInterrupt:
            print("\nSimulador parado.")
