"""Simulador dos sensores das empilhadeiras. Publica direto no Redpanda, sem passar pelo banco.

python simulador/telemetria.py --minutos 10

Algumas máquinas se desgastam até falhar. Quando isso acontece, o simulador abre uma OS
corretiva no ERP: a parada fica registrada nas duas fontes, com o sinal aparecendo antes nela.
"""
import argparse
import json
import random
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from erp import conectar

TOPICO = "frota360.telemetria"
REFERENCIA = datetime(2026, 1, 1, tzinfo=timezone.utc)
FALHAS = {"E01": "Superaquecimento", "E02": "Vibração anormal"}


class Maquina:
    def __init__(self, equipamento_id, energia, degradando):
        self.id, self.energia = equipamento_id, energia
        self.bateria = random.uniform(50, 100)
        self.reiniciar(degradando)

    def reiniciar(self, degradando=False):
        self.desgaste = random.uniform(0.3, 0.6) if degradando else random.uniform(0, 0.15)
        self.ritmo = random.uniform(0.004, 0.012) if degradando else 0
        self.falha = random.choice(list(FALHAS))

    def medir(self, agora):
        if not self.ritmo and random.random() < 0.0002:
            self.ritmo = random.uniform(0.004, 0.012)
        self.desgaste = min(1, self.desgaste + self.ritmo)
        self.bateria = 100 if self.bateria < 15 else self.bateria - random.uniform(0, 0.15)
        quente, vibra = (45, 3) if self.falha == "E01" else (12, 8)
        horas = (agora - REFERENCIA).total_seconds() / 3600
        return {
            "evento_id": str(uuid.uuid4()),
            "equipamento_id": self.id,
            "medido_em": agora.isoformat(timespec="milliseconds"),
            "temperatura_c": round(65 + quente * self.desgaste + random.gauss(0, 1.5), 1),
            "vibracao_mm_s": round(max(0, 2 + vibra * self.desgaste + random.gauss(0, 0.2)), 2),
            "horimetro_h": round(self.id * 37 % 8000 + horas * 0.35, 1),
            "bateria_pct": round(self.bateria, 1) if self.energia == "ELETRICA" else None,
            "codigo_falha": self.falha if self.desgaste > 0.9 else None,
        }


def abrir_os(conn, maquina):
    with conn.transaction():
        mudou = conn.execute("UPDATE erp.equipamento SET status = 'MANUTENCAO' WHERE equipamento_id = %s "
                             "AND status <> 'MANUTENCAO' RETURNING 1", (maquina.id,)).fetchone()
        if mudou:
            conn.execute("INSERT INTO erp.ordem_servico (equipamento_id, tipo, descricao) "
                         "VALUES (%s, 'CORRETIVA', %s)", (maquina.id, FALHAS[maquina.falha]))
            print(f"{time.strftime('%H:%M:%S')} Equipamento {maquina.id} parou: {FALHAS[maquina.falha]}. OS aberta.",
                  flush=True)


def criar_topico(broker):
    admin = AdminClient({"bootstrap.servers": broker, "broker.address.family": "v4"})
    if TOPICO not in admin.list_topics(timeout=15).topics:
        for f in admin.create_topics([NewTopic(TOPICO, num_partitions=3, replication_factor=1)]).values():
            f.result()


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--broker", default="localhost:19092")
    p.add_argument("--intervalo", type=float, default=5, help="segundos entre leituras de cada máquina")
    p.add_argument("--minutos", type=float, help="para após N minutos (padrão: até Ctrl+C)")
    a = p.parse_args()

    criar_topico(a.broker)
    produtor = Producer({"bootstrap.servers": a.broker, "broker.address.family": "v4",
                         "enable.idempotence": True, "linger.ms": 50})
    maquinas, atrasados, enviados = {}, [], 0
    fim = time.monotonic() + a.minutos * 60 if a.minutos else float("inf")

    def publicar(evento):
        nonlocal enviados
        # A chave mantém as leituras de uma máquina na mesma partição, em ordem
        produtor.produce(TOPICO, key=str(evento["equipamento_id"]), value=json.dumps(evento))
        enviados += 1

    with conectar() as conn:
        conn.autocommit = True
        proximo_aviso = time.monotonic() + 30
        try:
            while time.monotonic() < fim:
                inicio = time.monotonic()
                for eq_id, energia, status in conn.execute(
                        "SELECT equipamento_id, tipo_energia, status FROM erp.equipamento").fetchall():
                    m = maquinas.get(eq_id) or maquinas.setdefault(
                        eq_id, Maquina(eq_id, energia, random.random() < 0.05))
                    if status == "MANUTENCAO":  # máquina parada não transmite e volta revisada
                        m.reiniciar()
                        continue
                    evento = m.medir(datetime.now(timezone.utc))
                    sorte = random.random()
                    if sorte < 0.005:    # sensor com defeito
                        publicar({**evento, "temperatura_c": -999})
                    elif sorte < 0.015:  # rede instável: chega depois
                        atrasados.append((time.monotonic() + random.uniform(20, 90), evento))
                    else:
                        publicar(evento)
                        if sorte < 0.025:  # reenvio duplicado
                            publicar(evento)
                    if m.desgaste >= 1:
                        abrir_os(conn, m)
                for item in [x for x in atrasados if x[0] <= time.monotonic()]:
                    atrasados.remove(item)
                    publicar(item[1])
                produtor.poll(0)
                if time.monotonic() >= proximo_aviso:
                    print(f"{time.strftime('%H:%M:%S')} {enviados} leituras enviadas", flush=True)
                    proximo_aviso += 30
                time.sleep(max(0, a.intervalo - (time.monotonic() - inicio)))
        except KeyboardInterrupt:
            pass
    for _, evento in atrasados:
        publicar(evento)
    pendentes = produtor.flush(30)
    print(f"Concluído: {enviados - pendentes} leituras enviadas." + (f" {pendentes} falharam." if pendentes else ""))


if __name__ == "__main__":
    main()
