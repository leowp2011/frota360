"""Leva os eventos do Redpanda para o Volume do Databricks em JSON compactado.

python cdc/exportar.py              -> envia o que está pendente e termina
python cdc/exportar.py --continuo   -> continua enviando até Ctrl+C

O offset só é confirmado depois do upload. Se algo cair no meio, os eventos são
reenviados: pode haver repetição, mas não perda. A silver remove as repetições.
"""
import argparse
import gzip
import io
import json
import time
from collections import defaultdict

from confluent_kafka import Consumer, KafkaError, KafkaException
from databricks.sdk import WorkspaceClient

TABELAS = ["cliente", "equipamento", "contrato", "contrato_valor", "peca", "ordem_servico", "os_peca"]
# Tópico no Redpanda -> pasta no Volume
DESTINOS = {f"frota360.erp.{t}": f"cdc/{t}" for t in TABELAS}
DESTINOS["frota360.telemetria"] = "telemetria"
MAX_EVENTOS = 5000
MAX_SEGUNDOS = 10


def ler_lote(consumidor):
    """Junta eventos até MAX_EVENTOS ou MAX_SEGUNDOS."""
    lote, fim = [], time.monotonic() + MAX_SEGUNDOS
    while len(lote) < MAX_EVENTOS and time.monotonic() < fim:
        for m in consumidor.consume(MAX_EVENTOS - len(lote), timeout=1):
            if m.error():
                if m.error().code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                    continue  # tópico que ainda não foi criado
                raise KafkaException(m.error())
            lote.append(m)
    return lote


def texto(b):
    return b.decode("utf-8") if b is not None else None


def enviar(ws, volume, lote):
    grupos = defaultdict(list)
    for m in lote:
        grupos[m.topic(), m.partition()].append(m)
    for (topico, particao), msgs in grupos.items():
        pasta = DESTINOS[topico]
        nome = pasta.split("/")[-1]
        linhas = "".join(json.dumps({
            "topico": topico, "particao": particao, "posicao": m.offset(),
            "publicado_ms": m.timestamp()[1], "chave": texto(m.key()), "valor": texto(m.value()),
        }, ensure_ascii=False) + "\n" for m in msgs)
        arquivo = f"{nome}-p{particao}-{msgs[0].offset():012d}-{msgs[-1].offset():012d}.json.gz"
        ws.files.upload(f"{volume}/{pasta}/{arquivo}", io.BytesIO(gzip.compress(linhas.encode("utf-8"))),
                        overwrite=True)
        print(f"{time.strftime('%H:%M:%S')} {nome}: {len(msgs)} eventos enviados", flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--broker", default="localhost:19092")
    p.add_argument("--perfil", default="frota360", help="perfil da Databricks CLI")
    p.add_argument("--volume", default="/Volumes/workspace/frota360_dev_bronze/landing")
    p.add_argument("--continuo", action="store_true")
    a = p.parse_args()

    ws = WorkspaceClient(profile=a.perfil)
    for pasta in DESTINOS.values():
        ws.files.create_directory(f"{a.volume}/{pasta}")

    consumidor = Consumer({
        "bootstrap.servers": a.broker,
        "broker.address.family": "v4",  # no Windows, localhost pode resolver para IPv6 e falhar
        "group.id": "frota360-exportador",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumidor.subscribe(list(DESTINOS))
    total, tentativas_sem_particao = 0, 0
    try:
        while True:
            lote = ler_lote(consumidor)
            if lote:
                enviar(ws, a.volume, lote)
                consumidor.commit(asynchronous=False)
                total += len(lote)
            elif not consumidor.assignment():
                tentativas_sem_particao += 1
                if tentativas_sem_particao == 6:
                    raise SystemExit("Nenhum tópico encontrado. O Redpanda e o conector estão ativos?")
            elif not a.continuo:
                break
    except KeyboardInterrupt:
        pass
    finally:
        consumidor.close()
    print(f"Concluído: {total} eventos enviados.")


if __name__ == "__main__":
    main()
