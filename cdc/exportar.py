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

from confluent_kafka import Consumer, KafkaException
from databricks.sdk import WorkspaceClient

TABELAS = ["cliente", "equipamento", "contrato", "peca", "ordem_servico", "os_peca"]
PREFIXO = "frota360.erp."
MAX_EVENTOS = 5000
MAX_SEGUNDOS = 10


def ler_lote(consumidor):
    """Junta eventos até MAX_EVENTOS ou MAX_SEGUNDOS."""
    lote, fim = [], time.monotonic() + MAX_SEGUNDOS
    while len(lote) < MAX_EVENTOS and time.monotonic() < fim:
        for m in consumidor.consume(MAX_EVENTOS - len(lote), timeout=1):
            if m.error():
                raise KafkaException(m.error())
            lote.append(m)
    return lote


def texto(b):
    return b.decode("utf-8") if b is not None else None


def enviar(ws, destino, lote):
    grupos = defaultdict(list)
    for m in lote:
        grupos[m.topic(), m.partition()].append(m)
    for (topico, particao), msgs in grupos.items():
        tabela = topico.removeprefix(PREFIXO)
        linhas = "".join(json.dumps({
            "topico": topico, "particao": particao, "posicao": m.offset(),
            "publicado_ms": m.timestamp()[1], "chave": texto(m.key()), "valor": texto(m.value()),
        }, ensure_ascii=False) + "\n" for m in msgs)
        nome = f"{tabela}-p{particao}-{msgs[0].offset():012d}-{msgs[-1].offset():012d}.json.gz"
        ws.files.upload(f"{destino}/{tabela}/{nome}", io.BytesIO(gzip.compress(linhas.encode("utf-8"))),
                        overwrite=True)
        print(f"{time.strftime('%H:%M:%S')} {tabela}: {len(msgs)} eventos enviados", flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--broker", default="localhost:19092")
    p.add_argument("--perfil", default="frota360", help="perfil da Databricks CLI")
    p.add_argument("--volume", default="/Volumes/workspace/frota360_dev_bronze/landing")
    p.add_argument("--continuo", action="store_true")
    a = p.parse_args()

    ws = WorkspaceClient(profile=a.perfil)
    destino = f"{a.volume}/cdc"
    for tabela in TABELAS:
        ws.files.create_directory(f"{destino}/{tabela}")

    consumidor = Consumer({
        "bootstrap.servers": a.broker,
        "group.id": "frota360-exportador",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumidor.subscribe([PREFIXO + t for t in TABELAS])
    total, tentativas_sem_particao = 0, 0
    try:
        while True:
            lote = ler_lote(consumidor)
            if lote:
                enviar(ws, destino, lote)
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
