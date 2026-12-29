"""Cria ou atualiza o conector Debezium do ERP e espera ele ficar ativo.

python cdc/registrar.py
"""
import json
import os
import time
import urllib.error
import urllib.request

from dotenv import load_dotenv

CONNECT = "http://localhost:8083"
NOME = "frota360-erp"
JSON = "org.apache.kafka.connect.json.JsonConverter"


def configuracao():
    load_dotenv()
    return {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
        "tasks.max": "1",
        # Endereço visto de dentro do Docker, por isso não é localhost:5433
        "database.hostname": "postgres",
        "database.port": "5432",
        "database.dbname": os.environ["PG_DB"],
        "database.user": os.environ["PG_USER"],
        "database.password": os.environ["PG_PASSWORD"],
        # Os tópicos ficam como frota360.erp.<tabela>
        "topic.prefix": "frota360",
        "schema.include.list": "erp",
        "plugin.name": "pgoutput",
        "slot.name": "frota360_slot",
        "publication.name": "frota360_pub",
        "publication.autocreate.mode": "disabled",
        # Primeiro copia o que já existe, depois acompanha as mudanças
        "snapshot.mode": "initial",
        # Valores monetários como texto, sem perder precisão
        "decimal.handling.mode": "string",
        # Só o evento de delete, sem a mensagem vazia que viria em seguida
        "tombstones.on.delete": "false",
        "key.converter": JSON,
        "key.converter.schemas.enable": "false",
        "value.converter": JSON,
        "value.converter.schemas.enable": "false",
        "topic.creation.default.replication.factor": "1",
        "topic.creation.default.partitions": "1",
    }


def chamar(metodo, caminho, corpo=None):
    req = urllib.request.Request(
        CONNECT + caminho, method=metodo,
        data=json.dumps(corpo).encode() if corpo is not None else None,
        headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.load(r)


def esperar_connect(limite=180):
    fim = time.time() + limite
    while time.time() < fim:
        try:
            chamar("GET", "/connectors")
            return
        except OSError:
            print("Aguardando o Debezium iniciar...", flush=True)
            time.sleep(5)
    raise SystemExit("O Debezium não respondeu. Veja: docker compose logs debezium --tail 50")


def main():
    config = configuracao()
    esperar_connect()
    try:
        chamar("PUT", f"/connectors/{NOME}/config", config)
    except urllib.error.HTTPError as e:
        raise SystemExit(f"Configuração recusada: {e.read().decode()}")
    for _ in range(30):
        time.sleep(2)
        try:
            status = chamar("GET", f"/connectors/{NOME}/status")
        except urllib.error.HTTPError:
            continue  # o status leva um instante para existir
        tarefas = status["tasks"]
        falha = next((t for t in [status["connector"], *tarefas] if t["state"] == "FAILED"), None)
        if falha:
            raise SystemExit("Conector falhou:\n" + falha.get("trace", "")[:1500])
        if tarefas and all(t["state"] == "RUNNING" for t in tarefas):
            print(f"Conector {NOME} ativo.")
            return
    raise SystemExit("O conector não ficou ativo a tempo. Rode este script de novo.")


if __name__ == "__main__":
    main()
