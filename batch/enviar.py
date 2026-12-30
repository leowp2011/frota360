"""Fontes batch: câmbio do Banco Central e tabela de preços do fornecedor de peças.

python batch/enviar.py

O câmbio é real (API pública PTAX). A tabela de preços é fictícia, em dólar, um CSV por mês.
"""
import argparse
import csv
import io
import json
import random
import sys
import time
import urllib.parse
import urllib.request
from datetime import date, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1] / "simulador"))
from historico import meses_antes  # noqa: E402

PTAX = "https://olinda.bcb.gov.br/olinda/servico/PTAX/versao/v1/odata/CotacaoDolarPeriodo(dataInicial=@i,dataFinalCotacao=@f)"
DOLAR_BASE = 5.40  # usado só para criar o primeiro preço em dólar a partir do custo do ERP


def baixar_cambio(inicio, fim):
    params = {"@i": f"'{inicio:%m-%d-%Y}'", "@f": f"'{fim:%m-%d-%Y}'", "$format": "json",
              "$select": "cotacaoCompra,cotacaoVenda,dataHoraCotacao"}
    url = PTAX + "?" + urllib.parse.urlencode(params, safe="@$',")
    for tentativa in range(3):
        try:
            with urllib.request.urlopen(url, timeout=30) as r:
                corpo = r.read()
            break
        except OSError:
            if tentativa == 2:
                raise SystemExit("A API do Banco Central não respondeu. Tente de novo em alguns minutos.")
            time.sleep(5)
    if not json.loads(corpo)["value"]:
        raise SystemExit("A API do Banco Central não devolveu cotações para o período.")
    return corpo


def tabela_precos(pecas, inicio, hoje):
    """Um CSV por mês. Rodar de novo gera sempre os mesmos preços."""
    arquivos = {}
    precos = {i: custo / DOLAR_BASE for i, (_, custo) in enumerate(pecas, 1)}
    rng, mes = random.Random(360), inicio
    while mes <= hoje:
        saida = io.StringIO()
        w = csv.writer(saida, lineterminator="\n")
        w.writerow(["peca_id", "descricao", "preco_usd", "vigente_desde"])
        for i, (descricao, _) in enumerate(pecas, 1):
            w.writerow([i, descricao, f"{precos[i]:.2f}", mes.isoformat()])
            precos[i] *= rng.uniform(0.985, 1.03)
        arquivos[f"precos-{mes:%Y-%m}.csv"] = saida.getvalue().encode("utf-8")
        mes = meses_antes(mes, -1)
    return arquivos


def main():
    from databricks.sdk import WorkspaceClient
    from erp import PECAS

    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--perfil", default="frota360", help="perfil da Databricks CLI")
    p.add_argument("--volume", default="/Volumes/workspace/frota360_dev_bronze/landing")
    p.add_argument("--meses", type=int, default=12)
    a = p.parse_args()

    hoje = date.today()
    inicio = meses_antes(hoje, a.meses)
    # Dez dias a mais para o primeiro dia da janela já ter uma cotação anterior
    cambio = baixar_cambio(inicio - timedelta(days=10), hoje)
    ws = WorkspaceClient(profile=a.perfil)
    envios = {f"cambio/ptax-{time.strftime('%Y%m%d-%H%M%S')}.json": cambio}
    envios |= {f"preco_peca/{nome}": corpo for nome, corpo in tabela_precos(PECAS, inicio, hoje).items()}
    for pasta in ("cambio", "preco_peca"):
        ws.files.create_directory(f"{a.volume}/batch/{pasta}")
    for caminho, corpo in envios.items():
        ws.files.upload(f"{a.volume}/batch/{caminho}", io.BytesIO(corpo), overwrite=True)
        print(f"{caminho}: {len(corpo)} bytes enviados", flush=True)


if __name__ == "__main__":
    main()
