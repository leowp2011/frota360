"""Regras da silver do ERP, separadas do pipeline para poderem ser testadas."""
from dataclasses import dataclass

from pyspark.sql import functions as F

ENVELOPE = "op STRING, before STRING, after STRING, source STRUCT<lsn: BIGINT, ts_ms: BIGINT>"


@dataclass(frozen=True)
class Tabela:
    chaves: tuple
    colunas: dict
    scd: int = 1
    regra: str = "true"  # condição extra para a linha ser válida


CARIMBOS = {"criado_em": "timestamp", "atualizado_em": "timestamp"}

TABELAS = {
    "cliente": Tabela(("cliente_id",), {
        "cliente_id": "int", "razao_social": "string", "segmento": "string", "cidade": "string",
        "uf": "string", "email_contato": "string", **CARIMBOS}, scd=2),
    "equipamento": Tabela(("equipamento_id",), {
        "equipamento_id": "int", "numero_serie": "string", "modelo": "string", "tipo_energia": "string",
        "capacidade_kg": "int", "ano_fabricacao": "int", "valor_aquisicao": "decimal(12,2)",
        "status": "string", **CARIMBOS}, scd=2, regra="capacidade_kg > 0"),
    "contrato": Tabela(("contrato_id",), {
        "contrato_id": "int", "cliente_id": "int", "equipamento_id": "int", "valor_mensal": "decimal(12,2)",
        "sla_horas": "int", "data_inicio": "date", "data_fim": "date", "status": "string", **CARIMBOS},
        scd=2, regra="valor_mensal > 0 AND data_inicio IS NOT NULL"),
    "contrato_valor": Tabela(("contrato_id", "vigente_desde"), {
        "contrato_id": "int", "vigente_desde": "date", "valor_mensal": "decimal(12,2)", **CARIMBOS},
        regra="valor_mensal > 0"),
    "peca": Tabela(("peca_id",), {
        "peca_id": "int", "descricao": "string", "custo_unitario": "decimal(12,2)", **CARIMBOS},
        regra="custo_unitario >= 0"),
    "ordem_servico": Tabela(("os_id",), {
        "os_id": "int", "equipamento_id": "int", "tipo": "string", "descricao": "string", "status": "string",
        "aberta_em": "timestamp", "concluida_em": "timestamp", "custo_mao_obra": "decimal(12,2)", **CARIMBOS},
        regra="equipamento_id IS NOT NULL AND (concluida_em IS NULL OR concluida_em >= aberta_em)"),
    "os_peca": Tabela(("os_id", "peca_id"), {
        "os_id": "int", "peca_id": "int", "quantidade": "int", "custo_unitario": "decimal(12,2)", **CARIMBOS},
        regra="quantidade > 0"),
}


def converter(coluna, tipo):
    """O Debezium envia date como dias desde 1970; o resto converte direto do texto."""
    if tipo == "date":
        return F.expr(f"date_add(DATE'1970-01-01', CAST(_linha['{coluna}'] AS INT))")
    return F.expr(f"try_cast(_linha['{coluna}'] AS {tipo})")


def interpretar(bronze, nome):
    """Abre o JSON do Debezium, aplica os tipos e marca cada evento como válido ou não."""
    t = TABELAS[nome]
    chaves_ok = " AND ".join(f"{c} IS NOT NULL" for c in t.chaves)
    return (
        bronze.withColumn("_evento", F.from_json("valor", ENVELOPE))
        # No delete não existe "after": a linha apagada vem em "before"
        .withColumn("_linha", F.from_json(F.coalesce("_evento.after", "_evento.before"), "MAP<STRING, STRING>"))
        .select(
            *[converter(c, tipo).alias(c) for c, tipo in t.colunas.items()],
            F.col("_evento.op").alias("_op"),
            F.struct(
                F.col("_evento.source.lsn").alias("lsn"),
                F.timestamp_millis("_evento.source.ts_ms").alias("ocorrido_em"),
            ).alias("_sequencia"),
            "topico", "particao", "posicao", "valor",
        )
        .withColumn("_valido", F.expr(
            f"coalesce({chaves_ok} AND _op IN ('r', 'c', 'u', 'd') AND _sequencia.lsn IS NOT NULL "
            f"AND (_op = 'd' OR ({t.regra})), false)"))
    )
