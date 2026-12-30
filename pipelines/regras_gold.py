"""Regras do modelo estrela, separadas do pipeline para poderem ser testadas.

Chave 0 significa "sem contrato" ou "sem cliente": a parada de uma máquina no pátio
continua aparecendo nos totais.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

FUSO = "America/Sao_Paulo"
INICIO, FIM = "1900-01-01", "9999-12-31"
JANELA_ALERTA = "INTERVAL 1 HOUR"  # sinal mais antigo que isso não conta como aviso da parada


def data_local(coluna):
    return F.to_date(F.from_utc_timestamp(coluna, FUSO))


def atual(tabela):
    """Versão vigente de uma tabela com histórico (SCD2)."""
    return tabela.where("__END_AT IS NULL")


# ---------- dimensões ----------

def dim_data(de, ate, spark):
    return spark.range(1).select(F.explode(F.sequence(F.lit(de).cast("date"), F.lit(ate).cast("date"))).alias("data")).select(
        "data", F.year("data").alias("ano"), F.month("data").alias("mes_numero"),
        F.trunc("data", "MM").alias("mes"), F.quarter("data").alias("trimestre"),
        F.weekday("data").alias("dia_semana_numero"), (F.weekday("data") >= 5).alias("fim_de_semana"))


def dim_cliente(cliente):
    """Uma linha por versão do cliente. A primeira vale desde sempre, porque o CDC começou depois.

    O e-mail fica de fora: ninguém precisa dele para analisar contratos.
    """
    versao = Window.partitionBy("cliente_id").orderBy("__START_AT.ocorrido_em", "__START_AT.lsn")
    linhas = (
        cliente.withColumn("versao", F.row_number().over(versao))
        .select(
            (F.col("cliente_id") * 1000 + F.col("versao")).alias("cliente_sk"), "cliente_id", "versao",
            "razao_social", "segmento", "cidade", "uf",
            F.when(F.col("versao") == 1, F.lit(INICIO).cast("timestamp"))
             .otherwise(F.col("__START_AT.ocorrido_em")).alias("valido_de"),
            F.coalesce(F.col("__END_AT.ocorrido_em"), F.lit(FIM).cast("timestamp")).alias("valido_ate"),
            F.col("__END_AT").isNull().alias("atual"))
    )
    sem = linhas.sparkSession.range(1).selectExpr(
        "0 cliente_sk", "0 cliente_id", "1 versao", "'Sem cliente' razao_social", "'Sem cliente' segmento",
        "'-' cidade", "'-' uf", f"TIMESTAMP'{INICIO}' valido_de", f"TIMESTAMP'{FIM}' valido_ate", "true atual")
    return linhas.unionByName(sem)


def dim_equipamento(equipamento):
    linhas = atual(equipamento).select(
        "equipamento_id", "numero_serie", "modelo", "tipo_energia", "capacidade_kg", "ano_fabricacao",
        "valor_aquisicao", "status")
    sem = linhas.sparkSession.range(1).selectExpr(
        "0 equipamento_id", "'-' numero_serie", "'Sem equipamento' modelo", "'-' tipo_energia",
        "CAST(NULL AS INT) capacidade_kg", "CAST(NULL AS INT) ano_fabricacao",
        "CAST(NULL AS DECIMAL(12,2)) valor_aquisicao", "'-' status")
    return linhas.unionByName(sem)


def dim_contrato(contrato):
    linhas = atual(contrato).select(
        "contrato_id", F.format_string("Contrato %03d", "contrato_id").alias("contrato"), "cliente_id",
        "equipamento_id", "sla_horas", "data_inicio", "data_fim", "status",
        F.col("valor_mensal").alias("valor_mensal_atual"))
    sem = linhas.sparkSession.range(1).selectExpr(
        "0 contrato_id", "'Sem contrato' contrato", "0 cliente_id", "0 equipamento_id", "CAST(NULL AS INT) sla_horas",
        "CAST(NULL AS DATE) data_inicio", "CAST(NULL AS DATE) data_fim", "'-' status",
        "CAST(NULL AS DECIMAL(12,2)) valor_mensal_atual")
    return linhas.unionByName(sem)


# ---------- ligações no tempo ----------

def ligar_contrato(df, contrato, data):
    """Acrescenta o contrato que valia para a máquina naquela data, ou 0."""
    c = atual(contrato).select(
        F.col("contrato_id").alias("_contrato"), F.col("cliente_id").alias("_cliente"),
        F.col("equipamento_id").alias("_equipamento"), F.col("sla_horas").alias("_sla"),
        F.col("data_inicio").alias("_de"), F.coalesce("data_fim", F.lit(FIM).cast("date")).alias("_ate"))
    return (
        df.join(c, (df["equipamento_id"] == c["_equipamento"]) & df[data].between(c["_de"], c["_ate"]), "left")
        .withColumn("contrato_id", F.coalesce("_contrato", F.lit(0)))
        .withColumn("cliente_id", F.coalesce("_cliente", F.lit(0)))
        .withColumnRenamed("_sla", "sla_horas")
        .drop("_contrato", "_cliente", "_equipamento", "_de", "_ate")
    )


def ligar_cliente(df, clientes, instante):
    """Troca cliente_id pela versão do cliente que valia naquele instante."""
    v = clientes.select("cliente_sk", F.col("cliente_id").alias("_id"), "valido_de", "valido_ate")
    return (
        df.join(v, (df["cliente_id"] == v["_id"]) & (df[instante] >= v["valido_de"]) & (df[instante] < v["valido_ate"]),
                "left")
        .withColumn("cliente_sk", F.coalesce("cliente_sk", F.lit(0)))
        .drop("cliente_id", "_id", "valido_de", "valido_ate")
    )


# ---------- fatos ----------

def f_ordem_servico(ordem, os_peca, preco, cambio, contrato, clientes):
    """Uma linha por OS. OS aberta ainda não tem custo nem horas."""
    os_ = ordem.withColumn("data", data_local("aberta_em"))
    itens = os_peca.join(os_.select("os_id", "data"), "os_id")
    itens = (
        itens.join(cambio.select("data", "dolar_venda"), "data", "left")
        .join(preco, (itens["peca_id"] == preco["peca_id"]) & (F.col("data") >= F.col("vigente_desde"))
              & (F.col("data") < F.coalesce("vigente_ate", F.lit(FIM).cast("date"))), "left")
    )
    pecas = itens.groupBy("os_id").agg(
        F.sum(F.col("quantidade") * F.col("custo_unitario")).cast("decimal(14,2)").alias("custo_pecas"),
        # O que as mesmas peças custariam pelo preço do fornecedor e o dólar do dia
        F.sum(F.col("quantidade") * F.col("preco_usd") * F.col("dolar_venda")).cast("decimal(14,2)")
         .alias("custo_pecas_reposicao"))
    df = ligar_cliente(ligar_contrato(os_, contrato, "data"), clientes, "aberta_em")
    zero = F.lit(0).cast("decimal(14,2)")
    horas = F.round((F.col("concluida_em").cast("double") - F.col("aberta_em").cast("double")) / 3600, 2)
    return df.join(pecas, "os_id", "left").select(
        "os_id", "data", "equipamento_id", "contrato_id", "cliente_sk", "tipo", "descricao", "status",
        "aberta_em", "concluida_em", horas.alias("horas_reparo"), "sla_horas",
        (horas <= F.col("sla_horas")).alias("dentro_sla"),
        F.coalesce("custo_mao_obra", zero).cast("decimal(14,2)").alias("custo_mao_obra"),
        F.coalesce("custo_pecas", zero).alias("custo_pecas"),
        F.coalesce("custo_pecas_reposicao", zero).alias("custo_pecas_reposicao"),
        (F.coalesce("custo_mao_obra", zero) + F.coalesce("custo_pecas", zero)).cast("decimal(14,2)").alias("custo_total"))


def f_parada(ordens, alerta, telemetria):
    """Uma linha por parada não programada (OS corretiva), dizendo se o sensor avisou antes.

    O alerta só existe quando a janela de 5 minutos fecha. Por isso a antecedência conta
    de janela_fim, e um alerta que fecha depois da parada é "NA HORA", não "ANTES".
    """
    anterior = F.lag("concluida_em").over(Window.partitionBy("equipamento_id").orderBy("aberta_em"))
    # Sinal de antes do conserto anterior pertence à parada anterior
    paradas = (
        ordens.withColumn("_conserto", anterior).where("tipo = 'CORRETIVA'")
        .withColumn("_desde", F.greatest(F.expr(f"aberta_em - {JANELA_ALERTA}"), "_conserto"))
    )
    chave = paradas.select("os_id", F.col("equipamento_id").alias("_eq"), "aberta_em", "_desde")
    avisos = (
        chave.join(alerta, (F.col("_eq") == alerta["equipamento_id"]) & (F.col("janela_fim") > F.col("_desde"))
                   & (F.col("janela_inicio") <= F.col("aberta_em")))
        .groupBy("os_id").agg(F.min("janela_fim").alias("primeiro_alerta_em"))
    )
    medidas = (
        chave.join(telemetria.select("equipamento_id", "medido_em"),
                   (F.col("_eq") == F.col("equipamento_id")) & F.col("medido_em").between(F.col("_desde"), F.col("aberta_em")))
        .select("os_id").distinct().withColumn("_medida", F.lit(True))
    )
    return (
        paradas.join(avisos, "os_id", "left").join(medidas, "os_id", "left")
        .withColumn("aviso_sensor",
                    F.when(F.col("primeiro_alerta_em") <= F.col("aberta_em"), "ANTES")
                    .when(F.col("primeiro_alerta_em").isNotNull(), "NA HORA")
                    .when(F.col("_medida"), "SEM ALERTA").otherwise("SEM TELEMETRIA"))
        .select(
            "os_id", "data", "equipamento_id", "contrato_id", "cliente_sk", F.col("descricao").alias("falha"),
            "aberta_em", "concluida_em", F.col("horas_reparo").alias("horas_parada"),
            F.col("concluida_em").isNull().alias("em_aberto"), "custo_total", "aviso_sensor", "primeiro_alerta_em",
            F.when(F.col("aviso_sensor") == "ANTES", F.round(
                (F.col("aberta_em").cast("double") - F.col("primeiro_alerta_em").cast("double")) / 60, 1))
             .alias("antecedencia_min"))
    )


def f_faturamento_contrato(contrato, contrato_valor, ordens, clientes, hoje):
    """Uma linha por contrato e mês: quanto faturou, quanto custou manter e o que sobrou.

    O valor mensal é dividido pelos dias do mês, então reajuste e contrato que começa ou termina
    no meio do mês entram na proporção certa. Começa no mês da primeira OS, para não somar receita
    de um período sem custo registrado. A margem não inclui depreciação da máquina.
    """
    inicio = ordens.agg(F.trunc(F.min("data"), "MM").alias("_inicio"))
    dias = (
        atual(contrato).crossJoin(inicio)
        .withColumn("_de", F.greatest("data_inicio", "_inicio"))
        .withColumn("_ate", F.least(F.coalesce("data_fim", hoje), hoje))
        .where("_de <= _ate")
        .select("contrato_id", "cliente_id", "equipamento_id", F.explode(F.sequence("_de", "_ate")).alias("dia"))
    )
    valores = contrato_valor.select(
        F.col("contrato_id").alias("_contrato"), "vigente_desde", "valor_mensal",
        F.lead("vigente_desde").over(Window.partitionBy("contrato_id").orderBy("vigente_desde")).alias("_troca"))
    receita = (
        dias.join(valores, (F.col("contrato_id") == F.col("_contrato")) & (F.col("dia") >= F.col("vigente_desde"))
                  & (F.col("dia") < F.coalesce("_troca", F.lit(FIM).cast("date"))), "left")
        .groupBy("contrato_id", "cliente_id", "equipamento_id", F.trunc("dia", "MM").alias("mes"))
        .agg(F.count("*").alias("dias_faturados"),
             F.sum(F.col("valor_mensal").cast("double") / F.dayofmonth(F.last_day("dia"))).cast("decimal(14,2)")
              .alias("faturamento"),
             F.max("dia").alias("_ultimo_dia"))
    )
    custo = ordens.groupBy("contrato_id", F.trunc("data", "MM").alias("mes")).agg(
        F.sum("custo_total").cast("decimal(14,2)").alias("custo_manutencao"), F.count("*").alias("ordens"))
    zero = F.lit(0).cast("decimal(14,2)")
    df = (
        receita.join(custo, ["contrato_id", "mes"], "full")
        .withColumn("cliente_id", F.coalesce("cliente_id", F.lit(0)))
        # Fim do último dia faturado no mês
        .withColumn("_instante", F.to_timestamp(F.date_add(F.coalesce("_ultimo_dia", F.last_day("mes")), 1)))
    )
    return ligar_cliente(df, clientes, "_instante").select(
        "mes", "contrato_id", F.coalesce("equipamento_id", F.lit(0)).alias("equipamento_id"), "cliente_sk",
        F.coalesce("dias_faturados", F.lit(0)).alias("dias_faturados"),
        F.coalesce("faturamento", zero).alias("faturamento"),
        F.coalesce("ordens", F.lit(0)).alias("ordens"),
        F.coalesce("custo_manutencao", zero).alias("custo_manutencao"),
        (F.coalesce("faturamento", zero) - F.coalesce("custo_manutencao", zero)).cast("decimal(14,2)").alias("margem"))


def f_telemetria_hora(telemetria, alerta, contrato, clientes):
    """Uma linha por máquina e hora."""
    horas = telemetria.groupBy("equipamento_id", F.date_trunc("hour", "medido_em").alias("hora")).agg(
        F.count("*").alias("leituras"),
        F.round(F.avg("temperatura_c"), 1).alias("temperatura_media_c"), F.max("temperatura_c").alias("temperatura_max_c"),
        F.round(F.avg("vibracao_mm_s"), 2).alias("vibracao_media_mm_s"), F.max("vibracao_mm_s").alias("vibracao_max_mm_s"),
        F.max("horimetro_h").alias("horimetro_h"), F.min("bateria_pct").alias("bateria_min_pct"))
    alertas = alerta.groupBy("equipamento_id", F.date_trunc("hour", "janela_inicio").alias("hora")).agg(
        F.count("*").alias("alertas"), F.count_if(F.col("severidade") == "CRITICO").alias("alertas_criticos"))
    df = (
        horas.join(alertas, ["equipamento_id", "hora"], "left").fillna(0, ["alertas", "alertas_criticos"])
        .withColumn("data", data_local("hora"))
    )
    return ligar_cliente(ligar_contrato(df, contrato, "data"), clientes, "hora").drop("sla_horas")
