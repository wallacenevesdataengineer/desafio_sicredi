from pyspark.sql import functions as F, Window

# ============================================================
# Camada Gold — Desafio Sicredi (Star Schema + Tabela Flat)
#
# Estrutura do processo_sicredi/src/transformations/gold.py:
#   - dimensões com SK determinístico (ROW_NUMBER) via CREATE OR REPLACE TABLE
#   - fato com chaves surrogate + partição ano_mes
#   - tabela de rejeitados, validação de integridade e soma de valores
#
# Regras de negócio do notebook Gold_dados (adaptadas à NOVA silver,
# que já entrega vlr_transacao decimal, dat_transacao timestamp,
# cod_cooperativa com 4 dígitos e hash_linha — não é mais preciso
# re-tratar essas colunas aqui como no notebook):
#   - dim_agencia / dim_associado com SKs
#   - f_transacoes: join com dims, flag/descrição de inconsistência
#   - f_transacoes_rejeitadas: subset com flag_inconsistencia = 1
#   - associado_status_flat (Desafio 2, em SQL): Associado Frequente,
#     Ativo no Crédito, Ativo no Débito nos últimos 3 meses
#
# Premissas assumidas (regra de ouro do desafio):
#   - "Últimos 3 meses" relativos ao MAX(dat_transacao) dos dados
#     (os dados são de 2025; usando current_date() a flat ficaria vazia)
#   - SKs via ROW_NUMBER() (determinístico entre execuções) em vez de
#     monotonically_increasing_id() usado no notebook
# ============================================================


# ============================================================
# STAR SCHEMA — Dimensões
# ============================================================

def gold_dim_agencia(spark, silver_schema, gold_schema):
    """Cria dim_agencia a partir de silver.db_entidade_agencia."""
    spark.sql(f"""
    CREATE OR REPLACE TABLE {gold_schema}.dim_agencia
    USING DELTA
    AS SELECT
      ROW_NUMBER() OVER (ORDER BY cod_cooperativa, cod_agencia) AS sk_agencia,
      cod_cooperativa,
      des_nome_cooperativa,
      cod_agencia,
      des_nome_agencia,
      cod_cooperativa_agencia
    FROM {silver_schema}.db_entidade_agencia
    """)
    cnt = spark.table(f"{gold_schema}.dim_agencia").count()
    print(f"dim_agencia: {cnt} registros")


def gold_dim_associado(spark, silver_schema, gold_schema):
    """Cria dim_associado a partir de silver.db_pessoa_associado."""
    spark.sql(f"""
    CREATE OR REPLACE TABLE {gold_schema}.dim_associado
    USING DELTA
    AS SELECT
      ROW_NUMBER() OVER (ORDER BY num_cpf_cnpj) AS sk_associado,
      num_cpf_cnpj,
      des_nome_associado,
      dat_associacao,
      cod_faixa_renda,
      des_faixa_renda
    FROM {silver_schema}.db_pessoa_associado
    """)
    cnt = spark.table(f"{gold_schema}.dim_associado").count()
    print(f"dim_associado: {cnt} registros")


# ============================================================
# STAR SCHEMA — Fato (regras do notebook Gold_dados)
# ============================================================

def gold_f_transacoes(spark, silver_schema, gold_schema):
    """
    Cria f_transacoes (e f_transacoes_rejeitadas) a partir de
    silver.db_cartoes_transacoes com joins nas dimensões e flags de
    inconsistência (associado/agência não encontrados, valor inválido).
    """
    trans = spark.table(f"{silver_schema}.db_cartoes_transacoes")

    # Regras do notebook: cidade padrão + dt_carga
    df_base = (
        trans
        .withColumn("nom_cidade_estabelecimento", F.coalesce("nom_cidade_estabelecimento", F.lit("NÃO INFORMADA")))
        .withColumn("dt_carga", F.current_date())
    )

    # Joins com as dimensões (silver já garante RI via quarentena;
    # os flags abaixo permanecem como defesa do notebook)
    dim_as = spark.table(f"{gold_schema}.dim_associado").select("num_cpf_cnpj", "sk_associado")
    dim_ag = spark.table(f"{gold_schema}.dim_agencia").select("cod_cooperativa", "cod_agencia", "sk_agencia")

    df_enriquecido = (
        df_base.alias("f")
        .join(dim_as.alias("a"), F.col("f.num_cpf_cnpj") == F.col("a.num_cpf_cnpj"), "left")
        .join(
            dim_ag.alias("g"),
            (F.col("f.cod_cooperativa") == F.col("g.cod_cooperativa"))
            & (F.col("f.cod_agencia") == F.col("g.cod_agencia")),
            "left",
        )
    )

    # Flags de inconsistência (regras do notebook Gold_dados)
    df_validacao = (
        df_enriquecido
        .withColumn(
            "flag_inconsistencia",
            F.when(F.col("a.sk_associado").isNull(), 1)
             .when(F.col("g.sk_agencia").isNull(), 1)
             .when(F.col("vlr_transacao") <= 0, 1)
             .otherwise(0),
        )
        .withColumn(
            "desc_inconsistencia",
            F.when(F.col("a.sk_associado").isNull(), "ASSOCIADO NÃO ENCONTRADO")
             .when(F.col("g.sk_agencia").isNull(), "AGÊNCIA NÃO ENCONTRADA")
             .when(F.col("vlr_transacao") <= 0, "VALOR INVÁLIDO")
             .otherwise(None),
        )
    )

    # SK determinístico da transação (ordena pelo hash_linha da silver)
    sk_order = Window.orderBy("hash_linha")
    df_gold = (
        df_validacao
        .withColumn("sk_transacao", F.row_number().over(sk_order))
        .withColumn("dat_referencia", F.to_date("dat_transacao"))
        .select(
            "sk_transacao",
            "sk_associado",
            "sk_agencia",
            F.col("f.num_cpf_cnpj").alias("num_cpf_cnpj"),
            F.col("f.cod_cooperativa").alias("cod_cooperativa"),
            "cod_cooperativa_agencia",
            F.col("f.cod_agencia").alias("cod_agencia"),
            "cod_conta",
            "num_plastico",
            "dat_transacao",
            "dat_referencia",
            "vlr_transacao",
            "nom_modalidade",
            "nom_cidade_estabelecimento",
            "ano_mes",
            "hash_linha",
            "flag_inconsistencia",
            "desc_inconsistencia",
            "dt_carga",
        )
    )

    (
        df_gold.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("ano_mes")
        .saveAsTable(f"{gold_schema}.f_transacoes")
    )

    # Transações rejeitadas (flag_inconsistencia = 1)
    df_rejeitados = df_gold.filter(F.col("flag_inconsistencia") == 1)
    (
        df_rejeitados.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"{gold_schema}.f_transacoes_rejeitadas")
    )

    cnt = spark.table(f"{gold_schema}.f_transacoes").count()
    cnt_rej = spark.table(f"{gold_schema}.f_transacoes_rejeitadas").count()
    print(f"f_transacoes: {cnt} registros | f_transacoes_rejeitadas: {cnt_rej} registros")


# ============================================================
# DESAFIO 2 — Tabela Flat de Associados (em SQL, conforme pedido)
# ============================================================

def gold_associado_status_flat(spark, gold_schema):
    """
    Tabela flat de associados com indicadores dos últimos 3 meses
    (referência = MAX(dat_transacao) dos dados — ver premissas no topo):
      - associado_frequente: transacionou em cada um dos últimos 3 meses
      - associado_ativo_credito: transacionou a crédito no período
      - associado_ativo_debito: transacionou a débito no período
    """
    spark.sql(f"""
    CREATE OR REPLACE TABLE {gold_schema}.associado_status_flat
    USING DELTA
    AS
    WITH ref AS (
        SELECT MAX(dat_transacao) AS max_data
        FROM {gold_schema}.f_transacoes
    ),
    ultimos_3m AS (
        SELECT
            f.sk_associado,
            date_trunc('month', f.dat_transacao) AS mes_ref,
            f.nom_modalidade
        FROM {gold_schema}.f_transacoes f
        CROSS JOIN ref r
        WHERE f.dat_transacao >= add_months(r.max_data, -3)
          AND f.flag_inconsistencia = 0
    )
    SELECT
        a.sk_associado,
        a.num_cpf_cnpj,
        a.des_nome_associado,
        a.dat_associacao,
        a.des_faixa_renda,
        CASE WHEN COUNT(DISTINCT tx.mes_ref) = 3 THEN 1 ELSE 0 END AS associado_frequente,
        COALESCE(MAX(CASE WHEN tx.nom_modalidade = 'CRÉDITO' THEN 1 END), 0) AS associado_ativo_credito,
        COALESCE(MAX(CASE WHEN tx.nom_modalidade = 'DÉBITO' THEN 1 END), 0) AS associado_ativo_debito,
        current_date() AS dt_referencia
    FROM {gold_schema}.dim_associado a
    LEFT JOIN ultimos_3m tx ON a.sk_associado = tx.sk_associado
    GROUP BY
        a.sk_associado,
        a.num_cpf_cnpj,
        a.des_nome_associado,
        a.dat_associacao,
        a.des_faixa_renda
    """)
    cnt = spark.table(f"{gold_schema}.associado_status_flat").count()
    print(f"associado_status_flat: {cnt} registros")


# ============================================================
# STAR SCHEMA — Validação
# ============================================================

def gold_validacao_star_schema(spark, silver_schema, gold_schema):
    """Valida contagens, integridade referencial (órfãos) e soma de valores."""
    tabelas = [
        ("dim_agencia", f"{gold_schema}.dim_agencia"),
        ("dim_associado", f"{gold_schema}.dim_associado"),
        ("f_transacoes", f"{gold_schema}.f_transacoes"),
        ("f_transacoes_rejeitadas", f"{gold_schema}.f_transacoes_rejeitadas"),
        ("associado_status_flat", f"{gold_schema}.associado_status_flat"),
    ]
    print("\n=== Resumo de registros ===")
    for nome, tbl in tabelas:
        print(f"  {nome}: {spark.table(tbl).count()}")

    fato = spark.table(f"{gold_schema}.f_transacoes")
    print("\n=== Integridade referencial (órfãos) ===")
    for sk_col, dim_tbl in [
        ("sk_associado", f"{gold_schema}.dim_associado"),
        ("sk_agencia", f"{gold_schema}.dim_agencia"),
    ]:
        orfaos = fato.join(spark.table(dim_tbl), sk_col, "left_anti").count()
        print(f"  {sk_col} -> {dim_tbl.split('.')[-1]}: {orfaos} órfãos")

    soma_gold = fato.agg(F.sum("vlr_transacao").alias("soma")).collect()[0]["soma"]
    soma_silver = (
        spark.table(f"{silver_schema}.db_cartoes_transacoes")
        .agg(F.sum("vlr_transacao").alias("soma")).collect()[0]["soma"]
    )
    print(f"\nSoma vlr_transacao: gold={soma_gold} | silver={soma_silver} | match={soma_gold == soma_silver}")


# ============================================================
# PIPELINE GOLD — orquestração
# ============================================================

def run_pipeline_gold(spark, silver_schema="workspace.silver", gold_schema="workspace.gold"):
    """Executa o pipeline completo da camada Gold em ordem de dependência."""
    gold_dim_agencia(spark, silver_schema, gold_schema)
    gold_dim_associado(spark, silver_schema, gold_schema)
    gold_f_transacoes(spark, silver_schema, gold_schema)
    gold_associado_status_flat(spark, gold_schema)
    gold_validacao_star_schema(spark, silver_schema, gold_schema)
    print("\nCamada Gold concluída.")


if __name__ == "__main__":
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.getOrCreate()
    run_pipeline_gold(spark)
