from pyspark.sql import functions as F, Window
import uuid

# ============================================================
# Camada Silver — Desafio Sicredi (sanitização + quarentena)
#
# Padrão estrutural do processo_sicredi/src/transformations/silver.py:
#   - avaliação com motivo_erro -> salvar_quarentena -> tipagem -> RI -> dedup -> MERGE incremental
#
# Regras de negócio do notebook Silver_dados:
#   - transações: normalizar nom_modalidade para CRÉDITO/DÉBITO (variantes sem acento e '0' inválido)
#   - agência: trim + correção do mojibake (UNI?O -> UNIÃO, ESPERAN?A -> ESPERANÇA, AG?NCIA/AGENCIA -> AGÊNCIA)
#   - associado: nome em caixa alta sem acentos/símbolos e des_faixa_renda derivada do cod_faixa_renda (1-5)
#
# Regra adicional do Desafio 1 (PDF): cod_cooperativa com 4 dígitos ("123" -> "0123"),
# mais chave composta cod_cooperativa_agencia (ex.: 0331-11) porque agências de
# cooperativas diferentes são entidades distintas.
#
# Tabelas de quarentena seguem o mesmo padrão quarentena_<tabela> da referência,
# nomeadas a partir das tabelas db_* do desafio para NÃO colidir com as quarentenas
# já existentes no schema silver (quarentena_clientes, quarentena_cartoes, ...).
# ============================================================

CATALOG = "workspace"
BRONZE = f"{CATALOG}.bronze"
SILVER = f"{CATALOG}.silver"


# ============================================================
# Funções auxiliares
# ============================================================

def salvar_quarentena(df_avaliado, colunas, tabela):
    """Salva registros inválidos (motivo_erro != vazio) na tabela de quarentena indicada."""
    quarentena = df_avaliado.filter(F.col("motivo_erro") != "").select(
        *[F.col(c).cast("string").alias(c) for c in colunas],
        F.col("motivo_erro"),
        F.current_timestamp().alias("timestamp_processamento"),
    )
    (
        quarentena.write
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(tabela)
    )


def salva_silver_incremental(spark, df, tabela_full, chave_on, cond_update=None, partition_by=None):
    """
    Grava o DataFrame na tabela silver:
    - se a tabela não existe, ou existe com schema divergente: (re)cria com carga completa
    - senão: MERGE incremental na chave informada
    """
    existe = spark.catalog.tableExists(tabela_full)
    recriar = existe and set(spark.table(tabela_full).columns) != set(df.columns)

    if (not existe) or recriar:
        if recriar:
            spark.sql(f"DROP TABLE IF EXISTS {tabela_full}")
            print(f"Schema divergente — tabela recriada: {tabela_full}")
        writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        if partition_by:
            writer = writer.partitionBy(partition_by)
        writer.saveAsTable(tabela_full)
        print(f"Carga inicial: {tabela_full} ({df.count()} registros)")
    else:
        view = f"vw_stg_{tabela_full.split('.')[-1]}_{str(uuid.uuid4())[:8]}"
        df.createOrReplaceTempView(view)
        update_clause = (
            f"WHEN MATCHED AND {cond_update} THEN UPDATE SET *"
            if cond_update else "WHEN MATCHED THEN UPDATE SET *"
        )
        spark.sql(f"""
            MERGE INTO {tabela_full} tgt
            USING {view} src
            ON {chave_on}
            {update_clause}
            WHEN NOT MATCHED THEN INSERT *
        """)
        print(f"MERGE incremental concluído: {tabela_full}")


# Normalização de modalidade (regra do notebook Silver_dados)
def normaliza_modalidade():
    """CRÉDITO/DÉBITO a partir de variantes sem acento; valores vazios ou só numéricos -> NULL (inválidos)."""
    mod = F.col("nom_modalidade")
    letras = F.regexp_replace(F.upper(mod), "[^A-Z]", "")   # mantém só A-Z
    numeros = F.regexp_replace(mod, "[^0-9]", "")            # mantém só dígitos
    return (
        F.when(letras.isin("CREDITO", "CRDITO"), F.lit("CRÉDITO"))
         .when(letras.isin("DEBITO", "DBITO"), F.lit("DÉBITO"))
         .when((letras == "") | (numeros != ""), F.lit(None))
         .otherwise(mod)
    )


# Limpeza de nome (equivalente nativo do strip_accents_ascii + clean_name do notebook,
# sem UDF — compatível com Spark Connect)
_ACENTOS = "áàâãäéèêëíìîïóòôõöúùûüçÁÀÂÃÄÉÈÊËÍÌÎÏÓÒÔÕÖÚÙÛÜÇ"
_SEM_ACENTOS = "aaaaaeeeeiiiiooooouuuucAAAAAEEEEIIIIOOOOOUUUUC"

def limpa_nome(col):
    """Trim, remove acentos (translate), remove símbolos, colapsa espaços e aplica caixa alta."""
    s = F.translate(F.trim(col), _ACENTOS, _SEM_ACENTOS)
    s = F.regexp_replace(s, "[^A-Za-z ]", " ")
    s = F.regexp_replace(s, " +", " ")
    return F.upper(s)


# Padronização do desafio: cooperativa com 4 dígitos e chave composta coop-agência
def pad_cod_cooperativa():
    return F.lpad(F.col("cod_cooperativa").cast("string"), 4, "0")


# ============================================================
# 1. AGENCIA — sanitização de nomes, chave 4 dígitos, quarentena, dedup por PK
# ============================================================

def processa_db_entidade_agencia(spark):
    COLUNAS = ["cod_cooperativa", "des_nome_cooperativa", "cod_agencia", "des_nome_agencia", "hash_linha"]
    bronze = spark.table(f"{BRONZE}.db_entidade_agencia")

    # Sanitização (regras do notebook Silver_dados): trim + correção do mojibake
    regras = [
        (r"UNI\?O\b", "UNIÃO"),
        (r"ESPERAN\?A\b", "ESPERANÇA"),
        (r"AG\?NCIA\b", "AGÊNCIA"),
        (r"\bAGENCIA\b", "AGÊNCIA"),
    ]
    df = bronze.withColumn("des_nome_cooperativa", F.trim("des_nome_cooperativa")) \
               .withColumn("des_nome_agencia", F.trim("des_nome_agencia"))
    for padrao, substituto in regras:
        df = (
            df
            .withColumn("des_nome_cooperativa", F.regexp_replace("des_nome_cooperativa", padrao, substituto))
            .withColumn("des_nome_agencia", F.regexp_replace("des_nome_agencia", padrao, substituto))
        )

    # Regra do desafio: cod_cooperativa com 4 dígitos ("331" -> "0331") + chave composta
    df = (
        df
        .withColumn("cod_cooperativa", pad_cod_cooperativa())
        .withColumn("cod_cooperativa_agencia", F.concat_ws("-", F.col("cod_cooperativa"), F.col("cod_agencia")))
    )

    # Validação
    df = df.withColumn(
        "motivo_erro",
        F.when(F.col("cod_cooperativa").isNull(), "cod_cooperativa nulo")
         .when(F.col("cod_agencia").isNull(), "cod_agencia nulo")
         .when(F.col("des_nome_cooperativa").isNull() | (F.trim("des_nome_cooperativa") == ""), "des_nome_cooperativa vazio")
         .when(F.col("des_nome_agencia").isNull() | (F.trim("des_nome_agencia") == ""), "des_nome_agencia vazio")
         .otherwise(""),
    )

    salvar_quarentena(df, COLUNAS, f"{SILVER}.quarentena_db_entidade_agencia")

    validos = (
        df.filter(F.col("motivo_erro") == "")
        .select(
            "cod_cooperativa", "des_nome_cooperativa", "cod_agencia", "des_nome_agencia",
            "cod_cooperativa_agencia", "hash_linha", "timestamp_ingestao",
            F.current_timestamp().alias("timestamp_processamento"),
        )
    )

    # Deduplicação por PK (cooperativa, agência) mantendo a ingestão mais recente
    w = Window.partitionBy("cod_cooperativa", "cod_agencia").orderBy(F.col("timestamp_ingestao").desc())
    validos = validos.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")

    salva_silver_incremental(
        spark, validos, f"{SILVER}.db_entidade_agencia",
        chave_on="tgt.cod_cooperativa = src.cod_cooperativa AND tgt.cod_agencia = src.cod_agencia",
        cond_update="src.timestamp_ingestao > tgt.timestamp_ingestao",
    )
    return validos


# ============================================================
# 2. ASSOCIADO — nome padronizado, faixa de renda por código, quarentena, dedup por PK
# ============================================================

def processa_db_pessoa_associado(spark):
    COLUNAS = ["num_cpf_cnpj", "des_nome_associado", "dat_associacao", "cod_faixa_renda", "des_faixa_renda", "hash_linha"]
    bronze = spark.table(f"{BRONZE}.db_pessoa_associado")

    # Sanitização (regras do notebook Silver_dados)
    df = (
        bronze
        .withColumn("des_nome_associado", limpa_nome(F.col("des_nome_associado")))
        .withColumn(
            "des_faixa_renda",  # deriva do código: corrige mojibake tipo "M?DIA"
            F.when(F.col("cod_faixa_renda") == F.lit(1), F.lit("BAIXA"))
             .when(F.col("cod_faixa_renda") == F.lit(2), F.lit("MÉDIA"))
             .when(F.col("cod_faixa_renda") == F.lit(3), F.lit("MÉDIA ALTA"))
             .when(F.col("cod_faixa_renda").isin(F.lit(4), F.lit(5)), F.lit("ALTA"))
             .otherwise(F.lit(None)),
        )
    )

    # Validação
    df = df.withColumn(
        "motivo_erro",
        F.when(F.col("num_cpf_cnpj").isNull() | (F.trim("num_cpf_cnpj") == ""), "num_cpf_cnpj nulo")
         .when(F.col("des_nome_associado").isNull() | (F.trim("des_nome_associado") == ""), "des_nome_associado vazio")
         .when(F.col("dat_associacao").isNull(), "dat_associacao nula/inválida")
         .when(F.col("cod_faixa_renda").isNull() | ~F.col("cod_faixa_renda").between(1, 5), "cod_faixa_renda fora do domínio 1-5")
         .otherwise(""),
    )

    salvar_quarentena(df, COLUNAS, f"{SILVER}.quarentena_db_pessoa_associado")

    validos = (
        df.filter(F.col("motivo_erro") == "")
        .select(
            "num_cpf_cnpj", "des_nome_associado", "dat_associacao", "cod_faixa_renda", "des_faixa_renda",
            "hash_linha", "timestamp_ingestao",
            F.current_timestamp().alias("timestamp_processamento"),
        )
    )

    # Deduplicação por PK (num_cpf_cnpj) mantendo a ingestão mais recente
    w = Window.partitionBy("num_cpf_cnpj").orderBy(F.col("timestamp_ingestao").desc())
    validos = validos.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")

    salva_silver_incremental(
        spark, validos, f"{SILVER}.db_pessoa_associado",
        chave_on="tgt.num_cpf_cnpj = src.num_cpf_cnpj",
        cond_update="src.timestamp_ingestao > tgt.timestamp_ingestao",
    )
    return validos


# ============================================================
# 3. TRANSACOES — tipagem, modalidade, quarentena, RI, dedup, particionamento
# ============================================================

def processa_db_cartoes_transacoes(spark):
    COLUNAS = [
        "num_cpf_cnpj", "cod_cooperativa", "cod_agencia", "cod_conta", "num_plastico",
        "dat_transacao", "vlr_transacao", "nom_modalidade", "nom_cidade_estabelecimento", "hash_linha",
    ]
    bronze = spark.table(f"{BRONZE}.db_cartoes_transacoes")

    # Tipagem e sanitização
    df = (
        bronze
        .withColumn("dat_transacao_ts", F.to_timestamp("dat_transacao", "dd/MM/yyyy HH:mm:ss"))
        .withColumn("vlr_transacao_dec", F.regexp_replace("vlr_transacao", ",", ".").cast("decimal(18,2)"))
        .withColumn("nom_modalidade_norm", normaliza_modalidade())
        .withColumn("cod_cooperativa_4d", pad_cod_cooperativa())
    )

    # Integridade referencial com as tabelas silver já processadas
    associado_ri = spark.table(f"{SILVER}.db_pessoa_associado").select(F.col("num_cpf_cnpj").alias("_cpf_ri"))
    agencia_ri = spark.table(f"{SILVER}.db_entidade_agencia").select(
        F.col("cod_cooperativa").alias("_coop_ri"), F.col("cod_agencia").alias("_agcod_ri"), F.lit(True).alias("_ag_ri"),
    )
    df = (
        df.join(F.broadcast(associado_ri), df["num_cpf_cnpj"] == associado_ri["_cpf_ri"], "left")
          .join(F.broadcast(agencia_ri),
                (df["cod_cooperativa_4d"] == agencia_ri["_coop_ri"]) & (df["cod_agencia"] == agencia_ri["_agcod_ri"]),
                "left")
    )

    # Validação (inclui violações de RI)
    df = df.withColumn(
        "motivo_erro",
        F.when(F.col("num_cpf_cnpj").isNull() | (F.trim("num_cpf_cnpj") == ""), "num_cpf_cnpj nulo")
         .when(F.col("cod_cooperativa").isNull() | F.col("cod_agencia").isNull(), "cod_cooperativa/cod_agencia nulo")
         .when(F.col("num_plastico").isNull(), "num_plastico nulo")
         .when(F.col("dat_transacao_ts").isNull(), "dat_transacao inválida")
         .when(F.col("vlr_transacao_dec").isNull(), "vlr_transacao inválido")
         .when(F.col("nom_modalidade_norm").isNull(), "nom_modalidade inválida")
         .when(F.col("_cpf_ri").isNull(), "associado não cadastrado (RI)")
         .when(F.col("_ag_ri").isNull(), "agência não cadastrada (RI)")
         .otherwise(""),
    )

    salvar_quarentena(df, COLUNAS, f"{SILVER}.quarentena_db_cartoes_transacoes")

    validos = (
        df.filter(F.col("motivo_erro") == "")
        .select(
            "num_cpf_cnpj",
            F.col("cod_cooperativa_4d").alias("cod_cooperativa"),
            "cod_agencia",
            F.concat_ws("-", F.col("cod_cooperativa_4d"), F.col("cod_agencia")).alias("cod_cooperativa_agencia"),
            F.col("cod_conta").cast("long"),
            F.col("num_plastico").cast("long"),
            F.col("dat_transacao_ts").alias("dat_transacao"),
            F.col("vlr_transacao_dec").alias("vlr_transacao"),
            F.col("nom_modalidade_norm").alias("nom_modalidade"),
            F.trim("nom_cidade_estabelecimento").alias("nom_cidade_estabelecimento"),
            F.date_format(F.col("dat_transacao_ts"), "yyyy-MM").alias("ano_mes"),
            "hash_linha", "timestamp_ingestao",
            F.current_timestamp().alias("timestamp_processamento"),
        )
    )

    # Deduplicação por hash_linha (chave surrogate da linha bronze) mantendo a mais recente
    w = Window.partitionBy("hash_linha").orderBy(F.col("timestamp_ingestao").desc())
    validos = validos.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")

    salva_silver_incremental(
        spark, validos, f"{SILVER}.db_cartoes_transacoes",
        chave_on="tgt.hash_linha = src.hash_linha",
        cond_update="src.timestamp_ingestao > tgt.timestamp_ingestao",
        partition_by="ano_mes",
    )
    return validos


# ============================================================
# PIPELINE SILVER — orquestração (ordem de dependência: dims antes do fato)
# ============================================================

def run_pipeline_silver(spark):
    """Executa o pipeline completo da camada Silver do desafio em ordem de dependência."""
    processa_db_entidade_agencia(spark)
    processa_db_pessoa_associado(spark)
    processa_db_cartoes_transacoes(spark)
    print("Camada Silver concluída.")


def verificar_tabelas_silver(spark):
    """Verifica contagens das tabelas silver e quarentena do desafio."""
    for tabela in [
        "db_entidade_agencia", "db_pessoa_associado", "db_cartoes_transacoes",
        "quarentena_db_entidade_agencia", "quarentena_db_pessoa_associado", "quarentena_db_cartoes_transacoes",
    ]:
        full = f"{SILVER}.{tabela}"
        try:
            print(f"Tabela {full}: {spark.table(full).count()} registros.")
        except Exception as e:
            print(f"Erro ao acessar {full}: {e}")


if __name__ == "__main__":
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.getOrCreate()
    run_pipeline_silver(spark)
    verificar_tabelas_silver(spark)
