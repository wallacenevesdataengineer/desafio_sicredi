from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# ============================================================
# Camada Bronze — Desafio Sicredi (ETL de importação)
#
# Lógica derivada do notebook Bronze_dados:
#   - Lê os CSVs db_cartoes.transacoes, db_entidade.agencia e
#     db_pessoa.associado do volume /Volumes/workspace/default/transacoes
#   - sep=';', header=True, encoding ISO-8859-1 (latin-1), inferSchema
#   - Grava como tabelas Delta no schema bronze
#
# Estrutura/orquestração no padrão do processo_sicredi/src/ingestion/bronze.py
# ============================================================

CATALOG = "workspace"
BRONZE_SCHEMA = f"{CATALOG}.bronze"
VOLUME_PATH = "/Volumes/workspace/default/transacoes/"

# Configuração das tabelas bronze: (tabela, arquivo_csv, data_referencia)
TABELAS_CONFIG = [
    {"tabela": "db_cartoes_transacoes", "arquivo": "db_cartoes.transacoes.csv", "data_referencia": "2026-12-10"},
    {"tabela": "db_entidade_agencia", "arquivo": "db_entidade.agencia.csv", "data_referencia": "2026-12-10"},
    {"tabela": "db_pessoa_associado", "arquivo": "db_pessoa.associado.csv", "data_referencia": "2026-12-10"},
]

# Colunas de código/ID que devem ser convertidas para long (quando existirem)
COLUNAS_ID = ["cod_cooperativa", "cod_agencia", "cod_conta", "cod_faixa_renda", "num_plastico"]


# ============================================================
# Funções auxiliares
# ============================================================

def adiciona_metadados_tecnicos(df, arquivo_origem, data_referencia):
    """
    Adiciona colunas técnicas de rastreabilidade ao DataFrame bronze:
    arquivo_origem, data_referencia, timestamp_ingestao e hash_linha.
    """
    colunas_originais = df.columns  # única chamada de Analyze RPC
    colunas_para_hash = [c for c in colunas_originais if c != "_metadata"]
    return (
        df
        .withColumn("arquivo_origem", F.lit(arquivo_origem))
        .withColumn("data_referencia", F.lit(data_referencia))
        .withColumn("timestamp_ingestao", F.current_timestamp())
        .withColumn("hash_linha", F.sha2(F.concat_ws("|", *colunas_para_hash), 256))
    )


def _cast_ids_to_long(df):
    """Converte colunas de código/ID conhecidas para long usando withColumns (Spark Connect otimizado)."""
    colunas_atuais = set(df.columns)  # única chamada de Analyze RPC
    casts = {col_id: F.col(col_id).cast("long") for col_id in COLUNAS_ID if col_id in colunas_atuais}
    if casts:
        df = df.withColumns(casts)
    return df


# ============================================================
# Função principal de ingestão bronze
# ============================================================

def processa_bronze_generic(spark, raw_data_path, bronze_schema, tabela_nome, arquivo_origem, data_referencia, recreate=False):
    """
    Função genérica para ingestão bronze de qualquer tabela CSV do desafio.

    - Lê o CSV com sep=';', header e encoding ISO-8859-1 (mesmo padrão do notebook Bronze_dados)
    - Converte colunas de código/ID para long
    - Adiciona metadados técnicos (arquivo_origem, data_referencia, timestamp_ingestao, hash_linha)
    - Se recreate=True e a tabela existe: dropa e recria (para mudanças de schema)
    - Se a tabela já existe: faz dedup por hash_linha mantendo o timestamp mais recente
    - Se a tabela não existe: cria com mergeSchema

    Retorna o DataFrame bronze resultante.
    """
    destino = f"{bronze_schema}.{tabela_nome}"

    df_raw = (
        spark.read
        .option("header", True)
        .option("sep", ";")
        .option("encoding", "ISO-8859-1")
        .option("inferSchema", True)
        .csv(raw_data_path)
    )
    df_raw = _cast_ids_to_long(df_raw)
    df_bronze = adiciona_metadados_tecnicos(df_raw, arquivo_origem, data_referencia)

    if recreate and spark.catalog.tableExists(destino):
        spark.sql(f"DROP TABLE IF EXISTS {destino}")
        print(f"Tabela removida para recriação: {destino}")

    if spark.catalog.tableExists(destino):
        # Deduplicação: mantém apenas registros únicos por hash_linha (timestamp mais recente)
        dt = DeltaTable.forName(spark, destino)
        bronze_atual = dt.toDF()

        colunas_atuais = list(bronze_atual.columns)
        colunas_novas = list(df_bronze.columns)
        todas_colunas = list(set(colunas_atuais) | set(colunas_novas))

        bronze_atual_alinhado = bronze_atual.select(
            *[F.col(c) if c in colunas_atuais else F.lit(None).alias(c) for c in todas_colunas]
        )
        bronze_novo_alinhado = df_bronze.select(
            *[F.col(c) if c in colunas_novas else F.lit(None).alias(c) for c in todas_colunas]
        )
        union_df = bronze_atual_alinhado.unionByName(bronze_novo_alinhado)

        w = Window.partitionBy("hash_linha").orderBy(F.col("timestamp_ingestao").desc())
        bronze_dedup = (
            union_df
            .withColumn("rn", F.row_number().over(w))
            .filter("rn = 1")
            .drop("rn")
        )
        bronze_dedup.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(destino)
        count_dedup = bronze_dedup.count()
        print(f"Reprocessamento (dedup): {arquivo_origem} -> {destino} ({count_dedup} unicos)")
        return bronze_dedup
    else:
        df_bronze.write.format("delta").mode("overwrite").option("mergeSchema", "true").saveAsTable(destino)
        count_ini = df_bronze.count()
        print(f"Carga inicial: {arquivo_origem} -> {destino} ({count_ini} registros)")
        return df_bronze


# ============================================================
# Orquestração do pipeline Bronze
# ============================================================

def run_pipeline_bronze(spark, recreate=False):
    """
    Executa o pipeline completo da camada Bronze para todas as tabelas do desafio.
    Use recreate=True quando houver mudança de schema (ex: tipos de colunas alterados).
    """
    for cfg in TABELAS_CONFIG:
        caminho = f"{VOLUME_PATH}{cfg['arquivo']}"
        processa_bronze_generic(
            spark,
            caminho,
            BRONZE_SCHEMA,
            cfg["tabela"],
            cfg["arquivo"],
            cfg["data_referencia"],
            recreate=recreate
        )
    print("Camada Bronze concluida.")


# ============================================================
# Funções de verificação
# ============================================================

def verificar_arquivos_csv(spark):
    """Verifica o conteúdo dos CSVs no volume, exibindo os primeiros registros e total de linhas."""
    for cfg in TABELAS_CONFIG:
        caminho = f"{VOLUME_PATH}{cfg['arquivo']}"
        df = (
            spark.read
            .option("header", True)
            .option("sep", ";")
            .option("encoding", "ISO-8859-1")
            .csv(caminho)
        )
        total = df.count()
        print(f"\nArquivo: {cfg['arquivo']} — {total} linhas")
        df.show(5, truncate=False)


def verificar_tabelas_bronze(spark):
    """Verifica se as tabelas bronze existem e exibe a contagem de registros."""
    for cfg in TABELAS_CONFIG:
        tabela = f"{BRONZE_SCHEMA}.{cfg['tabela']}"
        try:
            cnt = spark.table(tabela).count()
            print(f"Tabela {tabela}: {cnt} registros.")
        except Exception as e:
            print(f"Erro ao acessar {tabela}: {e}")


# ============================================================
# Execução standalone
# ============================================================

if __name__ == "__main__":
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.getOrCreate()
    run_pipeline_bronze(spark, recreate=False)
    verificar_tabelas_bronze(spark)
