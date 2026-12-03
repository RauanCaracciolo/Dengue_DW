
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import Window

CAMINHO_SINAN = "dados_dengue/sinan/ano=*"
CAMINHO_SAIDA = "dados_dengue/dw/dimensoes/dim_tempo"

CAMINHO_DIM_SEMANA = "dados_dengue/dw/dimensoes/dim_semana"

MEMORIA_SPARK = "10g"
NUCLEOS_SPARK = 6


def criar_spark():
    """
    Inicializa a sessão Spark com as configurações de execução
    definidas para o processamento local do projeto.

    Returns:
        SparkSession: Sessão Spark configurada para executar as
        operações de processamento distribuído.
    """
    spark = (
        SparkSession.builder
        .appName("CriacaoDimTempo")
        .master(f"local[{NUCLEOS_SPARK}]")
        .config("spark.driver.memory", MEMORIA_SPARK)
        .config("spark.default.parallelism", "2")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def carregar_sinan(spark):
    print("Carregando dados do SINAN")

    return spark.read.parquet(CAMINHO_SINAN)


def carregar_dim_semana(spark):
    print("Carregando Dim_Semana")

    return spark.read.parquet(CAMINHO_DIM_SEMANA)


def identificar_periodo(sinan):

    data_original = F.trim(
        F.col("DT_NOTIFIC").cast("string")
    )

    data_convertida = F.coalesce(
        F.try_to_timestamp(
            data_original,
            F.lit("yyyyMMdd")
        ),
        F.try_to_timestamp(
            data_original,
            F.lit("yyyy-MM-dd")
        ),
        F.try_to_timestamp(
            data_original,
            F.lit("dd/MM/yyyy")
        )
    ).cast("date")

    datas = sinan.select(
        data_convertida.alias("data_notificacao")
    )

    periodo = (
        datas
        .agg(
            F.min("data_notificacao").alias("data_inicial"),
            F.max("data_notificacao").alias("data_final")
        )
        .first()
    )

    data_inicial = periodo["data_inicial"]
    data_final = periodo["data_final"]

    if data_inicial is None or data_final is None:
        raise ValueError(
            "Não foram encontradas datas válidas em DT_NOTIFIC."
        )

    print(f"Data inicial: {data_inicial}")
    print(f"Data final:   {data_final}")

    return data_inicial, data_final


def gerar_calendario(spark, data_inicial, data_final):

    calendario = spark.sql(
        f"""
        SELECT explode(
            sequence(
                DATE('{data_inicial}'),
                DATE('{data_final}'),
                INTERVAL 1 DAY
            )
        ) AS Data_Completa
        """
    )

    return calendario


def construir_dim_tempo(calendario, dim_semana):

    dim_tempo = (
        calendario
        .withColumn(
            "Tempo_ID",
            F.row_number().over(
                Window.orderBy("Data_Completa")
            )
        )
        .withColumn(
            "Dia",
            F.dayofmonth("Data_Completa")
        )
        .withColumn(
            "Dia_Semana",
            F.when(F.dayofweek("Data_Completa") == 1, "domingo")
            .when(F.dayofweek("Data_Completa") == 2, "segunda")
            .when(F.dayofweek("Data_Completa") == 3, "terça")
            .when(F.dayofweek("Data_Completa") == 4, "quarta")
            .when(F.dayofweek("Data_Completa") == 5, "quinta")
            .when(F.dayofweek("Data_Completa") == 6, "sexta")
            .when(F.dayofweek("Data_Completa") == 7, "sábado")
        )
        .withColumn(
            "Mes",
            F.month("Data_Completa")
        )
        .withColumn(
            "Mes_Escrito",
            F.when(F.col("Mes") == 1, "Janeiro")
            .when(F.col("Mes") == 2, "Fevereiro")
            .when(F.col("Mes") == 3, "Março")
            .when(F.col("Mes") == 4, "Abril")
            .when(F.col("Mes") == 5, "Maio")
            .when(F.col("Mes") == 6, "Junho")
            .when(F.col("Mes") == 7, "Julho")
            .when(F.col("Mes") == 8, "Agosto")
            .when(F.col("Mes") == 9, "Setembro")
            .when(F.col("Mes") == 10, "Outubro")
            .when(F.col("Mes") == 11, "Novembro")
            .when(F.col("Mes") == 12, "Dezembro")
        )
        .withColumn(
            "Bimestre",
            F.ceil(F.col("Mes") / 2).cast("integer")
        )
        .withColumn(
            "Trimestre",
            F.quarter("Data_Completa")
        )
        .withColumn(
            "Semestre",
            F.when(F.col("Mes") <= 6, 1).otherwise(2)
        )
        .withColumn(
            "Ano_Civil",
            F.year("Data_Completa")
        )
    )
    dim_tempo = (
        dim_tempo
        .join(
            F.broadcast(
                dim_semana.select(
                    "Semana_ID",
                    "Data_Inicio",
                    "Data_Fim"
                )
            ),
            (
                (F.col("Data_Completa") >= F.col("Data_Inicio")) &
                (F.col("Data_Completa") <= F.col("Data_Fim"))
            ),
            "left"
        )
        .drop("Data_Inicio", "Data_Fim")
        .select(
            "Tempo_ID",
            "Data_Completa",
            "Dia",
            "Dia_Semana",
            "Mes",
            "Mes_Escrito",
            "Bimestre",
            "Trimestre",
            "Semestre",
            "Ano_Civil",
            "Semana_ID"
        )
    )

    # Verifica se todas as datas receberam uma chave estrangeira.
    sem_semana = dim_tempo.filter(
        F.col("Semana_ID").isNull()
    ).count()

    if sem_semana > 0:
        raise ValueError(
            f"{sem_semana} datas não receberam Semana_ID."
        )

    return dim_tempo


def salvar_dim_tempo(dim_tempo):
    print("Gravando Dim_Tempo")

    (
        dim_tempo
        .write
        .mode("overwrite")
        .parquet(CAMINHO_SAIDA)
    )

    print("Dim_Tempo salva com sucesso.")


def validar_dim_tempo(spark):

    dim_tempo = spark.read.parquet(CAMINHO_SAIDA)

    quantidade = dim_tempo.count()

    sem_semana = dim_tempo.filter(
        F.col("Semana_ID").isNull()
    ).count()

    print("DIM TEMPO")
    print(f"\nQuantidade de datas: {quantidade:,}")
    print(f"Datas sem Semana_ID: {sem_semana}")

    print("\nPrimeiras datas:")

    dim_tempo.orderBy(
        "Data_Completa"
    ).show(10, truncate=False)

    print("\nUltimas datas:")

    dim_tempo.orderBy(
        F.col("Data_Completa").desc()
    ).show(10, truncate=False)

    return dim_tempo


def criar_dim_tempo():

    spark = criar_spark()

    try:

        sinan = carregar_sinan(spark)

        dim_semana = carregar_dim_semana(spark)

        data_inicial, data_final = identificar_periodo(sinan)

        calendario = gerar_calendario(
            spark,
            data_inicial,
            data_final
        )

        dim_tempo = construir_dim_tempo(
            calendario,
            dim_semana
        )

        salvar_dim_tempo(dim_tempo)

        validar_dim_tempo(spark)

        print("\nProcesso de criação da Dim_Tempo concluído.")

    finally:
        spark.stop()


if __name__ == "__main__":
    criar_dim_tempo()
