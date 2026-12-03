from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import Window

CAMINHO_INFODENGUE = "dados_dengue/infodengue/municipio=*"
CAMINHO_SAIDA = "dados_dengue/dw/dimensoes/dim_semana"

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
        .appName("CriacaoDimSemana")
        .master(f"local[{NUCLEOS_SPARK}]")
        .config("spark.driver.memory", MEMORIA_SPARK)
        .config("spark.default.parallelism", "2")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark

def carregar_infodengue(spark):
    """
    Carrega os arquivos Parquet do InfoDengue referentes aos anos
    disponíveis no diretório de ingestão.
    Args:
        spark(SparkSession): Sessão Spark utilizada na leitura.

    Returns:
        DataFrame: Registros de dados do InfoDengue.
    """
    infodengue = (
        spark.read
        .option("mergeSchema", "true")
        .parquet(CAMINHO_INFODENGUE)
    )
    return infodengue

def identificar_semanas(infodengue):
    """
    Recebe os dados brutos do infodengue e identifica todas as
    semanas presentes nos dados.

    Args:
        infodengue (DataFrame): conjunto de dados brutos do InfoDengue.
    Returns
    """
    epoch_milissegundos = F.expr(
        "try_cast(trim(data_ini_SE) AS BIGINT)"
    )

    data_inicio = F.to_date(
        F.from_unixtime(epoch_milissegundos / 1000)
    )

    semanas = (
        infodengue
        .select(
            F.expr(
                "try_cast(trim(SE) AS INT)"
            ).alias("Semana_SE"),

            data_inicio.alias("Data_Inicio")
        )
        .filter(
            F.col("Semana_SE").isNotNull() & F.col("Data_Inicio").isNotNull()
        )
        .groupBy("Semana_SE")
        .agg(
            F.min("Data_Inicio").alias("Data_Inicio"),
            F.max("Data_Inicio").alias("Data_Inicio_Max"),
            F.countDistinct("Data_Inicio").alias("Qtd_Datas")
        )
    )
    inconsistencias = (
        semanas
        .filter(F.col("Qtd_Datas") > 1)
        .count()
    )

    if inconsistencias > 0:
        raise ValueError(
            f"Foram encontradas {inconsistencias} semanas com datas de início divergentes."
        )

    semanas = semanas.select(
        "Semana_SE",
        "Data_Inicio"
    )

    print(f"Semanas identificadas: {semanas.count()}")

    return semanas

def construir_dim_semana(semanas):

    dim_semana = (
        semanas

        .withColumn(
            "Semana_ID",
            F.row_number().over(
                Window.orderBy("Semana_SE")
            ).cast("integer")
        )

        .withColumn(
            "Numero_Semana",
            F.pmod(F.col("Semana_SE"), 100).cast("integer")
        )

        .withColumn(
            "Ano_Epidemiologico",
            F.floor(F.col("Semana_SE") / 100).cast("integer")
        )

        .withColumn(
            "Data_Fim",
            F.date_add("Data_Inicio", 6)
        )

        .withColumn(
            "Mes",
            F.month("Data_Inicio")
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
            F.quarter("Data_Inicio")
        )

        .withColumn(
            "Semestre",
            F.when(F.col("Mes") <= 6, 1).otherwise(2)
        )

        .withColumn(
            "Ano_Civil",
            F.year("Data_Inicio")
        )
        .select(
            "Semana_ID",
            "Semana_SE",
            "Numero_Semana",
            "Ano_Epidemiologico",
            "Data_Inicio",
            "Data_Fim",
            "Mes",
            "Mes_Escrito",
            "Bimestre",
            "Trimestre",
            "Semestre",
            "Ano_Civil"
        )
    )
    return dim_semana

def salvar_dim_semana(dim_semana):
    (
        dim_semana
        .write
        .mode("overwrite")
        .parquet(CAMINHO_SAIDA)
    )
    print("Dim_Semana salva com sucesso.")

def validar_dim_semana(spark):
    dim_semana = spark.read.parquet(CAMINHO_SAIDA)

    print ("\nDIM SEMANA")

    print(f"\nQuantidad de semanas: {dim_semana.count():,}")

    print ("\nPrimeiras semanas:")

    (
        dim_semana
        .orderBy("Semana_SE")
        .show(10, truncate=False)
    )

    print("\nÚltimas semanas:")

    (
        dim_semana
        .orderBy(F.col("Semana_SE").desc())
        .show(10, truncate=False)
    )
    return dim_semana

def criar_dim_semana():
    spark = criar_spark()

    spark.conf.set(
        "spark.sql.session.timeZone",
        "UTC"
    )

    try:
        infodengue = carregar_infodengue(spark)
        semanas = identificar_semanas(infodengue)
        dim_semana = construir_dim_semana(semanas)
        print("Gravando Dim_Semana")
        salvar_dim_semana(dim_semana)
        validar_dim_semana(spark)

        print("\nProcesso de criação da Dim_Semana conluído.")

    finally:
        spark.stop()

if __name__ == "__main__":
    criar_dim_semana()