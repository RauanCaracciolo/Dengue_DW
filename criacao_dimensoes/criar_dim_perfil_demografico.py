
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import Window

CAMINHO_SINAN = "dados_dengue/sinan/ano=*"
CAMINHO_SAIDA = "dados_dengue/dw/dimensoes/dim_perfil_demografico"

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
        .appName("CriacaoDimPerfilDemografico")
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
    """
    Carrega os arquivos Parquet do SINAN referentes aos anos
    disponíveis no diretório de ingestão.
    Args:
        spark(SparkSession): Sessão Spark utilizada na leitura.

    Returns:
        DataFrame: Registros epidemiológicos provenientes do Sinan,
        com os esquemas dos arquivos consolidados.
    """
    return (
        spark.read
        .option("mergedSchema", "true")
        .parquet(CAMINHO_SINAN)
    )

def identificar_perfis(sinan):
    """
    Usando os dados do Sinan, identifica todas as combinações
    distintas de sexo, raça/cor e escolaridade.

    Args:
        sinan (DataFrame): DataFrame contendo os dados ingeridos do Sinan.

    Returns:
        perfis(DataFrame): DataFrame contendo todos os perfis(combinação de sexo, raça/cor e escolaridade) distindos encontrados.
    """
    perfis = (
        sinan
        .select(
            F.trim(F.col("CS_SEXO").cast("string")).alias("Sexo_Codigo"),
            F.trim(F.col("CS_RACA").cast("string")).alias("Raca_Codigo"),
            F.trim(F.col("CS_ESCOL_N").cast("string")).alias("Escolaridade_Codigo")
        )
        .distinct()
    )
    return perfis

def construir_dim_perfil_demografico(perfis):
    """
    Constroi a dimensão de Perfil_Demografico utilizando
    os diferentes perfis demograficos.

    Args:
        perfis (DataFrame): DataFrame contendo os diferentes perfis
        identificados.

    Returns:
        dim_perfil (DataFrame): DataFrame que representa a dimensão Perfil_Demografico.
    """
    perfis = (
        perfis
        .withColumn(
            "Sexo_Codigo",
            F.regexp_replace("Sexo_Codigo", r"\.0$", "")
        )
        .withColumn(
            "Raca_Codigo",
            F.regexp_replace("Raca_Codigo", r"\.0$", "")
        )
        .withColumn(
            "Escolaridade_Codigo",
            F.regexp_replace("Escolaridade_Codigo", r"\.0$", "")
        )
    )
    perfis = perfis.withColumn(
        "Sexo",
        F.when(F.col("Sexo_Codigo") == "M", "Masculino")
        .when(F.col("Sexo_Codigo") == "F", "Feminino")
        .otherwise("Ausente")
    )
    perfis = perfis.withColumn(
        "Raca_Cor",
        F.when(F.col("Raca_Codigo") == "1", "Branca")
        .when(F.col("Raca_Codigo") == "2", "Preta")
        .when(F.col("Raca_Codigo") == "3", "Amarela")
        .when(F.col("Raca_Codigo") == "4", "Parda")
        .when(F.col("Raca_Codigo") == "5", "Indígena")
        .otherwise("Ausente")
    )
    perfis = perfis.withColumn(
        "Escolaridade",
        F.when(F.col("Escolaridade_Codigo") == "0", "Analfabeto")
        .when(F.col("Escolaridade_Codigo").isin("1", "2", "3"), "Ensino Fundamental Incompleto")
        .when(F.col("Escolaridade_Codigo") == "4", "Ensino Fundamental Completo")
        .when(F.col("Escolaridade_Codigo") == "5", "Ensino Médio Incompleto")
        .when(F.col("Escolaridade_Codigo") == "6", "Ensino Médio Completo")
        .when(F.col("Escolaridade_Codigo") == "7", "Ensino Superior Incompleto")
        .when(F.col("Escolaridade_Codigo") == "8", "Ensino Superior Completo")
        .when(F.col("Escolaridade_Codigo") == "10", "Não se aplica")
        .otherwise("Ausente")
    )

    perfis = (
        perfis.select("Sexo", "Raca_Cor", "Escolaridade").distinct()
    )

    janela = Window.orderBy(
        "Sexo",
        "Raca_Cor",
        "Escolaridade"
    )

    dim_perfil = (
        perfis
        .withColumn(
            "Perfil_Demografico_ID",
            F.row_number().over(janela)
        )
        .select(
            "Perfil_Demografico_ID",
            "Sexo",
            "Raca_Cor",
            "Escolaridade"
        )
    )
    return dim_perfil

def salvar_dim_perfil_demografico(dim_perfil):
    """
    Recebe o DataFrame da dimensão e guarda localmente.

    Args:
        dim_perfil (DataFrame): Dimensão que vai ser guardada localmente.
    """
    (
        dim_perfil
        .write
        .mode("overwrite")
        .parquet(CAMINHO_SAIDA)
    )
    print("Dim_Perfil_Demografico salvo com sucesso.")

def validar_dim_perfil_demografico(dim_perfil):
    """
    Receba a dimensão e valida os dados contidos nela usando vários parâmetros:
    1. Número total de entradas.
    2. Número total de nulos.
    3. Número total de duplicadas.
    4. Quantidades de nulos em cada atributo.

    Args:
        dim_perfil (DataFrame): DataFrame contendo a dimensão Perfil_Demografico.
    """

    total = dim_perfil.count()

    ids_nulos = dim_perfil.filter(
        F.col("Perfil_Demografico_ID").isNull()
    ).count()

    ids_duplicados = (
        dim_perfil
        .groupBy("Perfil_Demografico_ID")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    atributos_nulos = (
        dim_perfil
        .filter(
            F.col("Sexo").isNull() |
            F.col("Raca_Cor").isNull() |
            F.col("Escolaridade").isNull()
        )
        .count()
    )
    print("\nDIM PERFIL DEMOGRAFICO")
    print(f"Quantidade de perfis: {total:,}")
    print(f"IDs nulos: {ids_nulos:,}")
    print(f"IDs duplicados: {ids_duplicados:,}")
    print(f"Registros com atributos nulos: {atributos_nulos:,}")

    print("\nDistribuição por sexo:")
    dim_perfil.groupBy("Sexo").count().show()

    print("\nDistribuição por raça/cor:")
    dim_perfil.groupBy("Raca_Cor").count().show()

    print("\nDistribuição por escolaridade:")
    dim_perfil.groupBy("Escolaridade").count().show()

    print("\nPrimeiros perfis:")
    dim_perfil.orderBy("Perfil_Demografico_ID").show(10, truncate=False)

    if ids_nulos > 0 or ids_duplicados > 0 or atributos_nulos > 0:
        raise ValueError("Falha na validação da Dim_Perfil_Demografico.")


    print("Validação concluída com sucesso.")


def criar_dim_perfil_demografico():
    spark = criar_spark()

    try:
        sinan = carregar_sinan(spark)
        perfis = identificar_perfis(sinan)
        dim_perfil = construir_dim_perfil_demografico(perfis)
        salvar_dim_perfil_demografico(dim_perfil)
        validar_dim_perfil_demografico(dim_perfil)

        print("\nProcesso de crião de Dim_Perfil_Demografico concluido")

    finally:
        spark.stop()

if __name__ == "__main__":
    criar_dim_perfil_demografico()