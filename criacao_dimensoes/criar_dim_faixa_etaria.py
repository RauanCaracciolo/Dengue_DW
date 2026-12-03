from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, StringType

CAMINHO_SAIDA = "dados_dengue/dw/dimensoes/dim_faixa_etaria"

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
        .appName("CriacaoDimFaixaEtaria")
        .master(f"local[{NUCLEOS_SPARK}]")
        .config("spark.driver.memory", MEMORIA_SPARK)
        .config("spark.default.parallelism", "2")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark


def construir_dim_faixa_etaria(spark):
    """
        Gera internamente a dimensão Faixa_Etaria utilizando as faixas definidas:
        1. 0-9.
        2. 10-19.
        3. 20-29.
        4. 30-39.
        5. 40-49.
        6. 50-59.
        7. 60-69.
        8. 70-79.
        9. 80+.
        Args:
            spark (SparkSession): Sessão Spark para a escrita dos dados.

        Returns:
            DataFrame que contém a dimensão Faixa_Etaria
        """
    esquema = StructType([
        StructField("Faixa_Etaria_ID", IntegerType(), False),
        StructField("Faixa_Etaria", StringType(), False),
        StructField("Idade_Minima", IntegerType(), False),
        StructField("Idade_Maxima", IntegerType(), False)
    ])

    faixas = [
        (1, "0-9", 0, 9),
        (2, "10-19", 10, 19),
        (3, "20-29", 20, 29),
        (4, "30-39", 30, 39),
        (5, "40-49", 40, 49),
        (6, "50-59", 50, 59),
        (7, "60-69", 60, 69),
        (8, "70-79", 70, 79),
        (9, "80+", 80, 999),
        (10, "Ausente", -1, -1)
    ]

    return spark.createDataFrame(faixas, schema=esquema)


def salvar_dim_faixa_etaria(dim_faixa):
    """
    Recebe o DataFrame da dimensão e guarda localmente.

    Args:
          dim_faixa (DataFrame): Dimensão que vai ser guardada localmente.
    """
    (
        dim_faixa
        .write
        .mode("overwrite")
        .parquet(CAMINHO_SAIDA)
    )

    print("Dim_Faixa_Etaria salva com sucesso")


def validar_dim_faixa_etaria(dim_faixa):
    """
    Receba a dimensão e valida os dados contidos nela usando vários parâmetros:
    1. Número total de entradas.
    2. Número total de nulos.
    3. Número total de duplicadas.
    4. Quantidades de nulos em cada atributo.
    5. Limites inválidos

    Args:
        dim_faixa (DataFrame): DataFrame contendo a dimensão Faixa_Etaria.
    """
    resultado = dim_faixa.agg(
        F.count("*").alias("Total"),
        F.countDistinct("Faixa_Etaria_ID").alias("IDs_Distintos"),
        F.countDistinct("Faixa_Etaria").alias("Faixas_Distintas"),
        F.sum(F.when(F.col("Faixa_Etaria_ID").isNull(), 1).otherwise(0)).alias("IDs_Nulos"),
        F.sum(
            F.when(
                F.col("Faixa_Etaria").isNull() |
                F.col("Idade_Minima").isNull() |
                F.col("Idade_Maxima").isNull(), 1
            ).otherwise(0)
        ).alias("Atributos_Nulos"),
        F.sum(
            F.when(F.col("Idade_Minima") > F.col("Idade_Maxima"), 1).otherwise(0)
        ).alias("Limites_Invalidos")
    ).first()

    total = resultado["Total"]
    ids_nulos = resultado["IDs_Nulos"]
    ids_duplicados = total - resultado["IDs_Distintos"]
    faixas_duplicadas = total - resultado["Faixas_Distintas"]
    atributos_nulos = resultado["Atributos_Nulos"]
    limites_invalidos = resultado["Limites_Invalidos"]

    print("\nDIM FAIXA ETARIA")
    print(f"Quantidade de faixas: {total:,}")
    print(f"IDs nulos: {ids_nulos:,}")
    print(f"IDs duplicados: {ids_duplicados:,}")
    print(f"Faixas duplicadas: {faixas_duplicadas:,}")
    print(f"Registros com atributos nulos: {atributos_nulos:,}")
    print(f"Limites inválidos: {limites_invalidos:,}")

    print("\nFaixas etárias:")
    dim_faixa.orderBy("Faixa_Etaria_ID").show(20, truncate=False)

    if (
        total != 10 or
        ids_nulos > 0 or
        ids_duplicados > 0 or
        faixas_duplicadas > 0 or
        atributos_nulos > 0 or
        limites_invalidos > 0
    ):
        raise ValueError("Falha na validação da Dim_Faixa_Etaria.")

    print("Validação concluída com sucesso.")


def criar_dim_faixa_etaria():

    spark = criar_spark()

    try:

        dim_faixa = construir_dim_faixa_etaria(spark)

        salvar_dim_faixa_etaria(dim_faixa)

        validar_dim_faixa_etaria(dim_faixa)

        print("\nProcesso de criação da Dim_Faixa_Etaria concluído.")

    finally:
        spark.stop()


if __name__ == "__main__":
    criar_dim_faixa_etaria()