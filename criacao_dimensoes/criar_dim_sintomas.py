from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, IntegerType

CAMINHO_SAIDA = "dados_dengue/dw/dimensoes/dim_sintomas"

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
        .appName("CriacaoDimSintomas")
        .master(f"local[{NUCLEOS_SPARK}]")
        .config("spark.driver.memory", MEMORIA_SPARK)
        .config("spark.default.parallelism", "2")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark

def construir_dim_sintomas(spark):
    esquema = StructType([
        StructField("Sintomas_ID", IntegerType(), False),
        StructField("Febre", IntegerType(), False),
        StructField("Mialgia", IntegerType(), False),
        StructField("Cefaleia", IntegerType(), False),
        StructField("Exantema", IntegerType(), False),
        StructField("Vomito", IntegerType(), False),
        StructField("Nausea", IntegerType(), False),
        StructField("Dor_Costas", IntegerType(), False),
        StructField("Conjuntivite", IntegerType(), False),
        StructField("Artrite", IntegerType(), False),
        StructField("Artralgia", IntegerType(), False),
        StructField("Petequias", IntegerType(), False),
        StructField("Leucopenia", IntegerType(), False),
        StructField("Laco", IntegerType(), False),
        StructField("Dor_Retroorbital", IntegerType(),False)
    ])

    combinacoes = [
        (i + 1, *[
            (i >> (13 - j)) & 1
            for j in range(14)
        ])
        for i in range(16384)
    ]

    return spark.createDataFrame(combinacoes, schema=esquema)

def salvar_dim_sintomsa(dim_sintomas):
    (
        dim_sintomas
        .write
        .mode("overwrite")
        .parquet(CAMINHO_SAIDA)
    )

    print("Dim_Sintomas salva com sucesso")

def validar_dim_sintomas(dim_sintomas):

    colunas_binarias = [
        "Febre",
        "Mialgia",
        "Cefaleia",
        "Exantema",
        "Vomito",
        "Nausea",
        "Dor_Costas",
        "Conjuntivite",
        "Artrite",
        "Artralgia",
        "Petequias",
        "Leucopenia",
        "Laco",
        "Dor_Retroorbital"
    ]

    resultado = dim_sintomas.agg(
        F.count("*").alias("Total"),
        F.countDistinct("Sintomas_ID").alias("IDs_Distintos"),
        F.sum(
            F.when(F.col("Sintomas_ID").isNull(), 1).otherwise(0)
        ).alias("IDs_Nulos"),
        *[
            F.sum(
                F.when(
                    F.col(coluna).isNull() |
                    ~F.col(coluna).isin(0,1),
                    1
                ).otherwise(0)
            ).alias(f"{coluna}_Invalidos")
            for coluna in colunas_binarias
        ]
    ).first()

    total = resultado["Total"]
    ids_duplicados = total - resultado["IDs_Distintos"]
    ids_nulos = resultado["IDs_Nulos"]

    valores_invalidos = sum(
        resultado[f"{coluna}_Invalidos"]
        for coluna in colunas_binarias
    )

    print("\nDIM SINTOMAS")
    print(f"Quantidade de combinações : {total:,}")
    print(f"IDs duplicados: {ids_duplicados:,}")
    print(f"Valores binários inválidos: {valores_invalidos:,}")

    print("\nCombinações:")
    dim_sintomas.orderBy("Sintomas_ID").show(
        20,
        truncate = False
    )
    if (
        total != 16384 or
        ids_nulos > 0 or
        ids_duplicados > 0 or
        valores_invalidos > 0
    ):
        raise ValueError("Falha na validação da Dim_Sintomas.")
    print("Validação concluída com sucesso.")

def criar_dim_sintomas():
    spark = criar_spark()

    try:
        dim_sintomas = construir_dim_sintomas(spark)
        salvar_dim_sintomsa(dim_sintomas)
        validar_dim_sintomas(dim_sintomas)
        print("\nProcesso de criação da Dim_Sintomas concluído.")

    finally:
        spark.stop()

if __name__ == "__main__":
    criar_dim_sintomas()