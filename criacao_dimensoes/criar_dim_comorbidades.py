from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, IntegerType

CAMINHO_SAIDA = "dados_dengue/dw/dimensoes/dim_comorbidades"

MEMORIA_SPARK = "10g"
NUCLEOS_SPARK = 6


def criar_spark():
    spark = (
        SparkSession.builder
        .appName("CriacaoDimComorbidades")
        .master(f"local[{NUCLEOS_SPARK}]")
        .config("spark.driver.memory", MEMORIA_SPARK)
        .config("spark.default.parallelism", "2")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark

def construir_dim_comorbidades(spark):

    esquema = StructType([
        StructField("Comorbidades_ID", IntegerType(), False),
        StructField("Diabetes", IntegerType(), False),
        StructField("Doenca_Hematologica", IntegerType(), False),
        StructField("Hepatopatia", IntegerType(), False),
        StructField("Doenca_Renal", IntegerType(), False),
        StructField("Hipertensao", IntegerType(), False),
        StructField("Doenca_Acido_Peptica", IntegerType(), False),
        StructField("Doenca_Auto_Imune", IntegerType(), False)
    ])

    combinacoes = [
        (i + 1,
         (i >> 6) & 1,
         (i >> 5) & 1,
         (i>> 4) & 1,
         (i >> 3) & 1,
         (i >> 2) & 1,
         (i >> 1) & 1,
         i & 1)
        for i in range (128)
    ]

    return spark.createDataFrame(combinacoes, schema=esquema)

def salvar_dim_comorbidades(dim_comorbidades):
    (
        dim_comorbidades
        .write
        .mode("overwrite")
        .parquet(CAMINHO_SAIDA)
    )
    print("DimComorbidades salva com sucesso")

def validar_dim_comorbidades(dim_comorbidades):

    colunas_binarias = [
        "Diabetes",
        "Doenca_Hematologica",
        "Hepatopatia",
        "Doenca_Renal",
        "Hipertensao",
        "Doenca_Acido_Peptica",
        "Doenca_Auto_Imune"
    ]

    resultado = dim_comorbidades.agg(
        F.count("*").alias("Total"),
        F.countDistinct("Comorbidades_ID").alias("IDs_Distintos"),
        F.sum(
            F.when(F.col("Comorbidades_ID").isNull(), 1).otherwise(0)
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
    ids_duplicados = total - resultado ["IDs_Distintos"]
    ids_nulos = resultado["IDs_Nulos"]
    valores_invalidos = sum(
        resultado[f"{coluna}_Invalidos"]
        for coluna in colunas_binarias
    )
    print("\nDIM COMORBIDADES")
    print(f"Quantidade de combinações: {total:,}")
    print(f"IDs nulos: {ids_nulos:,}")
    print(f"IDs duplicados: {ids_duplicados:,}")
    print(f"Valores binários inválidos: {valores_invalidos:,}")

    print("\nCombinações:")
    dim_comorbidades.orderBy("Comorbidades_ID").show(
        20,
        truncate=False
    )

    if (
        total != 128 or
        ids_nulos > 0 or
        ids_duplicados > 0 or
        valores_invalidos > 0
    ):
        raise ValueError("Falha na validação da Dim_Comorbidades.")

    print("Validação concluída com sucesso.")


def criar_dim_comorbidades():

    spark = criar_spark()

    try:

        dim_comorbidades = construir_dim_comorbidades(spark)

        salvar_dim_comorbidades(dim_comorbidades)

        validar_dim_comorbidades(dim_comorbidades)

        print("\nProcesso de criação da Dim_Comorbidades concluído.")

    finally:
        spark.stop()


if __name__ == "__main__":
    criar_dim_comorbidades()


