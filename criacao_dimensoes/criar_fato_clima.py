
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import DecimalType
from pyspark.storagelevel import StorageLevel
import os


MEMORIA_SPARK = "5g"
NUCLEOS_SPARK = 4
PARTICOES_SPARK = 12

CAMINHO_INFODENGUE = "../dados_dengue/infodengue/municipio=*"
CAMINHO_DIMENSOES = "../dados_dengue/dw/dimensoes"
CAMINHO_FATOS = "../dados_dengue/dw/fatos"
CAMINHO_TEMP = "/home/rauan/PycharmProjects/Dengue/spark_temp"

CAMINHO_DIM_SEMANA = f"{CAMINHO_DIMENSOES}/dim_semana"
CAMINHO_DIM_LOCAL = f"{CAMINHO_DIMENSOES}/dim_local"
CAMINHO_FATO_CLIMA = f"{CAMINHO_FATOS}/fato_clima"

VARIAVEIS_CLIMATICAS = [
    "Temp_Minima",
    "Temp_Media",
    "Temp_Maxima",
    "Umidade_Minima",
    "Umidade_Media",
    "Umidade_Maxima"
]


def criar_spark():
    os.makedirs(CAMINHO_TEMP, exist_ok=True)
    os.makedirs(CAMINHO_FATOS, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("CriacaoFatoClima")
        .master(f"local[{NUCLEOS_SPARK}]")
        .config("spark.driver.memory", MEMORIA_SPARK)
        .config("spark.default.parallelism", NUCLEOS_SPARK)
        .config("spark.sql.shuffle.partitions", PARTICOES_SPARK)
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.files.maxPartitionBytes", "64m")
        .config("spark.memory.fraction", "0.4")
        .config("spark.memory.storageFraction", "0.2")
        .config("spark.local.dir", CAMINHO_TEMP)
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark



def carregar_dimensoes(spark):
    dim_semana = (
        spark.read.parquet(CAMINHO_DIM_SEMANA)
        .select(
            "Semana_ID",
            F.col("Semana_SE").cast("string").alias("Semana_SE"),
            F.substring(
                F.col("Semana_SE").cast("string"),
                -2,
                2
            ).cast("int").alias("Semana_Numero")
        )
    )

    dim_local = (
        spark.read.parquet(CAMINHO_DIM_LOCAL)
        .select(
            "Local_ID",
            F.col("Codigo_Municipio_IBGE").cast("string").alias("Codigo_Municipio_IBGE"),
            "UF_Sigla",
            "Regiao_Sigla"
        )
    )

    return dim_semana, dim_local


def carregar_infodengue(spark):
    infodengue = (
        spark.read
        .option("mergeSchema", "true")
        .parquet(CAMINHO_INFODENGUE)
        .filter(F.col("Localidade_id").cast("int") == 0)
        .select(
            F.regexp_replace(
                F.col("geocode").cast("string"),
                r"\.0$",
                ""
            ).alias("Codigo_Municipio_IBGE"),

            F.regexp_replace(
                F.col("SE").cast("string"),
                r"\.0$",
                ""
            ).alias("Semana_SE"),

            F.expr("try_cast(tempmin as double)").alias("Temp_Minima"),
            F.expr("try_cast(tempmed as double)").alias("Temp_Media"),
            F.expr("try_cast(tempmax as double)").alias("Temp_Maxima"),
            F.expr("try_cast(umidmin as double)").alias("Umidade_Minima"),
            F.expr("try_cast(umidmed as double)").alias("Umidade_Media"),
            F.expr("try_cast(umidmax as double)").alias("Umidade_Maxima")
        )
    )

    return infodengue


def preparar_clima(infodengue, dim_semana, dim_local):
    clima = (
        infodengue
        .join(
            F.broadcast(dim_local),
            on="Codigo_Municipio_IBGE",
            how="inner"
        )
        .join(
            F.broadcast(dim_semana),
            on="Semana_SE",
            how="inner"
        )
        .groupBy("Local_ID", "Semana_ID")
        .agg(
            F.min("Temp_Minima").alias("Temp_Minima"),
            F.avg("Temp_Media").alias("Temp_Media"),
            F.max("Temp_Maxima").alias("Temp_Maxima"),
            F.min("Umidade_Minima").alias("Umidade_Minima"),
            F.avg("Umidade_Media").alias("Umidade_Media"),
            F.max("Umidade_Maxima").alias("Umidade_Maxima")
        )
        .persist(StorageLevel.DISK_ONLY)
    )

    return clima


def criar_grade_semanal(clima):
    limites = (
        clima
        .groupBy("Local_ID")
        .agg(
            F.min("Semana_ID").alias("Semana_Inicial"),
            F.max("Semana_ID").alias("Semana_Final")
        )
    )

    grade_semanal = (
        limites
        .select(
            "Local_ID",
            F.explode(
                F.sequence(
                    F.col("Semana_Inicial"),
                    F.col("Semana_Final")
                )
            ).alias("Semana_ID")
        )
    )

    fato_clima = (
        grade_semanal
        .join(
            clima,
            on=["Local_ID", "Semana_ID"],
            how="left"
        )
    )

    return fato_clima



def tratar_nulos(fato_clima, dim_semana, dim_local):
    fato_clima = (
        fato_clima
        .join(
            F.broadcast(
                dim_semana.select("Semana_ID", "Semana_Numero")
            ),
            on="Semana_ID",
            how="left"
        )
        .join(
            F.broadcast(
                dim_local.select("Local_ID", "UF_Sigla", "Regiao_Sigla")
            ),
            on="Local_ID",
            how="left"
        )
    )

    janela_anterior = (
        Window
        .partitionBy("Local_ID")
        .orderBy("Semana_ID")
        .rowsBetween(Window.unboundedPreceding, -1)
    )

    janela_posterior = (
        Window
        .partitionBy("Local_ID")
        .orderBy("Semana_ID")
        .rowsBetween(1, Window.unboundedFollowing)
    )

    for variavel in VARIAVEIS_CLIMATICAS:
        anterior = f"{variavel}_Anterior"
        posterior = f"{variavel}_Posterior"

        fato_clima = (
            fato_clima
            .withColumn(
                anterior,
                F.last(F.col(variavel), ignorenulls=True).over(janela_anterior)
            )
            .withColumn(
                posterior,
                F.first(F.col(variavel), ignorenulls=True).over(janela_posterior)
            )
            .withColumn(
                variavel,
                F.when(
                    F.col(variavel).isNull()
                    & F.col(anterior).isNotNull()
                    & F.col(posterior).isNotNull(),
                    (F.col(anterior) + F.col(posterior)) / 2
                )
                .when(
                    F.col(variavel).isNull(),
                    F.coalesce(F.col(anterior), F.col(posterior))
                )
                .otherwise(F.col(variavel))
            )
            .drop(anterior, posterior)
        )

    medias_sazonais = (
        fato_clima
        .groupBy("Local_ID", "Semana_Numero")
        .agg(*[
            F.avg(variavel).alias(f"{variavel}_Sazonal")
            for variavel in VARIAVEIS_CLIMATICAS
        ])
    )

    fato_clima = fato_clima.join(
        medias_sazonais,
        on=["Local_ID", "Semana_Numero"],
        how="left"
    )

    for variavel in VARIAVEIS_CLIMATICAS:
        fato_clima = (
            fato_clima
            .withColumn(
                variavel,
                F.coalesce(
                    F.col(variavel),
                    F.col(f"{variavel}_Sazonal")
                )
            )
            .drop(f"{variavel}_Sazonal")
        )

    medias_uf = (
        fato_clima
        .groupBy("Semana_ID", "UF_Sigla")
        .agg(*[
            F.avg(variavel).alias(f"{variavel}_UF")
            for variavel in VARIAVEIS_CLIMATICAS
        ])
    )

    fato_clima = fato_clima.join(
        medias_uf,
        on=["Semana_ID", "UF_Sigla"],
        how="left"
    )

    for variavel in VARIAVEIS_CLIMATICAS:
        fato_clima = (
            fato_clima
            .withColumn(
                variavel,
                F.coalesce(
                    F.col(variavel),
                    F.col(f"{variavel}_UF")
                )
            )
            .drop(f"{variavel}_UF")
        )

    medias_regiao = (
        fato_clima
        .groupBy("Semana_ID", "Regiao_Sigla")
        .agg(*[
            F.avg(variavel).alias(f"{variavel}_Regiao")
            for variavel in VARIAVEIS_CLIMATICAS
        ])
    )

    fato_clima = fato_clima.join(
        medias_regiao,
        on=["Semana_ID", "Regiao_Sigla"],
        how="left"
    )

    for variavel in VARIAVEIS_CLIMATICAS:
        fato_clima = (
            fato_clima
            .withColumn(
                variavel,
                F.coalesce(
                    F.col(variavel),
                    F.col(f"{variavel}_Regiao")
                )
            )
            .drop(f"{variavel}_Regiao")
        )

    fato_clima = fato_clima.drop(
        "Semana_Numero",
        "UF_Sigla",
        "Regiao_Sigla"
    )

    return fato_clima



def finalizar_fato_clima(fato_clima):
    fato_clima = (
        fato_clima
        .select(
            F.col("Semana_ID").cast("int"),
            F.col("Local_ID").cast("int"),
            F.round("Temp_Minima", 2).cast(DecimalType(10, 2)).alias("Temp_Minima"),
            F.round("Temp_Media", 2).cast(DecimalType(10, 2)).alias("Temp_Media"),
            F.round("Temp_Maxima", 2).cast(DecimalType(10, 2)).alias("Temp_Maxima"),
            F.round("Umidade_Minima", 2).cast(DecimalType(10, 2)).alias("Umidade_Minima"),
            F.round("Umidade_Media", 2).cast(DecimalType(10, 2)).alias("Umidade_Media"),
            F.round("Umidade_Maxima", 2).cast(DecimalType(10, 2)).alias("Umidade_Maxima")
        )
        .persist(StorageLevel.DISK_ONLY)
    )

    return fato_clima


def validar_fato_clima(fato_clima):
    total_registros = fato_clima.count()

    chaves_nulas = fato_clima.filter(
        F.col("Semana_ID").isNull()
        | F.col("Local_ID").isNull()
    ).count()

    duplicidades = (
        fato_clima
        .groupBy("Semana_ID", "Local_ID")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    print(f"Registros preparados: {total_registros:,}")
    print(f"Chaves estrangeiras nulas: {chaves_nulas}")
    print(f"Combinações semana/município duplicadas: {duplicidades}")

    for variavel in VARIAVEIS_CLIMATICAS:
        nulos = fato_clima.filter(F.col(variavel).isNull()).count()
        print(f"{variavel} nulos: {nulos:,}")

    return total_registros, chaves_nulas, duplicidades


def gravar_fato_clima(fato_clima):
    fato_clima.write.mode("overwrite").parquet(CAMINHO_FATO_CLIMA)

    registros_gravados = (
        spark.read
        .parquet(CAMINHO_FATO_CLIMA)
        .count()
    )

    print(f"Registros gravados: {registros_gravados:,}")

    return registros_gravados


def main():
    global spark

    spark = criar_spark()

    try:
        dim_semana, dim_local = carregar_dimensoes(spark)

        infodengue = carregar_infodengue(spark)

        clima = preparar_clima(
            infodengue,
            dim_semana,
            dim_local
        )

        fato_clima = criar_grade_semanal(clima)

        clima.unpersist()

        fato_clima = tratar_nulos(fato_clima, dim_semana, dim_local)

        fato_clima = finalizar_fato_clima(fato_clima)

        total_registros, chaves_nulas, duplicidades = validar_fato_clima(
            fato_clima
        )

        registros_gravados = gravar_fato_clima(fato_clima)

        if (
            total_registros != registros_gravados
            or chaves_nulas > 0
            or duplicidades > 0
        ):
            raise ValueError("Falha na validação da Fato_Clima.")

        print("Validação concluída com sucesso.")
        print("Processo de criação da Fato_Clima concluído.")

        fato_clima.unpersist()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
