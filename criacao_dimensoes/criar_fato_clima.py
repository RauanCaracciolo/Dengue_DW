
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import DecimalType
from pyspark.storagelevel import StorageLevel
import os


MEMORIA_SPARK = "5g"
NUCLEOS_SPARK = 4
PARTICOES_SPARK = 12

CAMINHO_INFODENGUE = "dados_dengue/infodengue/municipio=*"
CAMINHO_DIMENSOES = "dados_dengue/dw/dimensoes"
CAMINHO_FATOS = "dados_dengue/dw/fatos"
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
    """
    Inicializa a sessão Spark com as configurações de execução
    definidas para o processamento local do projeto.

    Returns:
        SparkSession: Sessão Spark configurada para executar as
        operações de processamento distribuído.
    """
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
    """
    Carrega as dimensões Semana e Local
    Args:
        spark(SparkSession): Sessão Spark utilizada na leitura.

    Returns:
        DataFrame: Registros epidemiológicos provenientes do Sinan,
        com os esquemas dos arquivos consolidados.
    """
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
    """
    Carrega os arquivos Parquet do IngoDengue referentes aos anos
    disponíveis no diretório de ingestão.
    Args:
        spark(SparkSession): Sessão Spark utilizada na leitura.

    Returns:
        DataFrame: Registros de temperatura e umidade, provenientes do InfoDengue.
    """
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
    """
    Prepara os dados para a criação do Clima, realizando o Join
    dos dados com as dimensões Semana e Local.
    Args:
        infodengue (DataFrame): Dados brutos vindos do InfoDengue.
        dim_semana (DataFrame): Dados temporais em granularidade semanal, vindos da Dim_Semana.
        dim_local (DataFrame): Dados geográficos em granularidade de municipio, vindos do Dim_Local.

    Returns:
        clima (DataFrame): Dados após a realização do Join, sem ordem.
    """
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
    """
    Realiza o tratamento de valores nulos utilizando as seguintes regras:
    1. Caso tenham valores na semana anterior e na semana posterior, faremos uma média
    simples para calcular o valor ausente.
    2. Se for nas extremidades, usaremos o valor mais válido mais proximo.
    3. Se ainda houver nulos, iremos realizar uma média historica com dados de semana
    do mesmo periodo em outros anos no mesmo municipio.
    4. Se, ainda assim, tivermos valores nulos, iremos utilizar a média da região.
    Args:
        fato_clima (DataFrame): Dados do fato Clima, após já ocorrem as junções.
        dim_semana (DataFrame): Dimensão da Semana, contendo os dados temporais.
        dim_local (DataFrame): Dimensão do local, contando os dados geográficos.
    Returns:
        fato_clima (DataFrame): Fato clima após o tratamento de valores nulos ou ausentes.
    """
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
    """
    Finaliza a construção do fato_clima, tratando os dados para seus devidos valores decimais e inteiros.
    Args:
        fato_clima (DataFrame): fato_clima após o tratamento de nulos.
    Returns:
        fato_clima (DataFrame): Fato clima finalizado.
    """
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
    """
        Recebe o fato e valida os dados contidos nele usando vários parâmetros:
        1. Total de registros.
        2. Total de chaves nulas.
        3. Chaves duplicadas.
        4. Aproveitamento.
        5. Total de informações de temperatura e de umidade nulas,
        agregadas por si mesmas (Umidade_Maxima, Umidade_Minima, Umidade_Media,
        Temp_Maxima, Temp_Minima, Temp_Media.)


        Args:
             fato_clima (DataFrame): DataFrame contendo o Fato_Clima.
        """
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

def gravar_fato_clima(fato_clima, spark):
    """
    Args:
        fato_clima (DataFrame): Fato_Clima finalizado para ser gravado.
        spark (SparkSession): Sessão Spark para escrever o arquivo parquet.
    """
    fato_clima.write.mode("overwrite").parquet(CAMINHO_FATO_CLIMA)

    registros_gravados = (
        spark.read
        .parquet(CAMINHO_FATO_CLIMA)
        .count()
    )

    print(f"Registros gravados: {registros_gravados:,}")


def criar_fato_clima():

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

        validar_fato_clima(fato_clima)

        gravar_fato_clima(fato_clima, spark)

        print("Validação concluída com sucesso.")
        print("Processo de criação da Fato_Clima concluído.")

        fato_clima.unpersist()

    finally:
        spark.stop()


if __name__ == "__main__":
    criar_fato_clima()
