
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import Window

CAMINHO_SINAN = "dados_dengue/sinan/ano=*"
CAMINHO_IBGE = "dados_dengue/ibge/municipios"
CAMINHO_SAIDA = "dados_dengue/dw/dimensoes/dim_local"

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
        .appName("CriacaoDimLocal")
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
    print("Carregando dados do SINAN")

    return spark.read.parquet(CAMINHO_SINAN)


def carregar_ibge(spark):
    """
        Carrega os arquivos Parquet do IBGE referentes aos anos
        disponíveis no diretório de ingestão.
        Args:
            spark(SparkSession): Sessão Spark utilizada na leitura.

        Returns:
            DataFrame: Registros geográficos provenientes do IBGE.
        """
    print("Carregando dados do IBGE")

    return spark.read.parquet(CAMINHO_IBGE)


def identificar_municipios(sinan):
    """
    Usando os dados do Sinan, identifica todos os municipios presentes no conjunt e conta o número total deles.

    Args:
        sinan (DataFrame): DataFrame contendo os dados ingeridos do Sinan.

    Returns:
        municipios (DataFrame): Dataframe contendo todos os municipios distintos encontrados no SINAN>
        .
    """
    municipios = (
        sinan
        .select(
            F.regexp_replace(
                F.regexp_replace(
                    F.trim(F.col("ID_MUNICIP").cast("string")),
                    r"\.0$",
                    ""
                ),
                r"[^0-9]",
                ""
            ).alias("Codigo_SINAN")
        )
        .filter(
            F.col("Codigo_SINAN").isNotNull() &
            (F.col("Codigo_SINAN") != "")
        )
        .distinct()
    )

    print(
        f"Municípios distintos no SINAN: {municipios.count():,}"
    )

    return municipios



def construir_dim_local(municipios, ibge):
    """
    Constroi a dimensão de Perfil_Demografico utilizando
    os diferentes perfis demograficos.

    Args:
        municipios (Data_Frame): Municipios extraidos do SINAN.

        ibge (Data_Frame): Dataframe contendo os dados extraidos do IBGE

    Returns:
        dim_local (DataFrame): DataFrame que representa a dimensão Local.
    """
    # Prepara os códigos municipais do IBGE.
    municipios_ibge = (
        ibge
        .select(
            F.col("codigo_municipio")
            .cast("string")
            .alias("Codigo_Municipio_IBGE"),

            F.col("nome_municipio").alias("Municipio_Nome"),

            F.lpad(
                F.col("codigo_uf").cast("string"),
                2,
                "0"
            ).alias("Codigo_UF_IBGE"),

            F.col("sigla_uf").alias("UF_Sigla"),

            F.col("nome_uf").alias("UF_Nome"),

            F.col("codigo_regiao").cast("string").alias("Codigo_Regiao"),

            F.col("nome_regiao").alias("Regiao_Nome")
        )
        .withColumn(
            "Codigo_SINAN",
            F.substring("Codigo_Municipio_IBGE", 1, 6)
        )
    )

    # Verifica se existem códigos municipais duplicados no IBGE.
    duplicidades_ibge = (
        municipios_ibge
        .groupBy("Codigo_SINAN")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if duplicidades_ibge > 0:
        raise ValueError(
            f"Foram encontrados {duplicidades_ibge} códigos "
            "municipais duplicados na correspondência IBGE."
        )

    # Associa os municípios do SINAN aos códigos oficiais do IBGE.
    correspondencia = (
        municipios.alias("sinan")
        .join(
            F.broadcast(
                municipios_ibge.alias("ibge")
            ),
            (
                (F.col("sinan.Codigo_SINAN") == F.col("ibge.Codigo_SINAN")) &
                (F.length(F.col("sinan.Codigo_SINAN")) == 6)
            ),
            "left"
        )
        .select(
            F.col("sinan.Codigo_SINAN"),
            F.col("ibge.Codigo_Municipio_IBGE"),
            F.col("ibge.Municipio_Nome"),
            F.col("ibge.Codigo_UF_IBGE"),
            F.col("ibge.UF_Sigla"),
            F.col("ibge.UF_Nome"),
            F.col("ibge.Codigo_Regiao"),
            F.col("ibge.Regiao_Nome")
        )
    )

    # Identifica códigos sem correspondência.
    sem_correspondencia = correspondencia.filter(
        F.col("Codigo_Municipio_IBGE").isNull()
    )

    quantidade_sem_correspondencia = sem_correspondencia.count()

    print(
        f"Códigos sem correspondência no IBGE: "
        f"{quantidade_sem_correspondencia}"
    )

    if quantidade_sem_correspondencia > 0:
        print("\nCódigos municipais não encontrados:")

        sem_correspondencia.select(
            "Codigo_SINAN"
        ).show(20, truncate=False)

    # Mantém somente municípios com correspondência no IBGE.
    municipios_validos = correspondencia.filter(
        F.col("Codigo_Municipio_IBGE").isNotNull()
    )

    dim_local = (
        municipios_validos

        .withColumn(
            "Regiao_Sigla",
            F.when(F.col("Codigo_Regiao") == "1", "N")
            .when(F.col("Codigo_Regiao") == "2", "NE")
            .when(F.col("Codigo_Regiao") == "3", "SE")
            .when(F.col("Codigo_Regiao") == "4", "S")
            .when(F.col("Codigo_Regiao") == "5", "CO")
        )

        .withColumn(
            "Pais_Sigla",
            F.lit("BR")
        )

        .withColumn(
            "Pais_Nome",
            F.lit("Brasil")
        )

        .withColumn(
            "Local_ID",
            F.row_number().over(
                Window.orderBy("Codigo_Municipio_IBGE")
            ).cast("integer")
        )

        .select(
            "Local_ID",
            "Codigo_Municipio_IBGE",
            "Municipio_Nome",
            "Codigo_UF_IBGE",
            "UF_Sigla",
            "UF_Nome",
            "Regiao_Sigla",
            "Regiao_Nome",
            "Pais_Sigla",
            "Pais_Nome"
        )
    )

    return dim_local


def salvar_dim_local(dim_local):
    """
    Recebe o DataFrame da dimensão e guarda localmente.

    Args:
        dim_local(DataFrame): Dimensão que vai ser guardada localmente.
    """
    print("Gravando Dim_Local")

    (
        dim_local
        .write
        .mode("overwrite")
        .parquet(CAMINHO_SAIDA)
    )

    print("Dim_Local salva com sucesso.")


def validar_dim_local(dim_local):
    """
    Receba a dimensão e valida os dados contidos nela usando vários parâmetros:
    1. Número total de entradas.
    2. Número total de nulos.
    3. Número total de duplicadas.

    Args:
         dim_local(DataFrame): DataFrame contendo a dimensão Perfil_Demografico.
    """
    quantidade = dim_local.count()

    sem_codigo = dim_local.filter(
        F.col("Codigo_Municipio_IBGE").isNull()
    ).count()

    sem_nome = dim_local.filter(
        F.col("Municipio_Nome").isNull()
    ).count()

    duplicidades = (
        dim_local
        .groupBy("Codigo_Municipio_IBGE")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    print("\nDIM LOCAL")

    print(f"\nQuantidade de municípios: {quantidade:,}")
    print(f"Códigos IBGE nulos: {sem_codigo}")
    print(f"Nomes de municípios nulos: {sem_nome}")
    print(f"Códigos IBGE duplicados: {duplicidades}")

    print("\nPrimeiros municípios:")

    dim_local.orderBy(
        "Codigo_Municipio_IBGE"
    ).show(10, truncate=False)

    print("\nÚltimos municípios:")

    dim_local.orderBy(
        F.col("Codigo_Municipio_IBGE").desc()
    ).show(10, truncate=False)

    return dim_local


def criar_dim_local():

    spark = criar_spark()

    try:

        sinan = carregar_sinan(spark)

        ibge = carregar_ibge(spark)

        municipios = identificar_municipios(sinan)

        dim_local = construir_dim_local(
            municipios,
            ibge
        )

        salvar_dim_local(dim_local)

        validar_dim_local(dim_local)

        print("\nProcesso de criação da Dim_Local concluído.")

    finally:
        spark.stop()


if __name__ == "__main__":
    criar_dim_local()
