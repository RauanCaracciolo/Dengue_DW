
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.functions import broadcast
from pyspark.storagelevel import StorageLevel

CAMINHO_SINAN = "dados_dengue/sinan/ano=*"
CAMINHO_DIMENSOES = "dados_dengue/dw/dimensoes"
CAMINHO_SAIDA = "dados_dengue/dw/fatos/fato_notificacao"

MEMORIA_SPARK = "5g"
NUCLEOS_SPARK = 4
PARTICOES_SPARK = 12

COLUNAS_SINTOMAS = [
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

COLUNAS_COMORBIDADES = [
    "Diabetes",
    "Doenca_Hematologica",
    "Hepatopatia",
    "Doenca_Renal",
    "Hipertensao",
    "Doenca_Acido_Peptica",
    "Doenca_Auto_Imune"
]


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
        .appName("CriacaoFatoNotificacao")
        .master(f"local[{NUCLEOS_SPARK}]")
        .config("spark.driver.memory", MEMORIA_SPARK)
        .config("spark.default.parallelism", str(NUCLEOS_SPARK))
        .config("spark.sql.shuffle.partitions", str(PARTICOES_SPARK))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.files.maxPartitionBytes", "64m")
        .config("spark.memory.fraction", "0.4")
        .config("spark.memory.storageFraction", "0.2")
        .config("spark.local.dir", "/home/rauan/PycharmProjects/Dengue/spark_temp")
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
        .option("mergeSchema", "true")
        .parquet(CAMINHO_SINAN)
    )


def carregar_dimensoes(spark):
    """
    Carrega as dimensões Tempo, Local, Sintomas, Comorbidades, Perfil_Demografico, Faixa_Etaria
    Args:
        spark(SparkSession): Sessão Spark utilizada na leitura.

    Returns:
        DataFrame: Registros epidemiológicos provenientes do Sinan,
        com os esquemas dos arquivos consolidados.
    """
    dim_tempo = (
        spark.read.parquet(f"{CAMINHO_DIMENSOES}/dim_tempo")
        .select("Tempo_ID", "Data_Completa")
    )

    dim_local = (
        spark.read.parquet(f"{CAMINHO_DIMENSOES}/dim_local")
        .select(
            "Local_ID",
            F.substring(
                F.col("Codigo_Municipio_IBGE").cast("string"),
                1,
                6
            ).alias("Codigo_Municipio_SINAN")
        )
    )

    dim_sintomas = (
        spark.read.parquet(f"{CAMINHO_DIMENSOES}/dim_sintomas")
        .select("Sintomas_ID", *COLUNAS_SINTOMAS)
    )

    dim_comorbidades = (
        spark.read.parquet(f"{CAMINHO_DIMENSOES}/dim_comorbidades")
        .select("Comorbidades_ID", *COLUNAS_COMORBIDADES)
    )

    dim_perfil = (
        spark.read.parquet(f"{CAMINHO_DIMENSOES}/dim_perfil_demografico")
        .select(
            "Perfil_Demografico_ID",
            "Sexo",
            "Raca_Cor",
            "Escolaridade"
        )
    )

    dim_faixa = (
        spark.read.parquet(f"{CAMINHO_DIMENSOES}/dim_faixa_etaria")
        .select("Faixa_Etaria_ID", "Faixa_Etaria")
    )

    return (
        dim_tempo,
        dim_local,
        dim_sintomas,
        dim_comorbidades,
        dim_perfil,
        dim_faixa
    )


def preparar_sinan(sinan):
    """
    Pega os dados brutos do SINAN e realiza o tratamento e
    transformação deles com base nas regras de negócio definidas.
    Args:
        sinan (DataFrame): Conjunto de dados sem tratamento do SINAN.
    Returns:
        DataFrame: Dados vindos do SINAN que iremos utilizar, tratados
        para futura integração com outras dimensões.
    """

    sinan = (
        sinan
        .filter(
            F.trim(F.col("TP_NOT").cast("string")) == "2"
        )
        .dropDuplicates()
    )

    sinan = sinan.withColumn(
        "Data_Codigo",
        F.regexp_replace(
            F.trim(F.col("DT_NOTIFIC").cast("string")),
            r"\.0+$",
            ""
        )
    )

    sinan = sinan.withColumn(
        "Data_Completa",
        F.coalesce(
            F.to_date(
                F.try_to_timestamp(
                    F.col("Data_Codigo"),
                    F.lit("yyyyMMdd")
                )
            ),
            F.to_date(
                F.try_to_timestamp(
                    F.col("Data_Codigo"),
                    F.lit("yyyy-MM-dd")
                )
            ),
            F.to_date(
                F.try_to_timestamp(
                    F.col("Data_Codigo"),
                    F.lit("dd/MM/yyyy")
                )
            ),
            F.to_date(
                F.try_to_timestamp(F.col("Data_Codigo"))
            )
        )
    )

    sinan = sinan.withColumn(
        "Codigo_Municipio_SINAN",
        F.regexp_replace(
            F.regexp_replace(
                F.trim(F.col("ID_MUNICIP").cast("string")),
                r"\.0+$",
                ""
            ),
            r"[^0-9]",
            ""
        )
    )

    sinan = sinan.withColumn(
        "Sexo",
        F.when(
            F.upper(F.trim(F.col("CS_SEXO").cast("string"))) == "M",
            "Masculino"
        )
        .when(
            F.upper(F.trim(F.col("CS_SEXO").cast("string"))) == "F",
            "Feminino"
        )
        .otherwise("Ausente")
    )

    raca = F.trim(F.col("CS_RACA").cast("string"))

    sinan = sinan.withColumn(
        "Raca_Cor",
        F.when(raca == "1", "Branca")
        .when(raca == "2", "Preta")
        .when(raca == "3", "Amarela")
        .when(raca == "4", "Parda")
        .when(raca == "5", "Indígena")
        .otherwise("Ausente")
    )

    escolaridade = F.trim(
        F.col("CS_ESCOL_N").cast("string")
    )

    sinan = sinan.withColumn(
        "Escolaridade",
        F.when(escolaridade.isin("0", "00"), "Analfabeto")
        .when(escolaridade.isin("1", "01", "2", "02", "3", "03"), "Ensino Fundamental Incompleto")
        .when(escolaridade.isin("4", "04"), "Ensino Fundamental Completo")
        .when(escolaridade.isin("5", "05"), "Ensino Médio Incompleto")
        .when(escolaridade.isin("6", "06"), "Ensino Médio Completo")
        .when(escolaridade.isin("7", "07"), "Ensino Superior Incompleto")
        .when(escolaridade.isin("8", "08"), "Ensino Superior Completo")
        .when(escolaridade == "10", "Não se aplica")
        .otherwise("Ausente")
    )

    sinan = (
        sinan
        .withColumn(
            "Idade_Codigo",
            F.regexp_replace(
                F.trim(F.col("NU_IDADE_N").cast("string")),
                r"\.[0-9]+$",
                ""
            )
        )
        .withColumn(
            "Unidade",
            F.substring("Idade_Codigo", 1, 1)
        )
        .withColumn(
            "Quantidade",
            F.expr(
                "try_cast(substring(Idade_Codigo, 2, 10) AS INT)"
            )
        )
        .withColumn(
            "Idade_Anos",
            F.when(
                F.col("Unidade").isin("1", "2", "3") &
                (F.col("Quantidade") >= 0),
                0
            )
            .when(
                (F.col("Unidade") == "4") &
                (F.col("Quantidade") >= 0),
                F.col("Quantidade")
            )
            .otherwise(F.lit(None).cast("integer"))
        )
        .withColumn(
            "Faixa_Etaria",
            F.when(F.col("Idade_Anos").isNull(), "Ausente")
            .when(F.col("Idade_Anos") >= 80, "80+")
            .otherwise(
                F.concat(
                    (
                        F.floor(F.col("Idade_Anos") / 10) * 10
                    ).cast("string"),
                    F.lit("-"),
                    (
                        F.floor(F.col("Idade_Anos") / 10) * 10 + 9
                    ).cast("string")
                )
            )
        )
    )

    mapeamento_sintomas = {
        "Febre": "FEBRE",
        "Mialgia": "MIALGIA",
        "Cefaleia": "CEFALEIA",
        "Exantema": "EXANTEMA",
        "Vomito": "VOMITO",
        "Nausea": "NAUSEA",
        "Dor_Costas": "DOR_COSTAS",
        "Conjuntivite": "CONJUNTVIT",
        "Artrite": "ARTRITE",
        "Artralgia": "ARTRALGIA",
        "Petequias": "PETEQUIA_N",
        "Leucopenia": "LEUCOPENIA",
        "Laco": "LACO",
        "Dor_Retroorbital": "DOR_RETRO"
    }

    for coluna, coluna_sinan in mapeamento_sintomas.items():
        sinan = sinan.withColumn(
            coluna,
            F.when(
                F.trim(F.col(coluna_sinan).cast("string")) == "1",
                1
            ).otherwise(0)
        )

    mapeamento_comorbidades = {
        "Diabetes": "DIABETES",
        "Doenca_Hematologica": "HEMATOLOG",
        "Hepatopatia": "HEPATOPAT",
        "Doenca_Renal": "RENAL",
        "Hipertensao": "HIPERTENSA",
        "Doenca_Acido_Peptica": "ACIDO_PEPT",
        "Doenca_Auto_Imune": "AUTO_IMUNE"
    }

    for coluna, coluna_sinan in mapeamento_comorbidades.items():
        sinan = sinan.withColumn(
            coluna,
            F.when(
                F.trim(F.col(coluna_sinan).cast("string")) == "1",
                1
            ).otherwise(0)
        )

    sinan = sinan.withColumn(
        "Quantidade_Notificacoes",
        F.lit(1).cast("integer")
    )

    sinan = sinan.withColumn(
        "Casos_Confirmados",
        F.when(
            F.trim(F.col("CLASSI_FIN").cast("string")).isin(
                "1", "2", "3", "4", "10", "11", "12"
            ),
            1
        ).otherwise(0)
    )

    return sinan.select(
        "Data_Completa",
        "Codigo_Municipio_SINAN",
        "Sexo",
        "Raca_Cor",
        "Escolaridade",
        "Faixa_Etaria",
        *COLUNAS_SINTOMAS,
        *COLUNAS_COMORBIDADES,
        "Quantidade_Notificacoes",
        "Casos_Confirmados"
    )


def validar_preparacao(sinan):
    """
            Recebe os dados do SINAN tratados
            e realizada uma breve validação dos mesmos:
            1. Registros preparados.
            2. Datas nulsa ou inválidas.
            3. Códigos municipais nulos.
            4. Faixas etárias nulas.
            5. Sexos nulos.
            6. Raças/Cor nulas.
            7. Escolaridades nulas.
            Args:
                 sinan(DataFrame): DataFrame contendo os dados do SINAN apos a preparação.
            """
    resultado = sinan.agg(
        F.count("*").alias("Total"),
        F.sum(
            F.when(F.col("Data_Completa").isNull(), 1).otherwise(0)
        ).alias("Datas_Nulas"),
        F.sum(
            F.when(
                F.col("Codigo_Municipio_SINAN").isNull() |
                (F.col("Codigo_Municipio_SINAN") == ""),
                1
            ).otherwise(0)
        ).alias("Municipios_Nulos"),
        F.sum(
            F.when(F.col("Faixa_Etaria").isNull(), 1).otherwise(0)
        ).alias("Faixas_Nulas"),
        F.sum(
            F.when(F.col("Sexo").isNull(), 1).otherwise(0)
        ).alias("Sexos_Nulos"),
        F.sum(
            F.when(F.col("Raca_Cor").isNull(), 1).otherwise(0)
        ).alias("Racas_Nulas"),
        F.sum(
            F.when(F.col("Escolaridade").isNull(), 1).otherwise(0)
        ).alias("Escolaridades_Nulas")
    ).first()

    print("\nVALIDACAO DA PREPARACAO")
    print(f"Registros preparados: {resultado['Total']:,}")
    print(f"Datas nulas ou inválidas: {resultado['Datas_Nulas']:,}")
    print(f"Códigos municipais nulos: {resultado['Municipios_Nulos']:,}")
    print(f"Faixas etárias nulas: {resultado['Faixas_Nulas']:,}")
    print(f"Sexos nulos: {resultado['Sexos_Nulos']:,}")
    print(f"Raças nulas: {resultado['Racas_Nulas']:,}")
    print(f"Escolaridades nulas: {resultado['Escolaridades_Nulas']:,}")


def construir_fato_notificacao(sinan, dimensoes):
    """
    Recebe os dados do SINAN tratados e as dimensões e realiza
    os joins das tabelas separadamente.

    Também já faz uma breve validação dos relacionamentos, mostrando
    registros que foi encontrada a correspondência e registros que não foi
    encontrada correspondência alguma, agregados por dimensões.

    Args:
        sinan (DataFrame): Conjunto de dados do SINAN que já foi tratado.
        dimensoes (lista de DataFrames): Uma lista contendo todas as dimensões carregadas.
    Returns:
        fato (DataFrame): Dataframe contendo o Fato Notificacao após as junções com as dimensões.

    """
    (
        dim_tempo,
        dim_local,
        dim_sintomas,
        dim_comorbidades,
        dim_perfil,
        dim_faixa
    ) = dimensoes

    etapas = [
        (
            "Dim_Tempo",
            dim_tempo,
            "Data_Completa"
        ),
        (
            "Dim_Local",
            dim_local,
            "Codigo_Municipio_SINAN"
        ),
        (
            "Dim_Sintomas",
            dim_sintomas,
            COLUNAS_SINTOMAS
        ),
        (
            "Dim_Comorbidades",
            dim_comorbidades,
            COLUNAS_COMORBIDADES
        ),
        (
            "Dim_Perfil_Demografico",
            dim_perfil,
            ["Sexo", "Raca_Cor", "Escolaridade"]
        ),
        (
            "Dim_Faixa_Etaria",
            dim_faixa,
            "Faixa_Etaria"
        )
    ]

    fato = sinan.persist(StorageLevel.DISK_ONLY)
    total_anterior = fato.count()

    print("\nVALIDACAO DOS RELACIONAMENTOS")

    print(f"Registros antes dos relacionamentos: {total_anterior:,}")

    for nome, dimensao, chave in etapas:

        fato_anterior = fato

        fato = (
            fato
            .join(
                broadcast(dimensao),
                on=chave,
                how="inner"
            )
            .persist(StorageLevel.DISK_ONLY)
        )

        total_atual = fato.count()
        perdidos = total_anterior - total_atual

        print(f"\n{nome}")
        print(f"Registros correspondentes: {total_atual:,}")
        print(f"Registros sem correspondência: {perdidos:,}")

        fato_anterior.unpersist()

        total_anterior = total_atual

    fato = fato.select(
        "Tempo_ID",
        "Local_ID",
        "Sintomas_ID",
        "Comorbidades_ID",
        "Perfil_Demografico_ID",
        "Faixa_Etaria_ID",
        "Quantidade_Notificacoes",
        "Casos_Confirmados"
    ).persist(StorageLevel.DISK_ONLY)

    fato.count()

    return fato


def salvar_fato_notificacao(fato):
    """
    Salva o fato localmente.
    Args:
        fato (DataFrame): Tabela Fato_Notificacao.
    """
    (
        fato
        .write
        .mode("overwrite")
        .parquet(CAMINHO_SAIDA)
    )

    print("Fato_Notificacao salva com sucesso")


def validar_fato_notificacao(fato, total_preparado):
    """
        Recebe o fato e valida os dados contidos nele usando vários parâmetros:
        1. Registros preparados.
        2. Registros gravados.
        3. Registros não gravados (1. - 2.)
        4. Aproveitamento.
        5. Chaves estrangeiras nulas
        6. Medidas de notificações inválidas.
        7. Medidas de confirmação inválidas.


        Args:
             fato (DataFrame): DataFrame contendo o Fato_Notificacao.
             total_preparado (Integer): Contagem de número de linhas do Fato.
        """
    colunas_chaves = [
        "Tempo_ID",
        "Local_ID",
        "Sintomas_ID",
        "Comorbidades_ID",
        "Perfil_Demografico_ID",
        "Faixa_Etaria_ID"
    ]

    resultado = fato.agg(
        F.count("*").alias("Total"),
        *[
            F.sum(
                F.when(F.col(coluna).isNull(), 1).otherwise(0)
            ).alias(f"{coluna}_Nulos")
            for coluna in colunas_chaves
        ],
        F.sum(
            F.when(
                F.col("Quantidade_Notificacoes") != 1,
                1
            ).otherwise(0)
        ).alias("Medidas_Notificacoes_Invalidas"),
        F.sum(
            F.when(
                F.col("Casos_Confirmados").isNull() |
                ~F.col("Casos_Confirmados").isin(0, 1),
                1
            ).otherwise(0)
        ).alias("Medidas_Confirmacao_Invalidas")
    ).first()

    total = resultado["Total"]

    chaves_nulas = sum(
        resultado[f"{coluna}_Nulos"] or 0
        for coluna in colunas_chaves
    )

    notificacoes_invalidas = resultado[
        "Medidas_Notificacoes_Invalidas"
    ] or 0

    confirmacoes_invalidas = resultado[
        "Medidas_Confirmacao_Invalidas"
    ] or 0

    registros_perdidos = total_preparado - total

    aproveitamento = (
        total / total_preparado * 100
        if total_preparado > 0 else 0
    )

    print("\nVALIDACAO FINAL DA FATO NOTIFICACAO")
    print(f"Registros preparados: {total_preparado:,}")
    print(f"Registros gravados: {total:,}")
    print(f"Registros não gravados: {registros_perdidos:,}")
    print(f"Aproveitamento: {aproveitamento:.2f}%")
    print(f"Chaves estrangeiras nulas: {chaves_nulas:,}")
    print(f"Medidas de notificações inválidas: {notificacoes_invalidas:,}")
    print(f"Medidas de confirmação inválidas: {confirmacoes_invalidas:,}")

    if (
        total == 0 or
        chaves_nulas > 0 or
        notificacoes_invalidas > 0 or
        confirmacoes_invalidas > 0
    ):
        raise ValueError("Falha na validação da Fato_Notificacao.")

    print("Validação concluída com sucesso.")


def criar_fato_notificacao():

    spark = criar_spark()

    try:

        print("Carregando SINAN...")
        sinan = carregar_sinan(spark)

        total_bruto = sinan.count()

        print(f"Registros brutos: {total_bruto:,}")

        sinan_filtrado = sinan.filter(
            F.trim(F.col("TP_NOT").cast("string")) == "2"
        )

        total_filtrado = sinan_filtrado.count()

        print(f"Registros com TP_NOT = 2: {total_filtrado:,}")
        print(f"Registros excluídos pelo filtro: {total_bruto - total_filtrado:,}")

        sinan_sem_duplicidades = (
            sinan_filtrado
            .dropDuplicates()
            .persist(StorageLevel.DISK_ONLY)
        )

        total_deduplicado = sinan_sem_duplicidades.count()

        print(f"Registros após deduplicação: {total_deduplicado:,}")
        print(f"Duplicidades removidas: {total_filtrado - total_deduplicado:,}")

        print("Carregando dimensões...")
        dimensoes = carregar_dimensoes(spark)

        print("Preparando registros do SINAN...")

        sinan_preparado = (
            preparar_sinan(sinan_sem_duplicidades)
            .persist(StorageLevel.DISK_ONLY)
        )

        total_preparado = sinan_preparado.count()

        validar_preparacao(sinan_preparado)

        sinan_sem_duplicidades.unpersist()

        print("Construindo Fato_Notificacao...")

        fato = construir_fato_notificacao(
            sinan_preparado,
            dimensoes
        )

        salvar_fato_notificacao(fato)

        validar_fato_notificacao(
            fato,
            total_preparado
        )

        fato.unpersist()
        sinan_preparado.unpersist()

        print("\nProcesso de criação da Fato_Notificacao concluído.")

    finally:
        spark.stop()

if __name__ == "__main__":
    criar_fato_notificacao()
