import os
import gc
import pysus
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
# ==============================================================================
# CONFIGURAÇÕES
# ==============================================================================
ANO_INICIAL = 2010
ANO_FINAL = 2026
DOENCA = "deng"
# Diretório para armazenar os dados consolidados
DIRETORIO_DADOS = "dados_dengue"
# Configurações do Spark
MEMORIA_SPARK = "10g"
NUCLEOS_SPARK = "6"
# Evita executar uma contagem completa automaticamente
CONTAR_REGISTROS = False

# ==============================================================================
# INICIALIZAÇÃO DO SPARK
# ==============================================================================
def inicializar_spark():
    """
    Inicializa o Spark com limites de memória e processamento.
    """

    spark = (
        SparkSession.builder
        .appName("AnaliseDengueSINAN")

        # Limita o processamento paralelo
        .master(f"local[{NUCLEOS_SPARK}]")

        # Limita a memória da JVM
        .config("spark.driver.memory", MEMORIA_SPARK)

        # Reduz a quantidade de tarefas simultâneas
        .config("spark.default.parallelism", "2")
        .config("spark.sql.shuffle.partitions", "2")

        # Evita operações desnecessárias de otimização
        .config("spark.sql.adaptive.enabled", "true")

        # Permite leitura de arquivos com esquemas diferentes
        .config("spark.sql.parquet.mergeSchema", "true")

        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark


# ==============================================================================
# DOWNLOAD DOS DADOS DO SINAN
# ==============================================================================

def baixar_dados_sinan(ano_inicio, ano_fim, doenca):
    """
    Baixa os arquivos do SINAN um ano por vez.

    Não utiliza Pandas e não carrega os registros na memória RAM.
    Os arquivos permanecem armazenados no cache local do PySUS.
    """

    arquivos_parquet = []

    anos = range(ano_inicio, ano_fim + 1)

    os.makedirs(DIRETORIO_DADOS, exist_ok=True)

    print("=" * 60)
    print("DOWNLOAD DOS DADOS DO SINAN")
    print("=" * 60)

    print(f"Doença: {doenca}")
    print(f"Período: {ano_inicio} - {ano_fim}")

    for ano in anos:

        print(f"\nProcessando ano: {ano}")

        try:

            # ------------------------------------------------------------------
            # 1. Consulta os arquivos sem realizar o download
            # ------------------------------------------------------------------

            arquivos_remotos = pysus.ftp.sinan(
                disease=doenca,
                year=ano,
                download=False
            )

            if not arquivos_remotos or len(arquivos_remotos) == 0:
                print(f"[Aviso] Nenhum arquivo encontrado para {ano}.")
                continue

            print(
                f"Arquivos encontrados: {len(arquivos_remotos)}"
            )

            # ------------------------------------------------------------------
            # 2. Baixa os arquivos para o cache local
            # ------------------------------------------------------------------

            arquivos_locais = arquivos_remotos.download()

            # Obtém os caminhos físicos dos arquivos Parquet
            caminhos = [
                str(caminho)
                for caminho in arquivos_locais.paths
            ]

            if not caminhos:
                print(f"[Aviso] Nenhum arquivo baixado em {ano}.")
                continue

            # ------------------------------------------------------------------
            # 3. Armazena os caminhos, não os dados
            # ------------------------------------------------------------------

            arquivos_parquet.extend(caminhos)

            print(
                f"[Sucesso] {len(caminhos)} arquivo(s) "
                f"baixado(s) para {ano}."
            )

            # Libera referências temporárias
            del arquivos_remotos
            del arquivos_locais

            gc.collect()

        except Exception as erro:

            print(f"[Erro] Falha no ano {ano}: {erro}")

    return arquivos_parquet


# ==============================================================================
# CARREGAMENTO DOS ARQUIVOS NO SPARK
# ==============================================================================

def carregar_dados_spark(spark, arquivos):
    """
    Lê os arquivos Parquet diretamente pelo Spark.

    Nenhum DataFrame Pandas intermediário é criado.
    """

    if not arquivos:
        print("[Erro] Nenhum arquivo disponível para leitura.")
        return None

    print("\n" + "=" * 60)
    print("CARREGANDO ARQUIVOS NO SPARK")
    print("=" * 60)

    try:

        df = (
            spark.read
            .option("mergeSchema", "true")
            .parquet(*arquivos)
        )

        print("[Sucesso] DataFrame Spark criado.")

        return df

    except Exception as erro:

        print(f"[Erro] Falha ao ler os arquivos: {erro}")

        return None


# ==============================================================================
# EXECUÇÃO PRINCIPAL
# ==============================================================================

if __name__ == "__main__":

    spark = None

    try:

        # 1. Realiza o download sequencial
        arquivos = baixar_dados_sinan(
            ano_inicio=ANO_INICIAL,
            ano_fim=ANO_FINAL,
            doenca=DOENCA
        )

        # 2. Inicializa o Spark somente após os downloads
        if arquivos:

            spark = inicializar_spark()

            # 3. Carrega os arquivos diretamente do disco
            df_dengue = carregar_dados_spark(
                spark,
                arquivos
            )

            if df_dengue is not None:

                print("\n" + "=" * 60)
                print("DADOS CARREGADOS COM SUCESSO!")
                print("=" * 60)

                print(
                    f"Quantidade de arquivos: {len(arquivos)}"
                )

                print(
                    f"Quantidade de colunas: "
                    f"{len(df_dengue.columns)}"
                )

                # 4. Exibe o esquema
                print("\nESTRUTURA DOS DADOS:")
                df_dengue.groupBy("SG_UF_NOT") \
                    .count() \
                    .orderBy("SG_UF_NOT") \
                    .show(30)
                df_dengue.printSchema()

                # 5. Exibe somente cinco registros
                print("\nPRIMEIROS REGISTROS:")
                df_dengue.show(5, truncate=True)

                from pyspark.sql import functions as F

                # 1. Distribuição dos registros por ano
                print("\nREGISTROS POR ANO:")
                df_dengue.groupBy("NU_ANO") \
                    .count() \
                    .orderBy("NU_ANO") \
                    .show(30)

                # 2. Valores encontrados nos campos de controle
                campos = ["TP_NOT", "NDUPLIC_N", "CLASSI_FIN"]

                for campo in campos:
                    print(f"\nDISTRIBUIÇÃO DE {campo}:")

                    df_dengue.groupBy(campo) \
                        .count() \
                        .orderBy(F.desc("count")) \
                        .show(30, truncate=False)

                # 3. Distribuição dos valores de sexo
                print("\nDISTRIBUIÇÃO DE CS_SEXO:")
                df_dengue.groupBy("CS_SEXO") \
                    .count() \
                    .orderBy("CS_SEXO") \
                    .show()

                # 4. Distribuição dos valores de sintomas
                print("\nDISTRIBUIÇÃO DE FEBRE:")
                df_dengue.groupBy("FEBRE") \
                    .count() \
                    .orderBy("FEBRE") \
                    .show()

                # 6. Contagem opcional
                if CONTAR_REGISTROS:

                    print("\nContando registros...")

                    total = df_dengue.count()

                    print(f"Total de registros: {total}")

                from pyspark.sql import functions as F

                # ============================================================
                # 1. CLASSIFICAÇÃO FINAL DOS CASOS POR ANO
                # ============================================================

                print("\n" + "=" * 70)
                print("DISTRIBUIÇÃO DE CLASSI_FIN POR ANO")
                print("=" * 70)

                (
                    df_dengue
                    .groupBy("NU_ANO", "CLASSI_FIN")
                    .count()
                    .orderBy("NU_ANO", "CLASSI_FIN")
                    .show(200, truncate=False)
                )

                # ============================================================
                # 2. REGISTROS IDENTIFICADOS COMO DUPLICADOS POR ANO
                # ============================================================

                print("\n" + "=" * 70)
                print("REGISTROS DUPLICADOS (NDUPLIC_N = 2)")
                print("=" * 70)

                duplicados = df_dengue.filter(
                    F.trim(F.col("NDUPLIC_N")) == "2"
                )

                (
                    duplicados
                    .groupBy("NU_ANO")
                    .count()
                    .orderBy("NU_ANO")
                    .show(30, truncate=False)
                )

                # ============================================================
                # 3. TOTAL GERAL DE DUPLICADOS
                # ============================================================

                print("\n" + "=" * 70)
                print("RESUMO GERAL DE DUPLICADOS")
                print("=" * 70)

                total_duplicados = duplicados.count()
                total_registros = df_dengue.count()

                print(f"Total de registros: {total_registros:,}")
                print(f"Total de duplicados: {total_duplicados:,}")

                if total_registros > 0:
                    percentual = (total_duplicados / total_registros) * 100
                    print(f"Percentual de duplicados: {percentual:.4f}%")

                # 7. Mantém os dados acessíveis para futuras análises
                print("\nDataFrame pronto para análise.")

            else:
                print("[Erro] Não foi possível carregar os dados.")

        else:
            print("[Erro] Nenhum arquivo foi baixado.")

    except Exception as erro:

        print(f"\n[Erro geral] {erro}")

    finally:

        if spark is not None:
            spark.stop()

        gc.collect()

        print("\nProcessamento encerrado.")
