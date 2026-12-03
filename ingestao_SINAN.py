import gc
import logging
import shutil
from pathlib import Path

import pysus
from pyspark.sql import SparkSession

#Configurações inicias
ANO_INICIAL = 2010
ANO_FINAL = 2026
DOENCA = "deng"

#Local de salvamento dos dados
PASTA_DADOS = Path("dados_dengue") / "sinan"

#Configurações spark
MEMORIA_SPARK =  '10g'
NUCLEOS_SPARK = 6

def iniciar_spark():
    """Cria uma sessão spark para ser usada para converter os arquivos baixados"""
    spark = (
        SparkSession.builder
        .appName("IngestaoDengueSINAN")
        .master(f"local[{NUCLEOS_SPARK}]")
        .config("spark.driver.memory", MEMORIA_SPARK)
        .config("spark.default.parallelism", "2")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.parquet.mergeSchema", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark

def ano_ja_salvo(pasta_ano):
    """Confere se o ano analisado já foi salvo, evitando duplicatas"""
    return pasta_ano.is_dir() and (pasta_ano/"_SUCCESS").exists()

def baixar_e_salvar_ano(spark, ano):
    """Baixa um ano do SINAN e grava em um arquivo local no formato Parquet."""
    pasta_final = PASTA_DADOS / f"ano={ano}"
    pasta_temporaria = PASTA_DADOS / f"ano={ano}_temporario"
    if ano_ja_salvo(pasta_final):
        logging.info("Ano %s já está salvo. Download ignorado", ano)
        return True
    #Remove gravações incorretas deixadas em execuções anteriores.
    if pasta_temporaria.exists():
        shutil.rmtree(pasta_temporaria)
    if pasta_final.exists():
        shutil.rmtree(pasta_final)
    logging.info("Consultando os arquivos do SINAN para %s...", ano)

    arquivos_remotos = None
    arquivos_locais = None
    dados_ano = None

    try:
        arquivos_remotos = pysus.ftp.sinan(
            disease=DOENCA,
            year=ano,
            download = False
        )
        if not arquivos_remotos or len(arquivos_remotos) == 0:
            logging.warning("Nenhum arquivo encontrado para %s.", ano)
            return False
        arquivos_locais = arquivos_remotos.download()
        caminhos = [str(caminho) for caminho in arquivos_locais.paths]

        if not caminhos:
            logging.warning("O download de %s não retornou arquivos.", ano)
            return False
        logging.info("%s arquivo(s) baixado(s) para %s. Lendo com Spark...", len(caminhos), ano)
        dados_ano = (
            spark.read
            .option("mergeSchema", "true")
            .parquet(*caminhos)
        )
        #A pasta temporaria só passa a ser a oficial depois que o spark termina de gravar todos os arquivos.
        dados_ano.write.mode("overwrite").parquet(str(pasta_temporaria))

        if not (pasta_temporaria / "_SUCCESS").exists():
            raise RuntimeError("A gravação do Parquet não gerou o arquivo _SUCCESS")

        pasta_temporaria.rename(pasta_final)
        logging.info("Dados de %s salvos em %s", ano, pasta_final)
        return True
    except Exception:
        logging.exception("Falha ao processar o ano %s", ano)
        if pasta_temporaria.exists():
            shutil.rmtree(pasta_temporaria, ignore_errors=True)
        return False
    finally:
        #Libera as refêrencias antes de iniciar outra interação para outro ano
        dados_ano = None
        arquivos_locais = None
        arquivos_remotos = None
        gc.collect()

def ingestao_sinan():
    PASTA_DADOS.mkdir(parents=True, exist_ok=True)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        datefmt="%h:%M:%S"
    )

    soark = None
    anos_com_falha = []

    try:
        spark = iniciar_spark()

        logging.info("Iniciando ingestão do SINAN: %s a %s", ANO_INICIAL, ANO_FINAL)
        for ano in range(ANO_INICIAL, ANO_FINAL+1):
            if not baixar_e_salvar_ano(spark, ano):
                anos_com_falha.append(ano)
        print("\n" + "=" *65)
        print("RELATÓRIO DA INGESTÃO")
        print("=" * 65)

        anos_salvos = [
            ano for ano in range(ANO_INICIAL, ANO_FINAL + 1)
            if ano_ja_salvo(PASTA_DADOS / f"ano={ano}")
        ]
        print(f"Anos encontrados na pasta: {len(anos_salvos)}")
        print(f"Anos salvos: {anos_salvos}")

        if anos_com_falha:
            print(f"Anos que precisam ser verificados: {anos_com_falha}")
        else:
            print("Todos os anos do período foram processados.")
        print(f"Local dos arquivos: {PASTA_DADOS.resolve()}")

    finally:
        if spark is not None:
            spark.stop()
        gc.collect()

if __name__ == "__main__":
    ingestao_sinan()