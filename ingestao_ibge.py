import logging
import shutil
from datetime import date
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from pyspark.sql import  SparkSession
from pyspark.sql.types import StructType, StructField, StringType


URL_MUNICIPIOS = "https://servicodados.ibge.gov.br/api/v1/localidades/municipios"

PASTA_SAIDA = Path("dados_dengue/ibge/municipios")
PASTA_TEMPORARIA = Path("dados_dengue/ibge/municipios_temporario")

MEMORIA_SPARK = "10g"
NUCLEOS_SPARK = 6

SCHEMA = StructType([
    StructField("codigo_municipio", StringType(), False),
    StructField("nome_municipio", StringType(), False),
    StructField("codigo_uf", StringType(), True),
    StructField("sigla_uf", StringType(), True),
    StructField("nome_uf", StringType(), True),
    StructField("codigo_regiao", StringType(), True),
    StructField("nome_regiao", StringType(), True),
    StructField("codigo_regiao_intermediaria", StringType(), True),
    StructField("nome_regiao_intermediaria", StringType(), True),
    StructField("codigo_regiao_imediata", StringType(), True),
    StructField("nome_regiao_imediata", StringType(), True),
    StructField("data_coleta", StringType(), False),
])

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

def criar_spark():
    spark = (
        SparkSession.builder
        .appName("IngestaoInfoDengue")
        .master(f"local[{NUCLEOS_SPARK}]")
        .config("spark.driver.memory", MEMORIA_SPARK)
        .config("spark.default.parallelism", "2")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark

def criar_sessao_http():
    sessao = requests.Session()

    retry = Retry(
        total = 5,
        connect = 5,
        read = 5,
        backoff_factor= 2,
        status_forcelist= [429, 500, 502, 503, 504],
        allowed_methods=["GET"]
    )
    adaptador = HTTPAdapter(max_retries=retry)
    sessao.mount("https://", adaptador)
    sessao.headers.update({"Accept":"application/json"})
    return sessao

def consultar_municipios(sessao):
    resposta = sessao.get(
        URL_MUNICIPIOS,
        params={"orderBy":"nome"},
        timeout=120
    )
    resposta.raise_for_status()

    municipios = resposta.json()

    if not isinstance(municipios,list) or not municipios:
        raise RuntimeError(
            "A API do IBGE não retornou uma lista válida de municípios."
        )
    return municipios

def obter_uf(municipio):
    regiao_imediata = municipio.get("regiao-imediata") or {}
    regiao_intermediaria = (
        regiao_imediata.get("regiao-intermediaria") or {}
    )
    uf = regiao_intermediaria.get("UF")

    #Compatibilidade com a estrutura anterior da da api
    if not uf:
        micro = municipio.get("microrregiao") or {}
        meso = micro.get("mesorregiao") or {}
        uf = meso.get("UF")
    if not uf:
        raise ValueError(
            f"Hierarquia da UF não encontrada para {municipio.get('nome')}"
        )
    return uf, regiao_intermediaria, regiao_imediata

def transformar_municipios(municipios):
    linhas = []
    data_coleta = date.today().isoformat()

    for municipio in municipios:
        uf, regiao_intermediaria, regiao_imediata = obter_uf(municipio)
        regiao = uf.get("regiao") or {}

        linhas.append({
            "codigo_municipio": str(municipio['id']),
            "nome_municipio": municipio['nome'],
            "codigo_uf": str(uf.get("id")) if uf.get("id") is not None else None,
            "sigla_uf": uf.get("sigla"),
            "nome_uf": uf.get("nome"),
            "codigo_regiao": str(regiao.get("id")) if regiao.get("id") is not None else None,
            "nome_regiao": regiao.get("nome"),
            "codigo_regiao_intermediaria": str(regiao_intermediaria.get("id")) if regiao_intermediaria.get("id") is not None else None,
            "nome_regiao_imediata": regiao_imediata.get("nome"),
            "data_coleta": data_coleta,
        })
    return linhas

def salvar_parquet(spark, linhas):
    if PASTA_TEMPORARIA.exists():
        shutil.rmtree(PASTA_TEMPORARIA)
    dados = spark.createDataFrame(linhas, schema=SCHEMA)

    dados.write.mode("overwrite").parquet(str(PASTA_TEMPORARIA))

    if not(PASTA_TEMPORARIA / "_SUCCESS").exists():
        raise RuntimeError("A gravação do Parquet não foi concluída.")

    if PASTA_SAIDA.exists():
        shutil.rmtree(PASTA_SAIDA)

    PASTA_TEMPORARIA.rename(PASTA_SAIDA)

    logger.info("Municipios gravados: %s", len(linhas))

def ingestao_ibge():
    spark = criar_spark()
    sessao = criar_sessao_http()

    try:
        if (
            PASTA_SAIDA.exists()
            and (PASTA_SAIDA / "_SUCCESS").exists()
        ):
            logger.info(
                "Dados do IBGE já existem. "
                "Apague a pasta de saída se desejar atualizar."
            )
            return

        PASTA_SAIDA.parent.mkdir(parents=True, exist_ok=True)

        logger.info("Consultando municípios na API do IBGE.")
        municipios = consultar_municipios(sessao)

        logger.info("Registros recebidos da API: %s", len(municipios))

        linhas = transformar_municipios(municipios)
        salvar_parquet(spark, linhas)

        logger.info("Ingestão do IBGE concluída.")

    finally:
        sessao.close()
        spark.stop()

if __name__ == "__main__":
    ingestao_ibge()