import logging
import shutil
import time
from datetime import date
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType

# Configurações iniciais

URL_API = "https://info.dengue.mat.br/api/alertcity"
CAMINHO_IBGE = Path("dados_dengue/ibge/municipios")

PASTA_SAIDA= Path("dados_dengue/infodengue")
ANO_INICIAL = 2010
ANO_FINAL = 2026

DOENCA = "dengue"
FORMATO = "json"
SEMANA_INICIAL = 1
SEMANA_FINAL = 53

MUNICIPIOS_PARA_TESTE = None

PAUSA_ENTRE_REQUISICOES = 0.25
TIMEOUT = 120

MEMORIA_SPARK = "10g"
NUCLEOS_SPARK = 6

CAMPOS_INFO_DENGUE = [
    "data_ini_SE",
    "SE",
    "casos_est",
    "casos_est_min",
    "casos_est_max",
    "casos",
    "p_rt1",
    "p_inc100k",
    "Localidade_id",
    "nivel",
    "id",
    "versao_modelo",
    "Rt",
    "pop",
    "tempmin",
    "tempmed",
    "tempmax",
    "umidmin",
    "umidmed",
    "umidmax",
    "receptivo",
    "transmissao",
    "nivel_inc",
    "notif_accum_year"
]

SCHEMA = StructType(
    [
        StructField("geocode", StringType(), True),
        *[
            StructField(campo, StringType(), True)
            for campo in CAMPOS_INFO_DENGUE
        ],
        StructField("data_coleta", StringType(), True)
    ]
)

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

def criar_spark_leitura():
    return SparkSession.getActiveSession() or criar_spark()

def carregar_municipios():
    if not CAMINHO_IBGE.exists():
        raise FileNotFoundError("Tabela IBGE não encontrada, execute primeiro o ingestao_ibge.py")
    municipios = (
        criar_spark_leitura()
        .read.parquet(str(CAMINHO_IBGE))
        .select("codigo_municipio", "nome_municipio", "sigla_uf")
        .dropDuplicates(["codigo_municipio"])
        .collect()
    )

    resultado = [
        {
            "codigo": str(linha['codigo_municipio']),
            "nome": linha['nome_municipio'],
            "uf": linha["sigla_uf"],
        }
        for linha in municipios
    ]

    if MUNICIPIOS_PARA_TESTE:
        codigos = set(MUNICIPIOS_PARA_TESTE)
        resultado = [m for m in resultado if m['codigo'] in codigos]
    return resultado

def normalizar_resposta(conteudo):
    """Converte resposta JSON em uma lista de registros"""
    if isinstance(conteudo, list):
        return conteudo
    if isinstance(conteudo, dict):
        for chave in ("results", "data", "itens"):
            if isinstance(conteudo.get(chave), list):
                return conteudo[chave]
        if any(campo in conteudo for campo in CAMPOS_INFO_DENGUE):
            return[conteudo]

        raise ValueError(f"Resposta JSON inesperada: {conteudo}")

def consultar_municipio(sessao, municipio):
    parametros = {
        "geocode": municipio["codigo"],
        "disease": DOENCA,
        "format": FORMATO,
        "ew_start": SEMANA_INICIAL,
        "ew_end": SEMANA_FINAL,
        "ey_start": ANO_INICIAL,
        "ey_end": ANO_FINAL,
    }

    resposta = sessao.get(
        URL_API,
        params=parametros,
        timeout=TIMEOUT,
    )
    resposta.raise_for_status()

    registros = normalizar_resposta(resposta.json())

    registros_validos = []

    for registro in registros:
        if not isinstance(registro, dict):
            continue

        linha = {
            "geocode": municipio["codigo"],
            "data_coleta": date.today().isoformat(),
        }

        for campo in CAMPOS_INFO_DENGUE:
            valor = registro.get(campo)

            # Compatibilidade com respostas antigas da API.
            aliases = {
                "data_ini_SE": ("data_iniSE", "data"),
                "SE": ("se", "SE"),
                "casos_est_min": ("casos_estmin",),
                "casos_est_max": ("casos_estmax",),
                "p_rt1": ("prt1",),
                "p_inc100k": ("inc",),
                "Rt": ("rt",),
                "tempmin": ("tmin",),
            }

            if valor is None:
                for alternativo in aliases.get(campo, ()):
                    valor = registro.get(alternativo)
                    if valor is not None:
                        break

            linha[campo] = None if valor is None else str(valor)

        registros_validos.append(linha)

    return registros_validos

def municipio_concluido(destino):
    return destino.exists() and (destino / "_SUCCESS").exists()

def salvar_municipio(spark, municipio, registros):
    codigo = municipio["codigo"]
    destino = PASTA_SAIDA / f"municipio={codigo}"
    temporario = PASTA_SAIDA / f"municipio={codigo}_temporario"

    if temporario.exists():
        shutil.rmtree(temporario)
    if destino.exists():
        shutil.rmtree(destino)

    dados = spark.createDataFrame(registros, schema=SCHEMA)
    dados.write.mode("overwrite").parquet(str(temporario))

    if not (temporario / "_SUCCESS").exists():
        raise RuntimeError(f"Falha ao gravar o Parquet do município {codigo}")
    temporario.rename(destino)

def marcar_sem_dados(municipio):
    """Registra resposta vazia para nao repetir a consulta em cada execução"""
    destino = PASTA_SAIDA / f"municipio={municipio['codigo']}"
    destino.mkdir("_SEM_DADOS.txt").write_text(
        "Consulta concluída; a API não retornou registos. \n",
        enconding = "utf-8"
    )

def municipio_ja_processado(municipio):
    destino = PASTA_SAIDA / f"municipio={municipio['codigo']}"
    return(
        municipio_concluido(destino) or (destino / "_SEM_DADOS.txt").exists()
    )

def registrar_falha(municipio, erro):
    arquivo = PASTA_SAIDA / "falhas_ingestao.txt"
    with arquivo.open("a", encoding="utf-8") as saida:
        saida.write(
            f"{municipio['codigo']};{municipio['nome']}"
            f"{municipio['uf']};{type(erro).__name__};{erro}\n"
        )

def ingestao_infodengue():
    PASTA_SAIDA.mkdir(parents=True, exist_ok=True)

    spark = criar_spark()
    sessao = criar_sessao_http()

    try:
        municipios = carregar_municipios()
        logger.info("Municipios na fila: %s", len(municipios))

        concluidos = 0
        sem_dados = 0
        falhas = 0

        for indice, municipio in enumerate(municipios, start = 1):
            if municipio_ja_processado(municipio):
                logger.info(
                    "[%s/%s] %s já processado; ignorando.",
                    indice, len(municipios), municipio['nome']
                )
                continue
            logger.info(
                "[%s/%s] Consultando %s - %s (%s).",
                indice,
                len(municipios),
                municipio['nome'],
                municipio['uf'],
                municipio['codigo'],
            )

            try:
                registros = consultar_municipio(sessao, municipio)

                if registros:
                    salvar_municipio(spark, municipio, registros)
                    concluidos+=1
                    logger.info(
                        "%s: %s registros salvos.",
                        municipio['codigo'],
                        len(registros),
                    )
                else:
                    marcar_sem_dados(municipio)
                    sem_dados += 1
                    logger.warning("%s: API retornou lista vazia.",
                    municipio['codigo'],)
            except Exception as erro:
                falhas +=1
                registrar_falha(municipio,erro)
                logger.exception(
                    "Falha ao consultar %s (%s)",
                    municipio['nome'],
                    municipio['codigo'],
                )
            time.sleep(PAUSA_ENTRE_REQUISICOES)
        logger.info(
            "Fim. Municipios salvos: %s | sem dados: %s | falhas: %s",
            concluidos, sem_dados, falhas,
        )
        if falhas:
            logger.warning(
                "Consulte %s para identifar as falhas.",
                PASTA_SAIDA / "falhas_ingestao.txt",
            )
    finally:
        sessao.close()
        spark.stop()

if __name__ == "__main__":
    ingestao_infodengue()