"""Esse arquivo se trata em uma exploração inicial de dados do SINAN,
    servindo para auxilio na tomada de decisões baseadas em números,
    algumas decisões já foram tomadas previamente e serão documentadas no PDF do trabalho.
"""
import gc
from functools import reduce
from operator import or_
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from sqlalchemy import false

#Necessário rodar anteriormente a ingestão, usamos arquivos locais.
PASTA_DADOS = Path("dados_dengue") / "sinan"

MEMORIA_SPARK = "10g"
NUCLEOS_SPARK = 6

#Regra definida para o projeto : Classificações que significam "CASO CONFIRMADO"
CLASSIFICACOES_CONFIRMADAS = ["1", "2", "3", "4", "10", "11"]

#Campos cuja ausência foi definida como motivo para excluir a linha.
CAMPOS_PARA_EXCLUIR = [
    "TP_NOT",
    "DT_NOTIFIC",
    "SEM_NOT",
    "NU_ANO",
    "ID_MUNICIP",
    "CLASSI_FIN",
    "NU_IDADE_N",
    "CS_SEXO"
]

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

def carregar_dados(spark):
    """Lê todos os anos que já foram gravados localmente"""
    pastas_anos = sorted(PASTA_DADOS.glob("ano=*"))

    pastas_validas = [
        pasta for pasta in pastas_anos
        if pasta.is_dir() and (pasta /"_SUCCESS").exists()
    ]
    if not pastas_validas:
        raise FileNotFoundError(f"Nenhum Parquet conluído foi encontrado em {PASTA_DADOS.resolve()}."
                                "Execute primeiro o arquivo ingestao_SINAN.py.")

    caminhos = [str(pasta) for pasta in pastas_validas]

    print(f"Anos encontrados: {len(caminhos)}")
    print("Pastas:",", ".join(pasta.name for pasta in pastas_validas))

    return (
        spark.read
        .option("mergedSchema", "true")
        .parquet(*caminhos)
    )

def mostrar_resumo(dados):
    print("\n" + "=" * 65)
    print("VISÂO GERAL DA BASE")
    print("=" * 65)

    total = dados.count()
    print(f"Total de registros: {total:,}")
    print(f"Quantidade de colunas: {len(dados.columns)}")
    print("\nEstrutura dos dados:")
    dados.printSchema()
    print("\nRegistros por ano: ")
    (
        dados.groupBy("NU_ANO")
        .count()
        .orderBy("NU_ANO")
        .show(30, truncate=False)
    )

def analisar_classificacoes(dados):
    print("\n" + "=" * 65)
    print("CLASSIFICAÇÃO FINAL POR ANO")
    print("=" * 65)

    (
        dados.groupBy("NU_ANO", "CLASSI_FIN")
        .count()
        .orderBy("NU_ANO", "CLASSI_FIN")
        .show(200, truncate=False)
    )

    confirmados = dados.filter(
        F.trim(F.col("CLASSI_FIN")).isin(CLASSIFICACOES_CONFIRMADAS)
    )
    print("\nCasos classificados como confirmados pela regra do projeto:")
    (
        confirmados.groupBy("NU_ANO")
        .count()
        .orderBy("NU_ANO")
        .show(30, truncate = False)
    )
    print(f"Total seguindo a regra definida: {confirmados.count():,}")

def analisar_duplicatas(dados):
    print("\n" + "=" * 65)
    print("REGISTROS MARCADOS COMO DUPLICADOS")
    print("=" * 65)

    duplicados = dados.filter(
        F.trim(F.col("NDUPLIC_N")) == "2"
    )

    (
        duplicados.groupBy("NU_ANO")
        .count()
        .orderBy("NU_ANO")
        .show(30, truncate = False)
    )
    total =  dados.count()
    quantidade = duplicados.count()
    percentual = quantidade / total * 100 if total else 0

    print(f"Total de registros: {total:,}")
    print(f"Duplicados sinalizados: {quantidade:,}")
    print(f"Percentual: {percentual:.4f}%")
#Teste
if __name__ == "__main__":
    spark = iniciar_spark()
    dados = carregar_dados(spark)
    #mostrar_resumo(dados)
    #analisar_classificacoes(dados)
    analisar_duplicatas(dados)