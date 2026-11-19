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

def analisar_valores_ausentes(dados):
    print("\n" + "=" * 65)
    print("VALORES NULOS E VAZIOS NOS CAMPOS IMPORTANTES")
    print("=" * 65)

    campos = [c for c in CAMPOS_PARA_EXCLUIR if c in dados.columns]

    condicoes = {
        campo: (
            F.col(campo).isNull()
            | (F.trim(F.col(campo).cast("string")) == "")
        )
        for campo in campos
    }

    condicao_linha = reduce(or_, condicoes.values())

    expressoes = [F.count("*").alias("total_linhas")]

    for campo, condicao in condicoes.items():
        expressoes.append(
            F.sum(F.when(condicao, 1).otherwise(0)).alias(f"ausentes_{campo}")
        )

    expressoes.append(
        F.sum(F.when(condicao_linha, 1).otherwise(0)).alias("linhas_para_excluir")
    )

    resultado = dados.agg(*expressoes).first()
    total = resultado["total_linhas"]
    excluir = resultado["linhas_para_excluir"] or 0

    print(f"Total de registros: {total:,}")
    print(f"\n{'CAMPO':<20}{'AUSENTES':>18}{'PERCENTUAL':>18}")
    print("-" * 56)

    for campo in campos:
        quantidade = resultado[f"ausentes_{campo}"] or 0
        percentual = quantidade / total * 100 if total else 0
        print(f"{campo:<20}{quantidade:>18,}{percentual:>17.4f}%")

    percentual_exclusao = excluir / total * 100 if total else 0

    print("\nImpacto da exclusão pelos campos definidos:")
    print(f"Linhas que seriam excluídas: {excluir:,}")
    print(f"Linhas restantes: {total - excluir:,}")
    print(f"Percentual de exclusão: {percentual_exclusao:.4f}%")


def analisar_raca_escolaridade(dados):
    print("\n" + "=" * 65)
    print("DISTRIBUIÇÃO DOS CÓDIGOS DE RAÇA, ESCOLARIDADE E SEXO")
    print("=" * 65)

    for campo in ["CS_RACA", "CS_ESCOL_N", "CS_SEXO"]:
        if campo not in dados.columns:
            continue

        auxiliar = dados.withColumn(
            "valor_analisado",
            F.when(F.col(campo).isNull(), "<NULL>")
            .when(F.trim(F.col(campo)) == "", "<VAZIO>")
            .otherwise(F.trim(F.col(campo)))
        )

        janela = Window.partitionBy("NU_ANO")

        distribuicao = (
            auxiliar.groupBy("NU_ANO", "valor_analisado")
            .count()
            .withColumn("total_ano", F.sum("count").over(janela))
            .withColumn(
                "percentual",
                F.round(F.col("count") / F.col("total_ano") * 100, 2)
            )
            .orderBy("NU_ANO", "valor_analisado")
        )

        print(f"\nDistribuição de {campo} por ano:")
        distribuicao.show(200, truncate=False)

#Teste
if __name__ == "__main__":
    spark = iniciar_spark()
    dados = carregar_dados(spark)
    #mostrar_resumo(dados)
    #analisar_classificacoes(dados)
    #analisar_duplicatas(dados)
    analisar_valores_ausentes(dados)
    analisar_raca_escolaridade(dados)