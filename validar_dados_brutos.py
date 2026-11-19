import logging
from pathlib import Path
from functools import reduce

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

PASTA_DADOS = Path("dados_dengue")
PASTA_SINAN = PASTA_DADOS / "sinan"
PASTA_INFODENGUE = PASTA_DADOS / "infodengue"
PASTA_IBGE = PASTA_DADOS / "ibge" / "municipios"

MEMORIA_SPARK = "10g"
NUCLEOS_SPARK = 6

LIMITE_AMOSTRA = None

CHAVE_INFODENGUE = ["geocode", "SE", "Localidade_id"]

logging.basicConfig(
    level=logging.INFO,
    format="%s(asctime)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

def criar_spark():
    spark = (
        SparkSession.builder
        .appName("ValidacaoDadosBrutosDengue")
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

def listar_particoes_concluidas(pasta, prefixo):
    if not pasta.exists():
        raise FileNotFoundError(f"Pasta não encontrada: {pasta}")
    return sorted(
        caminho for caminho in pasta.glob(f"{prefixo}=*")
        if caminho.is_dir() and (caminho / "_SUCCESS").exists()
    )

def limitar(dados):
    return dados.limit(LIMITE_AMOSTRA) if LIMITE_AMOSTRA else dados

def carregar_sinan(spark):
    particoes = listar_particoes_concluidas(PASTA_SINAN, "ano")
    if not particoes:
        raise FileNotFoundError("Nenhuma partição do SINAN concluída foi encontrada.")

    logger.info("Partições SINAN encontradas: %s", len(particoes))
    return limitar(
        spark.read.option("mergeSchema", "true").parquet(
            *[str(p) for p in particoes]
        )
    )
def carregar_infodengue(spark):
    particoes = listar_particoes_concluidas(PASTA_INFODENGUE, "municipio")
    if not particoes:
        raise FileNotFoundError("Nenhuma partição InfoDengue concluída foi encontrada.")
    logger.info("Partições InfoDengue encontradas: %s", len(particoes))
    return limitar(
        spark.read.option("mergeSchema", "true").parquet(
            *[str(p) for p in particoes]
        )
    )

def carregar_ibge(spark):
    if not PASTA_IBGE.exists():
        raise FileNotFoundError(f"Parquet do IBGE não encontrado: {PASTA_IBGE}")
    return spark.read.parquet(str(PASTA_IBGE))

def contar_registros(dados, nome):
    total = dados.count()
    print(f"{nome}: {total:,} registros".replace(",","."))

def imprimir_distribuicao(dados, coluna, titulo):
    if coluna not in dados.columns:
        print(f"\n{titulo}: coluna '{coluna}' não encontrada.")
        return

    print(f"\n{titulo}")
    (
        dados.groupBy(F.col(coluna).cast("string").alias(coluna))
        .count()
        .orderBy(coluna)
        .show(100, truncate=False)
    )

def analisar_nulos(dados, nome):
    tipos = dict(dados.dtypes)
    expressoes = []

    for coluna in dados.columns:
        valor = F.col(coluna)
        condicao = valor.isNull()

        if tipos.get(coluna) == "string":
            condicao = condicao | (F.trim(valor) == "")
        expressoes.append(
            F.sum(F.when(condicao, 1).otherwise(0)).alias(coluna)
        )

    resultado = dados.agg(*expressoes).first().asDict()
    total = dados.count()

    print(f"\nVALORES AUSENTES - {nome} (NULL ou vazio)")
    ausentes = [
        (coluna, int(qtd or 0))
        for coluna, qtd in resultado.items()
        if(qtd or 0) > 0
    ]
    ausentes.sort(key=lambda item: item[1], reverse=True)

    if not ausentes:
        print("Nenhum valor NULL ou vazio.")
        return

    for coluna, qtd in ausentes:
        percentual = qtd / total * 100 if total else 0
        print(f"{coluna:25} {qtd:>12,} ({percentual:6.2f}%)".replace(",","."))

def contar_chaves_duplicadas(dados, chave, nome):
    ausentes = [c for c in chave if c not in dados.columns]
    if ausentes:
        print(f"\n{nome}: não foi possível avaliar; faltam {ausentes}.")
        return
    base = dados.select(*chave)
    completa = reduce(
        lambda a, b: a & b,
        [F.col(c).isNotNull() for c in chave],
    )
    grupos = (
        base.filter(completa)
        .groupby(*chave)
        .count()
        .filter(F.col("count")>1)
    )

    qtd_grupos = grupos.count()
    qtd_linhas = grupos.agg(F.sum("count").alias("total")).first()["total"] or 0

    print(f"\nDUPLICIDADES - {nome}")
    print(f"Chave: {', '.join(chave)}")
    print(f"Gruos repetidos: {qtd_grupos:,}")
    print(f"Registros nesses grupos: {qtd_linhas:,}")

    if qtd_grupos:
        grupos.orderBy(F.desc("count")).show(10, truncate = False)

def analisar_duplicidade_exata_sinan(dados):
    representacao = F.to_json(
        F.struct(*[F.col(c).alias(c) for c in dados.columns])
    )
    hashes = dados.select(F.sha2(representacao, 256).alias("hash"))
    grupos = (
        hashes.groupBy("hash")
        .count()
        .filter(F.col("count") > 1)
    )

    qtd_grupos = grupos.count()
    qtd_linhas = grupos.agg(F.sum("count").alias("total")).first()["total"] or 0

    print("\nDUPLICIDADE EXATA -SINAN")
    print(f"Grupos de linhas integralmente repetidas: {qtd_grupos:,}")
    print(f"Registros envolvidos: {qtd_linhas:,}")

def normalizar_codigo(coluna):
    return F.regexp_replace(
        F.trim(F.col(coluna).cast("string")),
        r"[^0-9]",
        "",
    )

def analisar_codigos_municipais(sinan, infodengue, ibge):
    print("\nCORRESPONDÊNCIA DOS CÓDIGOS MUNICIPAIS")

    obrigatorias_ibge = ["codigo_municipio", "nome_municipio", "sigla_uf"]
    faltantes = [c for c in obrigatorias_ibge if c not in ibge.columns]
    if faltantes:
        print(f"Colunas esperadas ausentes no IBGE: {faltantes}")
        return
    codigos_ibge =(
        ibge.select(
            F.trim(F.col("codigo_municipio").cast("string")).alias("codigo")
    )
    .filter((F.col("codigo").isNotNull()) & (F.col("codigo")!= ""))
    .distinct()
    )
    print(f"Códigos distintos no IBGE: {codigos_ibge.count():,}")

    if "geocode" in infodengue.columns:
        codigos_info = (
            infodengue.select(
                F.trim(F.col("geocode").cast("string")).alias("codigo")
            )
            .filter(F.col("codigo").isNotNull() & (F.col("codigo")!= "")).distinct()
        )
        sem_ibge = codigos_info.join(codigos_ibge, on="codigo",how="left_anti")

        print("\nINFODENGUE X IBGE")
        print(f"Códigos distintos no InfoDengue: {codigos_info.count():,}")
        print(f"Códigos sem correspondência exata: {sem_ibge.count():,}")

        if sem_ibge.limit(1).count():
            sem_ibge.show(20, truncate=False)

    if "ID_MUNICIP" in sinan.columns:
        codigos_sinan = (
            sinan.select(
                F.trim(F.col("ID_MUNICIP").cast("string")).alias("original")
            )
            .filter(
                F.col("original").isNotNull() & (F.col("original") != "")
            )
            .distinct()
        )
        exatos = codigos_sinan.select(F.col("original"), 7, "0").alias("codigo")
        sem_exato = exatos.join(
            codigos_ibge, on = "codigo", how="left_anti"
        )
        preenchidos = codigos_sinan.select(
            F.lpad(normalizar_codigo("original"), 7, "0").alias("codigo")
        ).distinct()
        sem_preenchimento = preenchidos.join(
            codigos_ibge, on="codigo", how = "left_anti"
        )
        print("\nSINAN X IBGE (ID_MUNICIP)")
        print(f"Códigos distintos no SINAN: {codigos_sinan.count():,}")
        print(f"Sem correspondência exata: {sem_exato.count():,}")
        print(f"Sem correspondência após preenchimento à esquerda: {sem_preenchimento.count():,}")

        if sem_exato.limit(1).count():
            print("Exemplos sem correspondência exata:")
            sem_exato.show(20, truncate=False)


def main():
    spark = criar_spark()

    try:
        logger.info("Carregando Parquets das três fontes.")
        sinan = carregar_sinan(spark)
        infodengue = carregar_infodengue(spark)
        ibge = carregar_ibge(spark)

        print("\n" + "=" * 68)
        print("1. QUANTIDADE DE REGISTROS")
        print("=" * 68)
        contar_registros(sinan, "SINAN")
        contar_registros(infodengue, "INFODENGUE")
        contar_registros(ibge, "IBGE")

        print("\n" + "=" * 68)
        print("2. DISTRIBUIÇÃO TEMPORAL")
        print("=" * 68)
        imprimir_distribuicao(sinan, "NU_ANO", "SINAN POR ANO")
        imprimir_distribuicao(
            infodengue, "SE", "INFODENGUE POR SEMANA EPIDEMIOLÓGICA"
        )

        if "data_ini_SE" in infodengue.columns:
            print("\nPERÍODO DO INFODENGUE")
            infodengue.select(
                F.min("data_ini_SE").alias("data_inicial"),
                F.max("data_ini_SE").alias("data_final"),
            ).show(truncate=False)

        print("\n" + "=" * 68)
        print("3. VALORES AUSENTES")
        print("=" * 68)
        analisar_nulos(sinan, "SINAN")
        analisar_nulos(infodengue, "INFODENGUE")
        analisar_nulos(ibge, "IBGE")

        print("\n" + "=" * 68)
        print("4. DUPLICIDADES")
        print("=" * 68)
        analisar_duplicidade_exata_sinan(sinan)
        contar_chaves_duplicadas(
            infodengue,
            CHAVE_INFODENGUE,
            "InfoDengue: município + semana + localidade",
        )
        contar_chaves_duplicadas(
            ibge,
            ["codigo_municipio"],
            "IBGE: código municipal",
        )

        print("\n" + "=" * 68)
        print("5. CORRESPONDÊNCIA GEOGRÁFICA")
        print("=" * 68)
        analisar_codigos_municipais(sinan, infodengue, ibge)

        print("\nDiagnóstico concluído. Nenhum dado foi modificado.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()