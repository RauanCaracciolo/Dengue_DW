from pathlib import Path

import duckdb
from setuptools import find_namespace_packages

DIRETORIO_DW = Path("dados_dengue/dw")
ARQUIVOS_DUCKDB = DIRETORIO_DW / "dengue.duckdb"
DIRETORIO_TEMP = DIRETORIO_DW / "duckdb_temp"

MEMORIA_DUCKDB = "8GB"
NUCLEOS_DUCKDB = 4

TABELAS = {
    "dim_tempo": DIRETORIO_DW / "dimensoes/dim_tempo",
    "dim_semana": DIRETORIO_DW / "dimensoes/dim_semana",
    "dim_local": DIRETORIO_DW / "dimensoes/dim_local",
    "dim_perfil_demografico": DIRETORIO_DW / "dimensoes/dim_perfil_demografico",
    "dim_faixa_etaria": DIRETORIO_DW / "dimensoes/dim_faixa_etaria",
    "dim_comorbidades": DIRETORIO_DW / "dimensoes/dim_comorbidades",
    "dim_sintomas": DIRETORIO_DW / "dimensoes/dim_sintomas",
    "fato_notificacao": DIRETORIO_DW / "fatos/fato_notificacao",
    "fato_clima": DIRETORIO_DW / "fatos/fato_clima"
}

def criar_conexao():
    DIRETORIO_TEMP.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect(str(ARQUIVOS_DUCKDB))

    con.execute(f"SET memory_limit = '{MEMORIA_DUCKDB}'")
    con.execute(f"SET threads = {NUCLEOS_DUCKDB}")
    con.execute(f"SET temp_directory = '{DIRETORIO_TEMP.resolve()}'")
    con.execute("SET preserve_insertion_order = false")

    return con

def carregar_tabelas(con):
    for nome_tabela, diretorio in TABELAS.items():
        arquivos = list(diretorio.rglob("*.parquet"))

        if not arquivos:
            raise FileNotFoundError(f"Nenhum arquivo Parquet encontrado em {diretorio}")

        caminho_parquet = str(diretorio.resolve() / "**" / "*.parquet")

        con.execute(
            f"""
            CREATE OR REPLACE TABLE {nome_tabela} AS
            SELECT * 
            FROM read_parquet(
                '{caminho_parquet}',
                union_by_name = true
            )
            """
        )

        quantidade = con.execute(
            f"SELECT COUNT(*) FROM {nome_tabela}"
        ).fetchone()[0]

        print(
            f"Tabela {nome_tabela}:"
            f"{quantidade:,} registros carregados."
        )

def validar_tabelas(con):
    print("\nVALIDAÇÃO DAS TABELAS")

    for nome_tabela in TABELAS:
        quantidade = con.execute(
            f"SELECT COUNT(*) FROM {nome_tabela}"
        ).fetchone()[0]

        colunas = con.execute(
            f"DESCRIBE {nome_tabela}"
        ).fetchall()

        print(f"\nTabela: {nome_tabela}")
        print(f"Registros:{quantidade:,}")
        print(f"Colunas: {len(colunas)}")

def integrar_duckdb():
    con = criar_conexao()

    try:
        carregar_tabelas(con)
        validar_tabelas(con)

        print("\nIntegração com DucbDB concluída.")
    finally:
        con.close()

if __name__ == "__main__":
    integrar_duckdb()