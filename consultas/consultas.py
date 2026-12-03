
from pathlib import Path

import duckdb
import pandas as pd
import matplotlib.pyplot as plt


DIRETORIO_PROJETO = Path(__file__).resolve().parents[1]
ARQUIVO_DUCKDB = DIRETORIO_PROJETO / "dados_dengue/dw/dengue.duckdb"

DIRETORIO_RESULTADOS = DIRETORIO_PROJETO / "resultados_consultas"
DIRETORIO_TABELAS = DIRETORIO_RESULTADOS / "tabelas"
DIRETORIO_GRAFICOS = DIRETORIO_RESULTADOS / "graficos"


def criar_conexao():
    return duckdb.connect(str(ARQUIVO_DUCKDB), read_only=True)


def preparar_diretorios():
    DIRETORIO_TABELAS.mkdir(parents=True, exist_ok=True)
    DIRETORIO_GRAFICOS.mkdir(parents=True, exist_ok=True)


def salvar_resultado(df, nome):
    caminho = DIRETORIO_TABELAS / f"{nome}.csv"
    df.to_csv(caminho, index=False, encoding="utf-8-sig")
    print(f"Resultado salvo: {caminho}")


def salvar_grafico(nome):
    caminho = DIRETORIO_GRAFICOS / f"{nome}.png"
    plt.tight_layout()
    plt.savefig(caminho, dpi=160, bbox_inches="tight")
    plt.close()
    print(f"Gráfico salvo: {caminho}")


def consulta_01_rollup(con):
    df = con.execute("""
        SELECT
            t.Ano_Civil,
            t.Mes,
            t.Mes_Escrito,
            SUM(f.Quantidade_Notificacoes) AS Total_Notificacoes
        FROM fato_notificacao f
        INNER JOIN dim_tempo t
            ON f.Tempo_ID = t.Tempo_ID
        GROUP BY
            t.Ano_Civil,
            t.Mes,
            t.Mes_Escrito
        ORDER BY
            t.Ano_Civil,
            t.Mes
    """).fetchdf()

    salvar_resultado(df, "consulta_01_rollup")

    df["Periodo"] = pd.to_datetime(
        df["Ano_Civil"].astype(str) + "-" +
        df["Mes"].astype(str).str.zfill(2) + "-01"
    )

    plt.figure(figsize=(14, 6))
    plt.plot(
        df["Periodo"],
        df["Total_Notificacoes"],
        marker="o",
        markersize=3
    )
    plt.title("Evolução mensal das notificações de dengue")
    plt.xlabel("Período")
    plt.ylabel("Total de notificações")
    plt.grid(True, alpha=0.3)
    plt.xticks(rotation=45)

    salvar_grafico("consulta_01_rollup")

    print("\nCONSULTA 01 - ROLL-UP")
    print(f"Total de registros: {len(df):,}")
    print(df.head(12).to_string(index=False))

    return df


def consulta_02_drill_down(con):
    anual = con.execute("""
        SELECT
            t.Ano_Civil,
            SUM(f.Casos_Confirmados) AS Casos_Confirmados
        FROM fato_notificacao f
        INNER JOIN dim_tempo t
            ON f.Tempo_ID = t.Tempo_ID
        GROUP BY t.Ano_Civil
        ORDER BY t.Ano_Civil
    """).fetchdf()

    salvar_resultado(anual, "consulta_02_ano")

    if anual.empty or anual["Casos_Confirmados"].sum() == 0:
        print("\nCONSULTA 02 - DRILL-DOWN")
        print("Não existem casos confirmados para aprofundar a análise.")
        return {}

    ano_pico = int(
        anual.loc[anual["Casos_Confirmados"].idxmax(), "Ano_Civil"]
    )

    semestre = con.execute("""
        SELECT
            t.Ano_Civil,
            t.Semestre,
            SUM(f.Casos_Confirmados) AS Casos_Confirmados
        FROM fato_notificacao f
        INNER JOIN dim_tempo t
            ON f.Tempo_ID = t.Tempo_ID
        WHERE t.Ano_Civil = ?
        GROUP BY
            t.Ano_Civil,
            t.Semestre
        ORDER BY t.Semestre
    """, [ano_pico]).fetchdf()

    salvar_resultado(semestre, "consulta_02_semestre")

    semestre_pico = int(
        semestre.loc[semestre["Casos_Confirmados"].idxmax(), "Semestre"]
    )

    trimestre = con.execute("""
        SELECT
            t.Ano_Civil,
            t.Semestre,
            t.Trimestre,
            SUM(f.Casos_Confirmados) AS Casos_Confirmados
        FROM fato_notificacao f
        INNER JOIN dim_tempo t
            ON f.Tempo_ID = t.Tempo_ID
        WHERE
            t.Ano_Civil = ?
            AND t.Semestre = ?
        GROUP BY
            t.Ano_Civil,
            t.Semestre,
            t.Trimestre
        ORDER BY t.Trimestre
    """, [ano_pico, semestre_pico]).fetchdf()

    salvar_resultado(trimestre, "consulta_02_trimestre")

    trimestre_pico = int(
        trimestre.loc[trimestre["Casos_Confirmados"].idxmax(), "Trimestre"]
    )

    mes = con.execute("""
        SELECT
            t.Ano_Civil,
            t.Trimestre,
            t.Mes,
            t.Mes_Escrito,
            SUM(f.Casos_Confirmados) AS Casos_Confirmados
        FROM fato_notificacao f
        INNER JOIN dim_tempo t
            ON f.Tempo_ID = t.Tempo_ID
        WHERE
            t.Ano_Civil = ?
            AND t.Trimestre = ?
        GROUP BY
            t.Ano_Civil,
            t.Trimestre,
            t.Mes,
            t.Mes_Escrito
        ORDER BY t.Mes
    """, [ano_pico, trimestre_pico]).fetchdf()

    salvar_resultado(mes, "consulta_02_mes")

    mes_pico = int(
        mes.loc[mes["Casos_Confirmados"].idxmax(), "Mes"]
    )

    dia = con.execute("""
        SELECT
            t.Data_Completa,
            SUM(f.Casos_Confirmados) AS Casos_Confirmados
        FROM fato_notificacao f
        INNER JOIN dim_tempo t
            ON f.Tempo_ID = t.Tempo_ID
        WHERE
            t.Ano_Civil = ?
            AND t.Mes = ?
        GROUP BY t.Data_Completa
        ORDER BY t.Data_Completa
    """, [ano_pico, mes_pico]).fetchdf()

    salvar_resultado(dia, "consulta_02_dia")

    meses_ano = con.execute("""
        SELECT
            t.Ano_Civil,
            t.Mes,
            t.Mes_Escrito,
            SUM(f.Casos_Confirmados) AS Casos_Confirmados
        FROM fato_notificacao f
        INNER JOIN dim_tempo t
            ON f.Tempo_ID = t.Tempo_ID
        WHERE t.Ano_Civil = ?
        GROUP BY
            t.Ano_Civil,
            t.Mes,
            t.Mes_Escrito
        ORDER BY t.Mes
    """, [ano_pico]).fetchdf()

    salvar_resultado(meses_ano, "consulta_02_meses_ano_pico")

    plt.figure(figsize=(12, 6))
    plt.bar(
        meses_ano["Mes_Escrito"],
        meses_ano["Casos_Confirmados"]
    )
    plt.title(f"Casos confirmados de dengue por mês em {ano_pico}")
    plt.xlabel("Mês")
    plt.ylabel("Casos confirmados")
    plt.xticks(rotation=45)
    plt.grid(axis="y", alpha=0.3)

    salvar_grafico("consulta_02_drill_down")

    print("\nCONSULTA 02 - DRILL-DOWN")
    print(f"Ano com maior número de casos: {ano_pico}")
    print(f"Semestre com maior número de casos: {semestre_pico}")
    print(f"Trimestre com maior número de casos: {trimestre_pico}")
    print(f"Mês com maior número de casos: {mes_pico}")

    print("\nAgregação anual:")
    print(anual.to_string(index=False))

    print("\nAgregação por semestre do ano selecionado:")
    print(semestre.to_string(index=False))

    print("\nAgregação por trimestre do semestre selecionado:")
    print(trimestre.to_string(index=False))

    print("\nAgregação por mês do trimestre selecionado:")
    print(mes.to_string(index=False))

    print("\nAgregação diária do mês selecionado:")
    print(dia.to_string(index=False))

    return {
        "ano": anual,
        "semestre": semestre,
        "trimestre": trimestre,
        "mes": mes,
        "dia": dia,
        "meses_ano": meses_ano
    }


def gerar_grafico_perfil(df, coluna, titulo, nome):
    dados = df.sort_values("Total_Casos_Confirmados", ascending=True)

    altura = max(5, len(dados) * 0.55)

    fig, ax = plt.subplots(figsize=(11, altura))

    barras = ax.barh(
        dados[coluna].astype(str),
        dados["Total_Casos_Confirmados"]
    )

    ax.set_title(titulo)
    ax.set_xlabel("Casos confirmados")
    ax.set_ylabel("Categoria")
    ax.grid(axis="x", alpha=0.3)

    limite = dados["Total_Casos_Confirmados"].max()

    if pd.notna(limite) and limite > 0:
        ax.set_xlim(0, limite * 1.35)

    for barra, total, percentual in zip(
        barras,
        dados["Total_Casos_Confirmados"],
        dados["Participacao_Percentual"]
    ):
        ax.text(
            barra.get_width() + limite * 0.02,
            barra.get_y() + barra.get_height() / 2,
            f"{total:,.0f} ({percentual:.1f}%)",
            va="center"
        )

    salvar_grafico(nome)



def consulta_03_slice(con):
    consultas = [
        (
            "sexo",
            "Sexo",
            "dim_perfil_demografico",
            "p",
            "Distribuição de casos confirmados por sexo em São Carlos"
        ),
        (
            "raca_cor",
            "Raca_Cor",
            "dim_perfil_demografico",
            "p",
            "Distribuição de casos confirmados por raça/cor em São Carlos"
        ),
        (
            "escolaridade",
            "Escolaridade",
            "dim_perfil_demografico",
            "p",
            "Distribuição de casos confirmados por escolaridade em São Carlos"
        ),
        (
            "faixa_etaria",
            "Faixa_Etaria",
            "dim_faixa_etaria",
            "fa",
            "Distribuição de casos confirmados por faixa etária em São Carlos"
        )
    ]

    resultados = {}

    for nome, coluna, dimensao, alias, titulo in consultas:
        if dimensao == "dim_perfil_demografico":
            juncoes = """
                INNER JOIN dim_perfil_demografico p
                    ON f.Perfil_Demografico_ID = p.Perfil_Demografico_ID
            """
        else:
            juncoes = """
                INNER JOIN dim_faixa_etaria fa
                    ON f.Faixa_Etaria_ID = fa.Faixa_Etaria_ID
            """

        df = con.execute(f"""
            SELECT
                {alias}.{coluna} AS Categoria,
                SUM(f.Casos_Confirmados) AS Total_Casos_Confirmados,
                ROUND(
                    100.0 * SUM(f.Casos_Confirmados) /
                    NULLIF(SUM(SUM(f.Casos_Confirmados)) OVER (), 0),
                    2
                ) AS Participacao_Percentual
            FROM fato_notificacao f
            INNER JOIN dim_local l
                ON f.Local_ID = l.Local_ID
            {juncoes}
            WHERE l.Municipio_Nome = ?
            GROUP BY {alias}.{coluna}
            ORDER BY Total_Casos_Confirmados DESC
        """, ["São Carlos"]).fetchdf()

        salvar_resultado(df, f"consulta_03_{nome}")

        gerar_grafico_perfil(
            df,
            "Categoria",
            titulo,
            f"consulta_03_{nome}"
        )

        resultados[nome] = df

        print(f"\nCONSULTA 03 - SLICE: {nome.upper()}")
        print(df.to_string(index=False))

    total = con.execute("""
        SELECT SUM(f.Casos_Confirmados)
        FROM fato_notificacao f
        INNER JOIN dim_local l
            ON f.Local_ID = l.Local_ID
        WHERE l.Municipio_Nome = ?
    """, ["São Carlos"]).fetchone()[0]

    print(f"\nTotal de casos confirmados em São Carlos: {total:,.0f}")

    return resultados


def consulta_04_pivot(con):
    df = con.execute("""
        WITH municipios AS (
            SELECT
                Local_ID,
                SUM(Casos_Confirmados) AS Total_Casos
            FROM fato_notificacao
            GROUP BY Local_ID
            ORDER BY Total_Casos DESC
            LIMIT 10
        )
        SELECT
            t.Ano_Civil,
            l.Municipio_Nome,
            SUM(f.Casos_Confirmados) AS Casos_Confirmados
        FROM fato_notificacao f
        INNER JOIN dim_tempo t
            ON f.Tempo_ID = t.Tempo_ID
        INNER JOIN dim_local l
            ON f.Local_ID = l.Local_ID
        INNER JOIN municipios m
            ON f.Local_ID = m.Local_ID
        GROUP BY
            t.Ano_Civil,
            l.Municipio_Nome
        ORDER BY
            t.Ano_Civil,
            l.Municipio_Nome
    """).fetchdf()

    tabela_pivot = df.pivot_table(
        index="Municipio_Nome",
        columns="Ano_Civil",
        values="Casos_Confirmados",
        aggfunc="sum",
        fill_value=0
    )

    salvar_resultado(
        tabela_pivot.reset_index(),
        "consulta_04_pivot"
    )

    plt.figure(figsize=(14, 7))

    plt.imshow(
        tabela_pivot.values,
        aspect="auto",
        interpolation="nearest",
        cmap="YlOrRd"
    )

    plt.colorbar(label="Casos confirmados")
    plt.title("Casos confirmados por ano nos 10 municípios com mais registros")
    plt.xlabel("Ano")
    plt.ylabel("Município")

    plt.yticks(
        range(len(tabela_pivot.index)),
        tabela_pivot.index
    )

    plt.xticks(
        range(len(tabela_pivot.columns)),
        tabela_pivot.columns,
        rotation=45
    )

    salvar_grafico("consulta_04_pivot")

    print("\nCONSULTA 04 - PIVOT")
    print(tabela_pivot.to_string())

    return tabela_pivot


def consulta_05_drill_across(con):
    df = con.execute("""
        WITH notificacoes_semanais AS (
            SELECT
                f.Local_ID,
                t.Semana_ID,
                SUM(f.Casos_Confirmados) AS Casos_Confirmados
            FROM fato_notificacao f
            INNER JOIN dim_tempo t
                ON f.Tempo_ID = t.Tempo_ID
            GROUP BY
                f.Local_ID,
                t.Semana_ID
        ),
        clima_semanal AS (
            SELECT
                Local_ID,
                Semana_ID,
                AVG(Umidade_Media) AS Umidade_Media,
                AVG(Temp_Media) AS Temp_Media
            FROM fato_clima
            GROUP BY
                Local_ID,
                Semana_ID
        )
        SELECT
            c.Local_ID,
            l.Municipio_Nome,
            c.Semana_ID,
            s.Semana_SE,
            COALESCE(n.Casos_Confirmados, 0) AS Casos_Confirmados,
            c.Umidade_Media,
            c.Temp_Media
        FROM clima_semanal c
        INNER JOIN dim_local l
            ON c.Local_ID = l.Local_ID
        INNER JOIN dim_semana s
            ON c.Semana_ID = s.Semana_ID
        LEFT JOIN notificacoes_semanais n
            ON c.Local_ID = n.Local_ID
            AND c.Semana_ID = n.Semana_ID
        ORDER BY
            c.Local_ID,
            c.Semana_ID
    """).fetchdf()

    salvar_resultado(df, "consulta_05_drill_across")

    print("\nCONSULTA 05 - DRILL-ACROSS")
    print(f"Registros integrados: {len(df):,}")
    print(df.head().to_string(index=False))

    return df


def calcular_spearman(con):
    df = con.execute("""
        WITH notificacoes_semanais AS (
            SELECT
                f.Local_ID,
                t.Semana_ID,
                SUM(f.Casos_Confirmados) AS Casos_Confirmados
            FROM fato_notificacao f
            INNER JOIN dim_tempo t
                ON f.Tempo_ID = t.Tempo_ID
            GROUP BY
                f.Local_ID,
                t.Semana_ID
        ),
        base AS (
            SELECT
                c.Local_ID,
                COALESCE(n.Casos_Confirmados, 0) AS Casos_Confirmados,
                c.Umidade_Media,
                c.Temp_Media
            FROM fato_clima c
            LEFT JOIN notificacoes_semanais n
                ON c.Local_ID = n.Local_ID
                AND c.Semana_ID = n.Semana_ID
            WHERE
                c.Umidade_Media IS NOT NULL
                AND c.Temp_Media IS NOT NULL
        ),
        postos AS (
            SELECT
                Local_ID,
                Casos_Confirmados,
                Umidade_Media,
                Temp_Media,

                RANK() OVER (
                    PARTITION BY Local_ID
                    ORDER BY Casos_Confirmados
                ) +
                (
                    COUNT(*) OVER (
                        PARTITION BY Local_ID, Casos_Confirmados
                    ) - 1
                ) / 2.0 AS Posto_Casos,

                RANK() OVER (
                    PARTITION BY Local_ID
                    ORDER BY Umidade_Media
                ) +
                (
                    COUNT(*) OVER (
                        PARTITION BY Local_ID, Umidade_Media
                    ) - 1
                ) / 2.0 AS Posto_Umidade,

                RANK() OVER (
                    PARTITION BY Local_ID
                    ORDER BY Temp_Media
                ) +
                (
                    COUNT(*) OVER (
                        PARTITION BY Local_ID, Temp_Media
                    ) - 1
                ) / 2.0 AS Posto_Temperatura

            FROM base
        )
        SELECT
            p.Local_ID,
            l.Municipio_Nome,
            COUNT(*) AS Semanas_Analisadas,
            CORR(Posto_Casos, Posto_Umidade) AS Spearman_Umidade,
            CORR(Posto_Casos, Posto_Temperatura) AS Spearman_Temperatura
        FROM postos p
        INNER JOIN dim_local l
            ON p.Local_ID = l.Local_ID
        GROUP BY
            p.Local_ID,
            l.Municipio_Nome
        HAVING COUNT(*) >= 30
        ORDER BY p.Local_ID
    """).fetchdf()

    salvar_resultado(df, "spearman_municipios")

    print("\nANÁLISE DE SPEARMAN")
    print(f"Municípios analisados: {len(df):,}")

    for coluna in ["Spearman_Umidade", "Spearman_Temperatura"]:
        validos = df[coluna].dropna()

        print(f"\n{coluna}")
        print(f"Municípios com coeficiente calculado: {len(validos):,}")
        print(f"Municípios sem coeficiente calculável: {df[coluna].isna().sum():,}")

        if not validos.empty:
            print(f"Média: {validos.mean():.4f}")
            print(f"Mediana: {validos.median():.4f}")
            print(f"Mínimo: {validos.min():.4f}")
            print(f"Máximo: {validos.max():.4f}")
            print(f"Positivos: {(validos > 0).sum():,}")
            print(f"Negativos: {(validos < 0).sum():,}")
            print(f"Próximos de zero: {(validos.abs() < 0.1).sum():,}")

    for coluna, titulo, arquivo in [
        (
            "Spearman_Umidade",
            "Correlação de Spearman: casos confirmados e umidade",
            "spearman_umidade"
        ),
        (
            "Spearman_Temperatura",
            "Correlação de Spearman: casos confirmados e temperatura",
            "spearman_temperatura"
        )
    ]:
        valores = df[coluna].dropna()

        if valores.empty:
            print(f"\nNão existem valores válidos para {coluna}.")
            continue

        plt.figure(figsize=(10, 6))

        plt.hist(
            valores,
            bins=30,
            range=(-1, 1),
            edgecolor="black"
        )

        plt.axvline(
            0,
            linestyle="--",
            label="Ausência de associação monotônica"
        )

        plt.axvline(
            valores.median(),
            linestyle=":",
            label=f"Mediana: {valores.median():.2f}"
        )

        plt.title(titulo)
        plt.xlabel("Coeficiente de Spearman")
        plt.ylabel("Quantidade de municípios")
        plt.xlim(-1, 1)
        plt.grid(axis="y", alpha=0.3)
        plt.legend()

        salvar_grafico(arquivo)

    return df


def realizar_consultas():
    preparar_diretorios()
    con = criar_conexao()

    try:
        consulta_01_rollup(con)
        consulta_02_drill_down(con)
        consulta_03_slice(con)
        consulta_04_pivot(con)
        consulta_05_drill_across(con)
        calcular_spearman(con)

        print("\nTodas as consultas foram executadas.")

    finally:
        con.close()


if __name__ == "__main__":
    realizar_consultas()
