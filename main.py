from ingerir_todos import ingerir_todos
from criacao_dimensoes.criar_todas_dimensoes import criar_todas_dimensoes
from criacao_dimensoes.criar_todos_fatos import criar_todos_fatos
from integracao.integrar_duckdb import integrar_duckdb
from consultas.consultas import realizar_consultas
def main():
    #Ingestão de dados
    ingerir_todos()
    #Criação de dimensões
    criar_todas_dimensoes()
    #Criaão de fatos
    criar_todos_fatos()
    #Criar o DW no duckdb
    integrar_duckdb()
    #Realizar consultas
    realizar_consultas()

if __name__ == "__main__":
    main()