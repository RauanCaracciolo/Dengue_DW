from criacao_dimensoes.criar_dim_comorbidades import criar_dim_comorbidades
from criacao_dimensoes.criar_dim_faixa_etaria import criar_dim_faixa_etaria
from criacao_dimensoes.criar_dim_local import criar_dim_local
from criacao_dimensoes.criar_dim_perfil_demografico import criar_dim_perfil_demografico
from criacao_dimensoes.criar_dim_semana import criar_dim_semana
from criacao_dimensoes.criar_dim_sintomas import criar_dim_sintomas
from criacao_dimensoes.criar_dim_tempo import criar_dim_tempo

def criar_todas_dimensoes():
    criar_dim_comorbidades()
    criar_dim_faixa_etaria()
    criar_dim_local()
    criar_dim_perfil_demografico()
    criar_dim_sintomas()
    criar_dim_semana()
    criar_dim_tempo()


if __name__ == "__main__":
    criar_todas_dimensoes()