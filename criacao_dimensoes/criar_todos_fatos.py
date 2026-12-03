from criacao_dimensoes.criar_fato_clima import criar_fato_clima
from criacao_dimensoes.criar_fato_notificacao import  criar_fato_notificacao
def criar_todos_fatos():
    criar_fato_clima()
    criar_fato_notificacao()

if __name__ == "__name__":
    criar_todos_fatos()