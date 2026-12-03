from ingestao_ibge import ingestao_ibge
from ingestao_infodengue import ingestao_infodengue
from ingestao_SINAN import ingestao_sinan
def ingerir_todos():
    ingestao_ibge()
    ingestao_sinan()
    ingestao_infodengue()

if __name__ == "__name__":
    ingerir_todos()