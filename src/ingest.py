import pandas as pd


def fetch_anp_csv(url: str) -> pd.DataFrame:
    """Baixa o CSV de preços de combustíveis da ANP e retorna como DataFrame pandas.

    A URL do arquivo mais recente pode ser obtida na página de Levantamento de
    Preços de Combustíveis do site da ANP (gov.br/anp). Os arquivos publicados
    usam separador ';' e encoding 'latin1'.
    """
    return pd.read_csv(url, sep=";", encoding="latin1")
