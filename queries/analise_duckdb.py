import duckdb

con = duckdb.connect()
con.execute("INSTALL delta; LOAD delta;")
con.execute("""
    SET s3_endpoint='localhost:9000';
    SET s3_access_key_id='minioadmin';
    SET s3_secret_access_key='minioadmin';
    SET s3_use_ssl=false;
    SET s3_url_style='path';
""")

df = con.execute("""
    SELECT
        strftime(mes, '%Y-%m') AS mes,
        uf,
        produto,
        preco_medio_mensal,
        maior_preco - menor_preco AS amplitude
    FROM delta_scan('s3://lakehouse/gold/preco_mensal_uf')
    WHERE produto = 'GASOLINA COMUM'
      AND uf IN ('SP', 'RJ', 'MG', 'DF')
    ORDER BY mes DESC, preco_medio_mensal DESC
    LIMIT 20
""").df()

print(df)
