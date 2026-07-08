JUPYTER = docker compose exec jupyter

.PHONY: up down bronze silver gold run duckdb logs

up:
	docker compose up -d

down:
	docker compose down

# Uso: make bronze URL=<URL_CSV_ANP>
bronze:
	$(JUPYTER) python src/bronze.py $(URL)

silver:
	$(JUPYTER) python src/silver.py

gold:
	$(JUPYTER) python src/gold.py

# Uso: make run URL=<URL_CSV_ANP>
run: bronze silver gold

duckdb:
	python3 queries/analise_duckdb.py

logs:
	docker compose logs -f
