.PHONY: install data run test lint clean

install:
	pip install -e ".[dev]"

data:
	python scripts/generate_sample_data.py --out data/raw --orders 3000

run: data
	python -m medallion.run --layer all

test:
	pytest

lint:
	ruff check . && ruff format --check .

clean:
	rm -rf data/raw data/bronze data/silver data/quarantine data/gold data/dq_results
