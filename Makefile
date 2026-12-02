.PHONY: install data run test lint
install:
	pip install -r requirements-dev.txt
data:
	PYTHONPATH=src python -m lakehouse.generate --out data/landing
run: data
	PYTHONPATH=src python -m lakehouse.pipeline --config config/pipeline.yaml
test:
	pytest -q
lint:
	ruff check src tests
