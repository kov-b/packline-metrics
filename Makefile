PYTHON ?= python3

.PHONY: test bench

test:
	$(PYTHON) -m pytest -q

bench:
	$(PYTHON) -m src.packline.spark_warehouse \
		--rows 100000 \
		--metrics metrics/spark-warehouse.json
