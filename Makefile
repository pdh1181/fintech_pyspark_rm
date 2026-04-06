.PHONY: help run run-all test clean
DATE ?= $(shell date +%Y-%m-%d)
ENV  ?= dev
JOB  ?= rm_08_ecl_calculation
help:
	@grep -E '^[a-zA-Z_-]+:.*?##' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-24s\033[0m %s\n",$$1,$$2}'
run: ## Run a single job: make run JOB=rm_08_ecl_calculation DATE=2024-01-15
	spark-submit --master local[*] --conf spark.sql.shuffle.partitions=50 jobs/$(JOB).py --date $(DATE) --env $(ENV)
run-all: ## Run all 22 jobs in order
	bash scripts/run_all.sh $(DATE) $(ENV)
test: ## Run unit tests
	pytest tests/unit/ -v
clean:
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null; true
