.PHONY: help install install-dev test test-integration lint format bench docker-up docker-down clean ci

# Default target
.DEFAULT_GOAL := help

PYTHON := python
PYTEST  := $(PYTHON) -m pytest
RUFF    := $(PYTHON) -m ruff

##@ General

help: ## Show this help message
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_0-9-]+:.*?##/ { printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)

##@ Development

install: ## Install package in editable mode (no dev extras)
	$(PYTHON) -m pip install -e .

install-dev: ## Install package with all dev dependencies
	$(PYTHON) -m pip install -e ".[dev]"

##@ Testing

test: ## Run unit tests
	$(PYTEST) tests/unit/ -v

test-integration: ## Run integration (chaos failover) tests — requires no cluster running on ports 15001–15003
	DKVS_INTEGRATION=1 $(PYTEST) tests/integration/ -v

test-all: ## Run all tests including integration
	DKVS_INTEGRATION=1 $(PYTEST) tests/ -v

##@ Code Quality

lint: ## Run ruff linter
	$(RUFF) check src/ tests/ benchmarks/

format: ## Auto-format with ruff
	$(RUFF) format src/ tests/ benchmarks/

format-check: ## Check formatting without modifying files
	$(RUFF) format --check src/ tests/ benchmarks/

ci: install-dev lint format-check test ## Run full CI pipeline locally

##@ Benchmarks

bench: ## Run mixed benchmark against coordinator (requires running cluster)
	$(PYTHON) benchmarks/bench.py --requests 500 --concurrency 20 --mode mixed

bench-put: ## Run write-only benchmark
	$(PYTHON) benchmarks/bench.py --requests 500 --concurrency 20 --mode put

bench-get: ## Run read-only benchmark
	$(PYTHON) benchmarks/bench.py --requests 500 --concurrency 20 --mode get

##@ Docker

docker-up: ## Start 3-node cluster + coordinator via Docker Compose
	docker compose up --build -d

docker-down: ## Stop and remove containers
	docker compose down

docker-logs: ## Follow logs from all containers
	docker compose logs -f

##@ Cleanup

clean: ## Remove build artifacts and caches
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name "*.egg-info" -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name .pytest_cache -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name .ruff_cache -exec rm -rf {} + 2>/dev/null || true
	find . -name "*.pyc" -delete 2>/dev/null || true
	find . -name "*.json.tmp" -delete 2>/dev/null || true
