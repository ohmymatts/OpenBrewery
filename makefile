# Brewery Data Pipeline - Makefile

.PHONY: help up down logs test clean lint format init deploy

# Variables
DOCKER_COMPOSE = docker-compose -f docker/docker-compose.yml
PROJECT_NAME = brewery-pipeline

help:
	@echo "Brewery Data Pipeline Management"
	@echo ""
	@echo "Commands:"
	@echo "  make up          Start the pipeline (Docker)"
	@echo "  make down        Stop the pipeline"
	@echo "  make logs        View logs"
	@echo "  make test        Run tests"
	@echo "  make lint        Run code linting"
	@echo "  make format      Format code"
	@echo "  make clean       Clean up resources"
	@echo "  make init        Initialize project"
	@echo "  make deploy      Deploy to production"
	@echo "  make monitor     Open monitoring dashboard"

# Docker operations
up:
	@echo "Starting Brewery Data Pipeline..."
	$(DOCKER_COMPOSE) up -d --build
	@echo "Airflow UI: http://localhost:8080"
	@echo "Username: admin"
	@echo "Password: admin"

down:
	@echo "Stopping Brewery Data Pipeline..."
	$(DOCKER_COMPOSE) down

logs:
	@echo "Showing logs..."
	$(DOCKER_COMPOSE) logs -f

restart:
	@echo "Restarting pipeline..."
	$(DOCKER_COMPOSE) restart

# Development
test:
	@echo "Running tests..."
	python -m pytest tests/ -v --cov=scripts --cov-report=html

test-unit:
	@echo "Running unit tests..."
	python -m pytest tests/ -v -m "not integration"

test-integration:
	@echo "Running integration tests..."
	python -m pytest tests/test_integration.py -v

lint:
	@echo "Running code linting..."
	flake8 scripts/ tests/ dags/
	black --check scripts/ tests/ dags/

format:
	@echo "Formatting code..."
	black scripts/ tests/ dags/

# Setup
init:
	@echo "Initializing project..."
	cp .env.example .env
	pip install -r requirements.txt
	pre-commit install
	@echo "Please edit .env file with your configuration"

clean:
	@echo "Cleaning up..."
	$(DOCKER_COMPOSE) down -v
	rm -rf data/
	rm -rf logs/
	rm -rf .pytest_cache/
	rm -rf htmlcov/
	rm -rf __pycache__/
	rm -rf scripts/__pycache__/
	rm -rf tests/__pycache__/
	rm -rf dags/__pycache__/
	find . -name "*.pyc" -delete
	find . -name ".coverage" -delete

# Monitoring
monitor:
	@echo "Opening monitoring dashboards..."
	@echo "Airflow UI: http://localhost:8080"
	@if [ -f docker/docker-compose.yml ]; then \
		if grep -q "airflow-flower" docker/docker-compose.yml; then \
			echo "Flower UI: http://localhost:5555"; \
		fi; \
	fi

# Production deployment
deploy:
	@echo "Deploying to production..."
	@echo "This would deploy to your cloud environment"
	@echo "Please implement your deployment script here"

# Database operations
db-init:
	@echo "Initializing database..."
	$(DOCKER_COMPOSE) run --rm airflow-webserver airflow db init

db-upgrade:
	@echo "Upgrading database..."
	$(DOCKER_COMPOSE) run --rm airflow-webserver airflow db upgrade

# Pipeline operations
trigger:
	@echo "Triggering pipeline manually..."
	$(DOCKER_COMPOSE) run --rm airflow-webserver airflow dags trigger brewery_data_pipeline

list-dags:
	@echo "Listing available DAGs..."
	$(DOCKER_COMPOSE) run --rm airflow-webserver airflow dags list

# Data operations
data-clean:
	@echo "Cleaning data directories..."
	rm -rf data/bronze/*
	rm -rf data/silver/*
	rm -rf data/gold/*

# Health check
health:
	@echo "Checking system health..."
	@echo "Docker containers:"
	$(DOCKER_COMPOSE) ps
	@echo ""
	@echo "Disk usage:"
	du -sh data/ logs/ 2>/dev/null || echo "No data/logs directories found"

# Backup
backup:
	@echo "Creating backup..."
	@timestamp=$$(date +%Y%m%d_%H%M%S); \
	backup_dir="backup_$$timestamp"; \
	mkdir -p "$$backup_dir"; \
	cp -r dags/ scripts/ tests/ config/ docker/ "$$backup_dir/"; \
	tar -czf "$$backup_dir.tar.gz" "$$backup_dir"; \
	rm -rf "$$backup_dir"; \
	echo "Backup created: $$backup_dir.tar.gz"

# Show configuration
config:
	@echo "Current configuration:"
	@echo "Project: $(PROJECT_NAME)"
	@echo "Docker Compose: $(DOCKER_COMPOSE)"
	@echo ""
	@echo "Environment files:"
	@ls -la .env 2>/dev/null || echo ".env not found"
	@echo ""
	@echo "Requirements:"
	@wc -l requirements.txt