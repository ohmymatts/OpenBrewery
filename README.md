# 🍻 Brewery Data Pipeline

A production-ready data pipeline for extracting, transforming, and analyzing brewery data using the Open Brewery DB API. Built with Apache Airflow, following medallion architecture principles.

## 📋 Features

- **Complete Medallion Architecture**: Bronze (raw), Silver (cleaned), Gold (aggregated) layers
- **Orchestration**: Apache Airflow with scheduling, retries, and error handling
- **Containerization**: Docker and Docker Compose for easy deployment
- **Data Quality**: Comprehensive checks and monitoring
- **Cloud Ready**: Support for AWS S3 storage
- **Testing**: Unit and integration tests with pytest
- **Monitoring**: Built-in alerting and logging

## 🏗️ Architecture
API (Open Brewery DB) → Bronze (Raw JSON) → Silver (Cleaned Parquet) → Gold (Aggregated Views)


### Data Layers:
1. **Bronze**: Raw JSON data from API
2. **Silver**: Cleaned, partitioned Parquet files (by state)
3. **Gold**: Aggregated views (breweries per type and location)

## 🚀 Quick Start

### Prerequisites
- Docker and Docker Compose
- Python 3.9+ (for local development)
- Git

### Installation

1. **Clone the repository**:
```bash
git clone https://github.com/yourusername/brewery-data-pipeline.git
cd brewery-data-pipeline
```
2. **Initialize the project:**:
```bash
make init
```
3. **Start the pipeline:**:
```bash
make up
```
4. **Access Airflow UI:**: