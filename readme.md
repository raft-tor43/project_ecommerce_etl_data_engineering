#  E-Commerce ETL Pipeline

End-to-end data engineering project menggunakan Olist Brazilian E-Commerce dataset.

## Tech Stack
- **Python** — Data extraction & automation
- **PySpark** — Large-scale data transformation
- **PostgreSQL** — Data warehouse
- **Apache Airflow** — Pipeline orchestration
- **Kafka** — Real-time streaming

## Architecture
![DB Diagram](db_diagram_ecommerce.png)

## Pipeline Stages
1. **Extract** — Load CSV files dari Kaggle dataset (ecommerce brazilian dataset)
2. **Transform** — Cleaning, validation & feature engineering (PySpark)
3. **Load** — masukkan ke PostgreSQL star schema
4. **Validate** — Data quality checks

## Project Structure
```
project/
├── dags/               # Airflow DAG
├── notebooks/          # Jupyter notebooks
├── docker-compose.yml  # Docker setup
├── db_diagram_ecommerce.png      # Database schema
└── README.md
```

## How to Run
1. Clone repository nya
2. Download dataset dari [Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
3. tempatkan CSV di folder `dataset/`
4. Run `docker compose up -d`
5. Open Airflow `http://localhost:8080`
6. trigger `ecommerce_etl` di DAG