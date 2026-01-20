# Azure Data Lakehouse: GitHub Analytics with Trino & Iceberg

<img width="572" height="102" alt="Untitled Diagram drawio" src="https://github.com/user-attachments/assets/ec5dde36-72e9-4e1e-9c27-45456cd943b2" />


## Project Overview
This project implements a modern **Data Lakehouse** architecture on **Azure**. It ingests real-time, semi-structured JSON data from the GitHub Archive, processes it using **Apache Airflow**, and stores it in **Apache Iceberg** format on **Azure Data Lake Gen2 (ADLS)**.

The system uses **Trino (PrestoSQL)** as the distributed query engine, enabling high-performance SQL analytics on raw nested data without the need for traditional data warehousing.

## Architecture & Tech Stack

* **Cloud Storage:** Azure Data Lake Gen2 (ADLS)
* **Table Format:** Apache Iceberg (for ACID transactions & Schema Evolution)
* **Query Engine:** Trino (formerly PrestoSQL)
* **Orchestration:** Apache Airflow (running on Docker)
* **Containerization:** Docker & Docker Compose
* **Language:** Python (Ingestion) & SQL (Analytics)

## Key Features

* **Complex Data Handling:** Parses deeply nested GitHub JSON events (Structs & Arrays) into structured Iceberg tables.
* **Micro-Batch Ingestion:** Implemented a micro-batch strategy in Airflow to handle network latency and ensure transactional consistency.
* **Schema Evolution:** Leveraged Iceberg's capabilities to handle changing data structures without breaking downstream queries.
* **Infrastructure as Code:** Entire platform (Airflow, Trino, Postgres, MinIO) provisioned via Docker Compose.

## Pipeline Logic

1.  **Extract:** Airflow downloads compressed JSON archives from GitHub.
2.  **Transform:** Python script parses nested fields (`actor`, `repo`, `payload`) and handles data typing.
3.  **Load:** Data is inserted into Trino in optimized batches (20 rows/batch) to prevent transaction timeouts.
4.  **Storage:** Trino commits the data as Parquet files with Iceberg metadata to Azure ADLS.

## Screenshots

### 1. Airflow Orchestration
*Successful execution of the ingestion DAG.*

<img width="1242" height="739" alt="image" src="https://github.com/user-attachments/assets/9664e0e9-63ba-4cab-8199-67796e4184f1" />


### 2. Analytics on Nested Data
*SQL query extracting specific fields from the complex `payload` struct.*

<img width="1529" height="483" alt="image" src="https://github.com/user-attachments/assets/203784f0-80e6-4091-9aa8-4b82b817ac37" />

## Setup & Installation

**Prerequisites:** Docker Desktop, Azure Storage Account.

1.  **Clone the Repo**
    ```bash
    git clone [https://github.com/yourusername/azure-iceberg-optimizer.git](https://github.com/yourusername/azure-iceberg-optimizer.git)
    cd azure-iceberg-optimizer
    ```

2.  **Configure Azure Credentials**
    Update `infrastructure/trino/catalog/icehouse.properties` with your ADLS keys:
    ```properties
    fs.azure.account.key.youraccount.dfs.core.windows.net=YOUR_ACCESS_KEY
    ```

3.  **Launch the Stack**
    ```bash
    cd infrastructure
    docker-compose up -d
    ```

4.  **Trigger the Pipeline**
    Access Airflow at `http://localhost:8081` and trigger `1_ingest_github_data_python`.

## Challenges & Solutions

* **Windows/Linux Permission Issues:**
    * *Challenge:* Docker volumes on Windows caused permission errors for the Trino Hive Catalog.
    * *Solution:* Migrated to Docker **Named Volumes** to isolate filesystem permissions from the host OS.
* **Transaction Timeouts:**
    * *Challenge:* Large bulk inserts caused Trino to rollback transactions.
    * *Solution:* Implemented a **Micro-Batching** logic in Python to commit data in smaller chunks (20 records) for stability.

## Future Improvements
* Implement **DBT (Data Build Tool)** for transformation layers.
* Add a visualization layer using **Superset**.
* Scale Trino workers for larger datasets.
