# Mini Data Platform in Docker Containers – Semester Project Guide

Objective: develop a mini data platform using Docker containers that simulates a business process, ingests data into PostgreSQL, captures changes with Debezium, streams data through Kafka, processes it in Spark and stores it in MinIO in Delta format.

## Task 1: Simulating a Business Process with Python
- Python script that reads three CSV files, creates PostgreSQL tables dynamically and inserts data into PostgreSQL.
- Updated docker-compose.yml with PostgreSQL.

## Task 2: Connecting Debezium to Capture Changes in PostgreSQL
- Configured Debezium service in docker-compose.yml.
- PostgreSQL configured with logical replication enabled.
- Debezium configured to use AVRO or JSON format for messages.
- Verified that changes in PostgreSQL are captured by Debezium and sent to Kafka in AVRO or JSON format.

## Task 3: Kafka Setup & Streaming Events in AVRO Format
- Running Kafka cluster in docker-compose.yml.
- Kafka configured with AVRO or JSON serialization.
- Schema Registry set up to manage AVRO or JSON schemas.
- Kafka consumer script that reads AVRO or JSON messages and decodes them.

## Task 4: Integrating Spark with Kafka for Data Processing
- Spark container added to docker-compose.yml.
- Spark job that reads AVRO or JSON messages from Kafka.
- Basic transformation performed on incoming data.

## Task 5: Storing Processed Data in MinIO using Delta Lake
- MinIO configured in docker-compose.yml.
- Spark job that writes processed data to MinIO in Delta format.
- Documentation on how to retrieve data from MinIO.

## Task 6: Automating Deployment & Ensuring Reliability
- Fully automated docker-compose.yml with all services.
- Updated documentation on how to deploy the project from scratch.

## Task 7: Dashboard
- Streamlit service `dashboard` (127.0.0.1:8501) reading gold Delta tables from MinIO via the `deltalake` library
  with a dedicated read-only MinIO access key.
- Shows: KPI tiles (revenue, orders, avg order value, cancellation rate), revenue over time, revenue by product
  category and customer country (fact_orders joined with dims), live order flow per minute, status funnel,
  data freshness. Auto-refresh.
- Part of docker compose, healthcheck, pinned versions, README section, smoke test section.
- No changes to Tasks 1–6 data contracts.
