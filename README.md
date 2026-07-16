# 🚀 Real-Time Order Processing Data Engineering Pipeline

## 🧠 End-to-End Real-Time Data Engineering Project

### Building a Modern Real-Time Data Pipeline with Apache Kafka, PySpark Structured Streaming, PostgreSQL & Docker

⭐ If you enjoy Real-Time Data Engineering, Streaming Pipelines, Big Data Processing, and Analytics projects, consider starring this repository.

**Python | Apache Kafka | PySpark | PostgreSQL | Docker | SQL | Real-Time Data Processing**

---

# 📌 About This Project

The Real-Time Order Processing Pipeline is an end-to-end Data Engineering project that demonstrates how real-time e-commerce order data can be ingested, validated, transformed, and stored in an analytics-ready PostgreSQL database using Apache Kafka, PySpark Structured Streaming, and Docker.

The project simulates a real-world streaming architecture where order events are continuously generated and processed in real time.

The project follows industry-standard real-time data engineering practices and includes:

- ✅ Real-Time Order Data Generation
- ✅ Event Streaming using Apache Kafka
- ✅ Real-Time Data Processing using PySpark Structured Streaming
- ✅ Data Validation & Cleaning
- ✅ Revenue Calculation
- ✅ Failed Record Handling
- ✅ Data Loading into PostgreSQL
- ✅ Containerization using Docker
- ✅ SQL-Based Analytics
- ✅ Event-Driven Data Pipeline Architecture

---

# 📸 Project Screenshots

## 🏗️ Project Architecture

The following architecture illustrates the complete real-time streaming workflow.

```md
![Project Architecture](screenshots/architecture.png)
```

---

## ⚡ Kafka Producer

Real-time order events generated and published to Kafka topics.

```md
![Kafka Producer](screenshots/kafka_producer.png)
```

---

## 🔥 Spark Structured Streaming

PySpark Structured Streaming consuming Kafka events and processing records in real time.

```md
![Spark Streaming](screenshots/spark_streaming.png)
```

---

## 🐳 Docker Containers

Docker containers running all required services, including Kafka, Zookeeper, PostgreSQL, and Spark components.

```md
![Docker Containers](screenshots/docker_containers.png)
```

---

## 🗄️ PostgreSQL Database Tables

PostgreSQL database storing processed and analytics-ready records.

```md
![PostgreSQL Tables](screenshots/postgres_tables.png)
```

---

## 📊 SQL Analytics Queries

Example SQL queries executed on processed order data.

```md
![SQL Queries](screenshots/sql_queries.png)
```

---

# 🏗️ Project Architecture

```text
Order Generator (Python)
            │
            ▼
      Kafka Producer
            │
            ▼
       Apache Kafka
            │
            ▼
PySpark Structured Streaming
            │
            ▼
Data Validation & Cleaning
            │
            ▼
Revenue Calculation
            │
            ▼
      PostgreSQL Database
            │
            ▼
        SQL Analytics
```

---

# 🚀 Getting Started

## 1. Clone the Repository

```bash
git clone https://github.com/yourusername/realtime-order-processing-pipeline.git

cd realtime-order-processing-pipeline
```

---

## 2. Configure Environment Variables

Create a `.env` file using `.env.example`.

Update the following variables:

```env
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DB=orders_db
POSTGRES_USER=postgres
POSTGRES_PASSWORD=your_password

KAFKA_BOOTSTRAP_SERVERS=localhost:29092
```

---

## 3. Start Docker Containers

Run:

```bash
docker compose up -d
```

Verify all containers are running:

```bash
docker ps
```

---

## 4. Start Kafka Services

Ensure Kafka and Zookeeper are running successfully.

---

## 5. Start the Kafka Producer

Run:

```bash
python -m producer.order_producer
```

The producer continuously generates and publishes real-time order events to Kafka.

---

## 6. Start PySpark Structured Streaming Consumer

Run:

```bash
python -m consumer.spark_stream
```

The consumer will:

- Consume Kafka messages.
- Validate incoming records.
- Clean invalid data.
- Calculate revenue.
- Load processed records into PostgreSQL.

---

## 7. Verify PostgreSQL Tables

Connect to PostgreSQL and verify the following tables:

- raw_orders
- order_fact
- failed_orders

---

# 📊 Project Snapshot

| Metric | Value |
|-------|-------|
| Data Source | Real-Time Generated Orders |
| Processing Engine | PySpark Structured Streaming |
| Message Broker | Apache Kafka |
| Database | PostgreSQL |
| Containerization | Docker |
| Programming Language | Python |
| Architecture | Event Driven |
| Processing Type | Real-Time Streaming |

---

# 🚀 Business Problem

Modern e-commerce companies process thousands of orders every second.

Without a real-time data pipeline:

- Order processing becomes inefficient.
- Business analytics are delayed.
- Real-time monitoring becomes difficult.
- Data quality issues remain undetected.
- Decision-making becomes slower.

This project solves these challenges by implementing a scalable event-driven architecture that processes streaming order events and transforms them into analytics-ready data in real time.

---

# 📂 Data Warehouse Design

## Raw Orders Table

### raw_orders

Stores all incoming order events.

Columns:

- order_id
- customer_id
- product_id
- quantity
- price
- timestamp

---

## Processed Orders Table

### order_fact

Stores cleaned and transformed order records.

Columns:

- order_id
- customer_id
- product_id
- quantity
- price
- revenue
- order_timestamp

---

## Failed Orders Table

### failed_orders

Stores invalid or corrupted records.

Columns:

- order_id
- error_message
- ingestion_timestamp

---

# 🛠️ Technology Stack

## Programming

- Python
- SQL

## Streaming Technologies

- Apache Kafka
- Kafka Producer

## Big Data Processing

- PySpark Structured Streaming

## Database

- PostgreSQL

## Containerization

- Docker
- Docker Compose

## Development Tools

- VS Code
- Git
- GitHub

---

# 📁 Project Structure

```text
realtime-order-processing-pipeline/

│
├── analytics/
│
├── config/
│
├── consumer/
│
├── data/
│
├── database/
│
├── docker/
│
├── logs/
│
├── producer/
│
├── screenshots/
│
├── .env.example
├── .gitattributes
├── .gitignore
├── LICENSE
├── README.md
└── requirements.txt
```

---

# ⚙️ Pipeline Workflow

## 1. Generate Orders

- Simulate real-time e-commerce transactions.
- Generate order events continuously.

---

## 2. Event Streaming

- Publish order events to Apache Kafka.

---

## 3. Data Processing

- Consume Kafka messages.
- Validate incoming data.
- Clean invalid records.

---

## 4. Transformation

- Calculate revenue.
- Prepare analytical records.

---

## 5. Data Loading

- Load processed data into PostgreSQL.

---

## 6. Analytics

- Perform SQL-based analytics.

---

# 🔄 Real-Time Streaming Workflow

```text
Start
  │
  ▼
Generate Orders
  │
  ▼
Kafka Producer
  │
  ▼
Apache Kafka Topic
  │
  ▼
PySpark Streaming Consumer
  │
  ▼
Data Validation
  │
  ▼
Revenue Calculation
  │
  ▼
Load to PostgreSQL
  │
  ▼
SQL Analytics
  │
  ▼
End
```

Benefits:

- Real-Time Processing
- Event-Driven Architecture
- Scalable Streaming Pipeline
- Data Validation
- Logging
- SQL Analytics
- Docker Containerization

---

# 📈 Sample Analytics Queries

## Total Revenue

```sql
SELECT SUM(revenue) AS total_revenue
FROM order_fact;
```

---

## Top Selling Products

```sql
SELECT product_id,
       SUM(quantity) AS total_quantity
FROM order_fact
GROUP BY product_id
ORDER BY total_quantity DESC
LIMIT 10;
```

---

## Total Orders Processed

```sql
SELECT COUNT(*)
FROM order_fact;
```

---

## Failed Records Count

```sql
SELECT COUNT(*)
FROM failed_orders;
```

---

# 💼 Data Engineering Skills Demonstrated

### Real-Time Data Engineering

- Event-Driven Architecture
- Streaming Data Pipelines
- Real-Time Processing

### Big Data Processing

- Apache Kafka
- PySpark Structured Streaming

### Database Engineering

- PostgreSQL
- SQL Querying

### Data Processing

- Data Validation
- Data Cleaning
- Revenue Calculations

### DevOps

- Docker
- Docker Compose

### Analytics

- SQL Analytics
- Data Modeling

---

# 🎯 Key Achievements

✔ Built an end-to-end real-time data pipeline.

✔ Implemented event-driven data processing.

✔ Processed streaming data using PySpark.

✔ Integrated Apache Kafka for real-time ingestion.

✔ Loaded analytics-ready data into PostgreSQL.

✔ Implemented failed record handling.

✔ Containerized the entire project using Docker.

✔ Designed analytical database tables.

---

# 🔮 Future Improvements

- Apache Airflow Integration
- AWS Kinesis Integration
- Delta Lake Support
- Snowflake Data Warehouse
- Databricks Integration
- Power BI Dashboard
- CI/CD Pipeline
- Real-Time Monitoring Dashboard
- AWS Cloud Deployment

---

# 👨‍💻 Author

## Vivek Kumar

Aspiring Data Engineer passionate about building scalable real-time data pipelines, cloud-based data platforms, and analytics solutions.

### Core Skills

Python • SQL • Apache Kafka • PySpark • PostgreSQL • Docker • Real-Time Data Engineering • Streaming Analytics • Data Warehousing • Git

---

# ⭐ Support

If you find this project useful:

- ⭐ Star the repository.
- 🍴 Fork the repository.
- 📢 Share it with others.
- 💼 Connect and collaborate.

> "Real-time data creates real-time business value."

> 🚀 Building Scalable Data Engineering Solutions One Event at a Time.
