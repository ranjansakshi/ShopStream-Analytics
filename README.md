# ShopStream Analytics
### Real-Time E-Commerce Data Engineering Pipeline

ShopStream Analytics is an end-to-end real-time data engineering project designed to process, transform, store, and analyze e-commerce order data.

The project uses Apache Kafka for real-time data ingestion, PySpark for stream processing, Delta Lake for reliable data storage, and Streamlit for interactive data visualization.

## Project Objectives

- Capture e-commerce orders in real time.
- Process streaming data using Apache Spark.
- Store data using the Bronze, Silver, and Gold architecture.
- Perform data cleaning and quality validation.
- Generate business insights from sales data.
- Display real-time analytics through an interactive dashboard.

## Technology Stack

| Technology | Purpose |
|---|---|
| Python | Programming language |
| Apache Kafka | Real-time data ingestion |
| PySpark | Data processing |
| Delta Lake | Reliable data storage |
| SQL | Data analysis |
| Pandas | Data analysis |
| Streamlit | Interactive dashboard |
| Plotly | Data visualization |
| VS Code | Development environment |

## System Architecture

```text
       E-Commerce Order Generator
                  |
                  v
             Apache Kafka
                  |
                  v
          PySpark Streaming
                  |
                  v
          BRONZE LAYER
          Raw Order Data
                  |
                  v
          SILVER LAYER
       Cleaned and Validated Data
                  |
                  v
           GOLD LAYER
       Business Aggregations
                  |
                  v
       Streamlit Analytics Dashboard
```

## Data Lake Architecture

The project follows the Medallion Architecture.

### 1. Bronze Layer
- Stores raw order data received from Kafka.
- Maintains incoming order information.
- Uses Delta Lake format.

### 2. Silver Layer
- Removes duplicate order records.
- Filters invalid quantities and amounts.
- Handles missing values.
- Stores cleaned and validated data.

### 3. Gold Layer

Contains three analytical tables:

- **Business Summary:** Overall business-level sales metrics.
- **Product Sales:** Product-level sales analysis.
- **Customer Sales:** Customer-level sales analysis.

## Project Structure

```text
ShopStream-Analytics/
│
├── producer/
│   └── generate_orders.py
│
├── streaming/
│   └── kafka_stream.py
│
├── delta_lake/
│   ├── bronze/
│   │   └── orders/
│   ├── silver/
│   │   └── orders/
│   └── gold/
│       ├── business_summary/
│       ├── product_sales/
│       └── customer_sales/
│
├── checkpoints/
│
├── dashboard.py
├── create_silver.py
├── create_gold.py
├── check_bronze.py
├── quality_check.py
├── gold_check.py
│
└── README.md
```

## Data Quality Results

The project includes data quality validation for Silver and Gold layers.

### Silver Layer

| Validation | Result |
|---|---:|
| Total Records | 6,960 |
| Duplicate Order IDs | 0 |
| Missing Values | 0 |
| Invalid Quantities | 0 |
| Invalid Amounts | 0 |

### Gold Layer

| Table | Records | Missing Values |
|---|---:|---:|
| Business Summary | 1 | 0 |
| Product Sales | 5 | 0 |
| Customer Sales | 5 | 0 |

All reported Silver and Gold quality checks passed at the time of validation.

## Key Features

- Real-time Kafka order ingestion.
- Distributed processing using PySpark.
- Bronze, Silver, and Gold data architecture.
- Delta Lake storage.
- Duplicate detection and data validation.
- Automated business aggregations.
- Interactive Streamlit dashboard.
- Continuously refreshed sales analytics.

## How to Run

### Prerequisites

- Python
- Java JDK 17
- Apache Kafka
- PySpark
- Delta Lake

### 1. Activate Virtual Environment

```powershell
.\venv\Scripts\Activate.ps1
```

### 2. Start Kafka

Start your local Kafka broker and ensure the `orders` topic is available.

### 3. Generate Orders

```powershell
python producer/generate_orders.py
```

### 4. Start the Streaming Pipeline

Run the Spark streaming application using the configured Kafka and Delta Lake dependencies:

```powershell
& "$env:SPARK_HOME\bin\spark-submit.cmd" --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0,io.delta:delta-spark_2.13:4.5.0 --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" streaming/kafka_stream.py
```

### 5. Launch Dashboard

```powershell
streamlit run dashboard.py
```

Open the dashboard in your browser:

http://localhost:8501

## Learning Outcomes

Through this project, I gained practical experience in:

- Real-time data engineering.
- Apache Kafka and event streaming.
- PySpark Structured Streaming.
- Delta Lake and Medallion Architecture.
- Data cleaning and transformation.
- Analytical data modeling.
- Building interactive dashboards.

## Author

**Sakshi Ranjan**

Computer Science and Engineering | Artificial Intelligence

Project: ShopStream Analytics

