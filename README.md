# Distributed E-Commerce Fraud & Sentiment Engine

This is an end-to-end, 100% cloud-native data engineering pipeline designed to ingest, process, and perform real-time machine learning inference on e-commerce transactions and product reviews. 

The engine uses an event-driven architecture, streaming data through Apache Kafka (Redpanda) into Databricks (Apache Spark) where it applies Anomaly Detection (Isolation Forests) and Natural Language Processing (Hugging Face Transformers) on the fly, before sinking the results into a Google BigQuery Data Warehouse for dashboard visualization.

## High-Level Architecture
1. **Source Generation (Python):** A continuous mock stream of user transactions (with probabilistically injected anomalies!) and text reviews using `Faker`.
2. **Message Broker (Redpanda Serverless):** A highly performant, Kafka-compatible cloud buffer taking in thousands of events per minute.
3. **Stream Processing Engine (Databricks / PySpark):** 
   - Uses **Pandas UDFs** wrapped in Apache Arrow to distribute standard Scikit-Learn `IsolationForest` models across Spark workers.
   - Pushes raw review strings through a deployed `DistilBERT` classification pipeline to analyze customer sentiment on-the-fly.
4. **Data Warehouse (Google BigQuery):** Cloud storage acting as the serving layer for immediate analytics.
5. **Business Intelligence (Looker Studio):** Dynamic dashboards for fraud teams to monitor surges in anomalous payments.

## Project Structure
- `generator/`: Contains the Phase 1 Python scripts designed to simulate the enterprise API traffic. It houses the Kafka Producer SDK, `Faker` logic, and `.env` controls.
- *(More directories will be added as PySpark phases are complete)*

## How to run the local generator
```bash
cd generator
python -m venv venv
venv\Scripts\activate          # Windows
source venv/bin/activate       # Mac/Linux
pip install -r requirements.txt
python main.py
```
*(Requires a `.env` file populated with Redpanda SASL credentials. See `generator/.env.example`)*
