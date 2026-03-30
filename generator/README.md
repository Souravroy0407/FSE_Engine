# Phase 1: Real-Time Data Mocking & Streaming

## Overview
This module acts as the "Source" system for the E-Commerce Fraud & Sentiment Engine. To simulate real-world e-commerce traffic without needing PII or static CSV files, we use Python and the `Faker` library to generate continuous mock streams.

## Data Engineering Standards Applied
- **Object-Oriented Architecture:** Connection logic (`kafka_client.py`) is strictly decoupled from business logic (`generators.py`).
- **Resiliency & Data Loss Prevention:** The producer gracefully flushes local memory buffers upon `SIGINT` (`KeyboardInterrupt`) to ensure zero message loss during shutdown. It also handles `BufferError`s proactively.
- **Observability (Logging):** Uses Python's standard `logging` library with explicit timestamps, log levels, and stack traces. This is designed for direct ingestion into logging platforms like Datadog, ELK, or CloudWatch.
- **Security:** Connection strings are mathematically prevented from leaking into version control by leveraging `python-dotenv` and `.env` files.
- **Intelligent Modeling Data:** Actively injects probabilistic "Fraudulent" behaviors (unusual amounts, erratic locations) into `TransactionGenerator` events, ensuring our down-stream Isolation Forest models receive meaningful target data.

## Serverless Kafka (Redpanda)
We are using Redpanda Serverless Cloud which provides a 100% Kafka API compatible endpoint.
Because we are on a 14-day trial with $100 credits instead of a strict daily message limit, we can stream data much faster than standard free tiers. We default to `SLEEP_INTERVAL_SECONDS=5`.

## Environment Variables
Create a `.env` file from the `.env.example` template:

```env
KAFKA_BOOTSTRAP_SERVERS=your-redpanda-cluster-url.redpanda.com:9092
KAFKA_SASL_USERNAME=your_username
KAFKA_SASL_PASSWORD=your_password
SLEEP_INTERVAL_SECONDS=5
```

## Running the stream
Ensure you have activated your virtual environment:
```bash
python -m pip install -r requirements.txt
python main.py
```
