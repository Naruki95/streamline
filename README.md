# StreamLine : IoT Data Ingestion Engine

A resilient, asynchronous data processing pipeline built with **.NET 9**, **RabbitMQ**, and **PostgreSQL**.

## Architecture
The system follows a decoupled microservices-like architecture:
1. **Ingestion API**: Minimal API that receives sensor data and publishes it to RabbitMQ.
2. **Message Broker**: RabbitMQ ensures reliable message delivery and decoupling.
3. **StreamLine Processor**: A Background Worker that consumes messages, applies resilience policies, and persists data.
4. **Database**: PostgreSQL for structured storage.

## Key Features
- **Fault Tolerance**: Implemented **Polly** with Exponential Backoff to handle transient database failures.
- **Fair Dispatch**: Configured RabbitMQ QoS to ensure even workload distribution across multiple workers.
- **Dependency Injection**: Full use of .NET DI container for RabbitMQ connections and DbContext management.
- **Graceful Shutdown**: Proper use of `CancellationToken` across all asynchronous operations.

## How to Test Resilience
1. Start the project using `docker-compose up`.
2. Run the API and Worker.
3. Stop the PostgreSQL container: `docker stop <postgres_container_id>`.
4. Send a request to the API.
5. Observe the Worker logs: **Polly** will catch the exception and log retry attempts instead of crashing.
6. Restart PostgreSQL and watch the data sync automatically.
