# RabbitMQ MiniLab

## Vision

RabbitMQ MiniLab is a compact production-inspired ASP.NET Core application that demonstrates how asynchronous messaging works in modern distributed systems. The project focuses on clean architecture, messaging patterns, dependency injection, reliability, and production-ready design rather than simply sending messages.

## What This Project Demonstrates

- Asynchronous communication
- Message queues
- Producer / Consumer pattern
- RabbitMQ Exchanges and Routing Keys
- Structured message model with JSON serialization
- Dependency Injection
- Background Services
- Reliable message processing
- Retry strategies
- Dead Letter Queue
- Clean Architecture
- Production-ready design

## Learning Goals

After studying this project, a developer should understand:

- Why asynchronous messaging exists
- When RabbitMQ is a better choice than HTTP
- Why Connection and Channel have different lifetimes
- Why channels are not thread-safe
- How consumers acknowledge messages
- How retries work
- Why Dead Letter Queues exist
- How `BackgroundService` fits into ASP.NET Core
- Why message contracts use records and JSON
- How to separate HTTP request shape from the message model

## Architecture

```
OrdersController  (ASP.NET Core)
 │
 ▼
IOrderPublisher / OrderPublisher   (Scoped)
 │
 ▼
IRabbitMqConnectionProvider        (Singleton — one long-lived connection)
 │
 ▼
orders.exchange  [Direct]
 │
 └──[order.created]──▶  orders  queue
                             │
                       (Nack requeue:false)
                             │
                             ▼
                        orders.dlx  [Direct]
                             │
                             ▼
                        orders.dlq

Consumer BackgroundService
 │
 ▼
OrderProcessor
 │
 ├── success  →  BasicAck
 ├── failure + retries left  →  republish with x-retry-count header
 └── failure + max retries   →  BasicNack → DLQ
```

## Engineering Principles

| Principle | How it appears in this project |
|---|---|
| **Loose Coupling** | Producer knows only exchange + routing key, not queues or consumers |
| **Asynchronous Processing** | HTTP request returns immediately; consumer processes independently |
| **Reliability** | Manual Ack ensures messages are never lost on consumer crash |
| **Separation of Concerns** | Controller, Publisher, ConnectionProvider, Processor — each one responsibility |
| **Contract-based Communication** | `OrderMessage` is the shared contract; both sides agree on its shape |
| **Resilience** | Retry with `x-retry-count` header; final failure routes to DLQ |

| Component | Technology |
|---|---|
| Web API | ASP.NET Core |
| Messaging client | RabbitMQ.Client 7.x |
| Background consumer | BackgroundService |
| Wiring | Dependency Injection |
| Configuration | Options Pattern |
| Infrastructure | Docker |
| Observability | Structured Logging |
| Message control | Manual Ack / Nack |
| Failure handling | Dead Letter Queue (DLX → DLQ) |
| Resilience | Retry via x-retry-count header |
| Routing | Direct Exchange + Routing Key |
| Serialization | System.Text.Json |
| Message contract | `OrderMessage` record (shared model) |

## Design Patterns

| Pattern | Where |
|---|---|
| **Dependency Injection** | All services wired through `IServiceCollection` |
| **Options Pattern** | `RabbitOptions` bound from `appsettings.json` |
| **Producer / Consumer** | `OrderPublisher` produces; `Worker` + `OrderProcessor` consume |
| **Retry Pattern** | `x-retry-count` header tracks attempts; republish on failure |
| **Dead Letter Pattern** | Exhausted messages routed to DLX → DLQ |
| **Background Worker** | `Worker : BackgroundService` runs consumer outside HTTP lifecycle |
| **Factory** | `RabbitMqConnectionProvider` owns and lazily creates the TCP connection |
| **Singleton / Scoped lifetime** | Connection = Singleton; Publisher = Scoped (per request) |

```
POST /api/orders  { customerId, amount, items }
    │
    ▼
OrdersController
    │  builds OrderMessage { OrderId, CustomerId, Amount, Items, CreatedAt }
    ▼
OrderPublisher.PublishAsync(OrderMessage)
    │  GetConnectionAsync()              ← reuses singleton connection
    │  CreateChannelAsync()              ← new channel per publish
    │  ExchangeDeclareAsync("orders.exchange", direct)
    │  JsonSerializer.SerializeToUtf8Bytes(order)
    │  BasicPublishAsync(ContentType: application/json)
    │  channel disposed
    ▼
orders.exchange
    │
    └──[order.created]──▶ orders queue
                              │
                        ConsumerWorker
                              │
                        JsonSerializer.Deserialize<OrderMessage>(body)
                              │  invalid JSON → BasicNack → DLQ immediately
                              │
                        OrderProcessor.ProcessAsync(OrderMessage)
                              │
                    ┌─────────┴──────────┐
                  success             exception
                    │                    │
                 BasicAck         retryCount < max?
                                   │           │
                                  yes          no
                                   │           │
                             republish      BasicNack
                           x-retry-count  (requeue:false)
                             +1                │
                                          orders.dlx
                                               │
                                          orders.dlq
```

## Key Engineering Concepts

**Connection vs Channel**
Connection is TCP — expensive to create, kept alive for the application lifetime (`Singleton`).
Channel is a lightweight virtual session over a connection — created per operation, not thread-safe.

**Manual Ack**
`autoAck: false` — the broker keeps the message until the consumer explicitly acknowledges it.
If the consumer crashes before Ack, RabbitMQ redelivers the message automatically.

**Retry via header**
RabbitMQ has no built-in retry counter. We track attempts with a custom `x-retry-count` header.
On failure: republish the message with `x-retry-count + 1`, then Ack the original.

**Dead Letter Queue**
When `BasicNack(requeue: false)` is sent, the broker routes the message to the Dead Letter Exchange
configured on the queue (`x-dead-letter-exchange`). The DLX then routes it to `orders.dlq`.

**Exchange vs Queue**
Exchange receives messages and routes them by rules. Queue stores them and delivers to consumers.
The producer knows only the exchange and routing key — not which queues exist.

**OrderMessage — structured contract**
The message body is a typed `record` serialized to JSON (`ContentType: application/json`).
Both projects define the same `OrderMessage` independently — they share the contract by convention, not by reference.
The HTTP request shape (`PlaceOrderRequest`) is kept separate from the message model (`OrderMessage`):
the controller assigns `OrderId` and `CreatedAt` — the caller never provides them.

## How to Run

### Prerequisites
- .NET 9 SDK
- Docker

### Start RabbitMQ

```bash
docker run -d --name rabbitmq \
  -p 5672:5672 -p 15672:15672 \
  rabbitmq:3-management
```

Management UI: `http://localhost:15672` (guest / guest)

> If upgrading from Phase 1: delete the `orders` queue in the management UI before starting.
> It must be re-declared with the `x-dead-letter-exchange` argument.

### Start ConsumerWorker

```bash
cd ConsumerWorker && dotnet run
```

Expected output:
```
Topology ready: 'orders.exchange' --[order.created]--> 'orders' | DLX 'orders.dlx' -> 'orders.dlq'
Consumer started. Listening on 'orders' | DLQ: 'orders.dlq' | Max retries: 3
```

### Start ProducerApi

```bash
cd ProducerApi && dotnet run
```

### Test — happy path

```http
POST http://localhost:5148/api/orders
Content-Type: application/json

{
  "customerId": "CUST-001",
  "amount": 99.99,
  "items": ["item-A", "item-B"]
}
```

### Test — retry + DLQ

```http
POST http://localhost:5148/api/orders
Content-Type: application/json

{
  "customerId": "fail-customer",
  "amount": 10.00,
  "items": ["item-X"]
}
```

ConsumerWorker will log 4 attempts, then route to `orders.dlq`.

## Testing

See [TESTING.md](TESTING.md) for the full testing guide.

| Layer | Command |
|---|---|
| Unit tests (xUnit + Moq) | `dotnet test ConsumerWorker.Tests/ConsumerWorker.Tests.csproj` |
| Integration (SQLite) | `sqlite3 ConsumerWorker/orders.db "SELECT * FROM orders;"` |

## Roadmap

### Phase 1 ✅ — Engineering Idea: Foundations
- Producer
- Consumer
- Queue
- BackgroundService
- Dependency Injection

### Phase 2 ✅ — Engineering Idea: Reliability
- Manual Ack
- Retry (x-retry-count header)
- Dead Letter Queue (DLX → DLQ)

### Phase 3 ✅ — Engineering Idea: Routing & Connection Lifetime
- Direct Exchange + Routing Key
- `IRabbitMqConnectionProvider` (long-lived connection)
- `IOrderPublisher` (short-lived channel per publish)

### Phase 4 ✅ — Engineering Idea: Typed Contracts
- `OrderMessage` record (structured contract)
- `PlaceOrderRequest` — separate HTTP input model
- `System.Text.Json` serialization
- `ContentType: application/json`
- Invalid JSON → immediate DLQ (no retry)

### Phase 4.5 ✅ — Engineering Idea: Testability & Persistence
- `IOrderRepository` / `OrderRepository` (SQLite)
- `DatabaseInitializer` — schema created on startup
- xUnit test project (`ConsumerWorker.Tests`)
- Moq — repository mocked in unit tests
- 6 tests: happy path, failure path, field mapping, case-insensitive

### Phase 5 ✅ — Engineering Idea: Scaling Consumers
- `BasicQos` prefetch (1 message per consumer)
- 3 competing consumers via `docker compose deploy.replicas: 3`
- Startup retry loop (`ConnectWithRetryAsync`) for container race conditions

### Phase 6 ✅ — Engineering Idea: Observability
- Serilog → Console (short format) + rolling File (`logs/consumer-YYYYMMDD.log`)
- Configuration-driven via `appsettings.json` Serilog section
- `try/catch/finally` with `Log.CloseAndFlushAsync()` for safe shutdown

---

## Project Structure

```
RabbitMiniLab/
├── ProducerApi/                   ASP.NET Core Web API
│   ├── Controllers/
│   │   └── OrdersController.cs    POST /api/orders
│   ├── Messaging/
│   │   ├── IRabbitMqConnectionProvider.cs
│   │   ├── RabbitMqConnectionProvider.cs  Singleton, long-lived connection
│   │   ├── IOrderPublisher.cs
│   │   └── OrderPublisher.cs              Scoped, short-lived channel
│   ├── Models/
│   │   └── OrderMessage.cs
│   └── Options/
│       └── RabbitOptions.cs
│
├── ConsumerWorker/                .NET Worker Service
│   ├── Models/
│   │   └── OrderMessage.cs
│   ├── Options/
│   │   └── RabbitOptions.cs
│   ├── Persistence/
│   │   ├── OrderRecord.cs
│   │   ├── IOrderRepository.cs
│   │   ├── OrderRepository.cs     SQLite via Microsoft.Data.Sqlite
│   │   └── DatabaseInitializer.cs
│   ├── Services/
│   │   ├── IOrderProcessor.cs
│   │   └── OrderProcessor.cs
│   └── Worker.cs                  BackgroundService, retry/DLQ logic
│
├── ConsumerWorker.Tests/          xUnit + Moq
│   └── OrderProcessorTests.cs     6 tests, no infrastructure required
│
├── docker-compose.yml             RabbitMQ + Producer + 3x Consumer
├── TESTING.md
└── RabbitMiniLab.sln
```
