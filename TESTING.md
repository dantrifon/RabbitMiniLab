# Testing Guide

## Two complementary layers

| Layer | Technology | Purpose |
|---|---|---|
| Unit Tests | xUnit + Moq | Business logic in isolation — no RabbitMQ, no SQLite |
| Integration (manual) | `.http` file + SQLite query | End-to-end: publish → consume → verify DB |

---

## Unit Tests — `ConsumerWorker.Tests`

### What is tested

`OrderProcessor.ProcessAsync()` — core business logic:

| Test | Verifies |
|---|---|
| `ProcessAsync_ValidOrder_CallsSaveOnce` | Repository called exactly once on success |
| `ProcessAsync_ValidOrder_RecordFieldsMappedCorrectly` | All fields (OrderId, Amount, ItemCount) mapped correctly |
| `ProcessAsync_FailCustomer_ThrowsInvalidOperationException` | Exception thrown when customerId contains "fail" |
| `ProcessAsync_FailCustomer_RepositoryNeverCalled` | Repository NOT called when processing fails |
| `ProcessAsync_FailCustomer_ExceptionContainsCustomerId` | Exception message contains the failing customer id |
| `ProcessAsync_FailCaseInsensitive_ThrowsForUppercaseFail` | "FAIL" triggers the same path as "fail" |

### Run tests

```bash
dotnet test ConsumerWorker.Tests/ConsumerWorker.Tests.csproj
```

Or from solution root:
```bash
dotnet test RabbitMiniLab.sln
```

### Why Moq

`IOrderRepository` and `ILogger` are mocked — no SQLite file, no RabbitMQ broker needed.
Tests run in milliseconds with zero infrastructure.

```csharp
var repoMock = new Mock<IOrderRepository>();
var sut      = new OrderProcessor(loggerMock.Object, repoMock.Object);

await sut.ProcessAsync(order);

repoMock.Verify(
    r => r.SaveAsync(It.Is<OrderRecord>(rec => rec.OrderId == order.OrderId), default),
    Times.Once);
```

---

## SQLite Persistence — `ConsumerWorker`

Every successfully processed order is written to `orders.db` (SQLite).
The schema is created automatically on startup.

### Schema

```sql
CREATE TABLE IF NOT EXISTS orders (
    order_id     TEXT PRIMARY KEY,
    customer_id  TEXT NOT NULL,
    amount       REAL NOT NULL,
    item_count   INTEGER NOT NULL,
    processed_at TEXT NOT NULL
)
```

### Verify after an end-to-end test

```bash
# Send a normal order
POST http://localhost:5148/api/orders
{ "customerId": "CUST-001", "amount": 99.99, "items": ["item-A"] }

# Then query the database
sqlite3 ConsumerWorker/orders.db "SELECT * FROM orders;"
```

Expected output:
```
3a4b...|CUST-001|99.99|1|2026-07-02T12:00:00.000Z
```

### File location

```
ConsumerWorker/
    orders.db    ← created at runtime, next to the binary
```

The path is configured in `appsettings.json`:
```json
"ConnectionStrings": {
    "Orders": "Data Source=orders.db"
}
```

---

## Summary

```
Send POST /api/orders
         │
         ▼
  ConsumerWorker processes message
         │
         ▼
  OrderProcessor.ProcessAsync()
         │
   ┌─────┴────────┐
success         exception
   │                │
IOrderRepository  retry / DLQ
SaveAsync()
   │
orders.db
```

Unit tests cover the processor in isolation.
SQLite confirms the full pipeline actually writes data.
