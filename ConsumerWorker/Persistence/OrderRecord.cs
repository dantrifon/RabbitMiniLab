namespace ConsumerWorker.Persistence;

public record OrderRecord(
    Guid OrderId,
    string CustomerId,
    decimal Amount,
    int ItemCount,
    DateTime ProcessedAt);
