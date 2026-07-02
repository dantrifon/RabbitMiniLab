namespace ConsumerWorker.Models;

public record OrderMessage(
    Guid OrderId,
    string CustomerId,
    decimal Amount,
    string[] Items,
    DateTime CreatedAt);
