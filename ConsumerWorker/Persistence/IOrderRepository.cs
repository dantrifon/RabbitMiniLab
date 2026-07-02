namespace ConsumerWorker.Persistence;

public interface IOrderRepository
{
    Task SaveAsync(OrderRecord record, CancellationToken ct = default);
}
