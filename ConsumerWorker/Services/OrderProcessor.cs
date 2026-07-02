using ConsumerWorker.Models;
using ConsumerWorker.Persistence;

namespace RabbitMinLab.ConsumerWorker.Services;

public class OrderProcessor : IOrderProcessor
{
    private readonly ILogger<OrderProcessor> _logger;
    private readonly IOrderRepository _repository;

    public OrderProcessor(ILogger<OrderProcessor> logger, IOrderRepository repository)
    {
        _logger = logger;
        _repository = repository;
    }

    public async Task ProcessAsync(OrderMessage order)
    {
        _logger.LogInformation(
            "Processing order {OrderId} | Customer: {CustomerId} | Amount: {Amount:C} | Items: {ItemCount}",
            order.OrderId, order.CustomerId, order.Amount, order.Items.Length);

        // Simulate failure: customerId containing "fail" triggers the retry/DLQ path.
        // In production this would be a real business/infrastructure exception.
        if (order.CustomerId.Contains("fail", StringComparison.OrdinalIgnoreCase))
        {
            throw new InvalidOperationException(
                $"Simulated failure for customer '{order.CustomerId}'");
        }

        await Task.Delay(100); // Simulate: inventory reserve, payment charge, notification send

        var record = new OrderRecord(
            OrderId: order.OrderId,
            CustomerId: order.CustomerId,
            Amount: order.Amount,
            ItemCount: order.Items.Length,
            ProcessedAt: DateTime.UtcNow);

        await _repository.SaveAsync(record);

        _logger.LogInformation("Order {OrderId} processed and saved", order.OrderId);
    }
}