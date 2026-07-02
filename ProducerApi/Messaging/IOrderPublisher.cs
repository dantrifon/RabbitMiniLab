namespace ProducerApi.Messaging;

using ProducerApi.Models;

public interface IOrderPublisher
{
    Task PublishAsync(OrderMessage order, CancellationToken ct = default);
}
