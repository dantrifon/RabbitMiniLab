namespace ProducerApi.Messaging;

using RabbitMQ.Client;

public interface IRabbitMqConnectionProvider : IAsyncDisposable
{
    Task<IConnection> GetConnectionAsync(CancellationToken ct = default);
}
