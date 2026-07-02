namespace ProducerApi.Messaging;

using Microsoft.Extensions.Options;
using ProducerApi.Models;
using ProducerApi.Options;
using RabbitMQ.Client;
using System.Text.Json;

/// <summary>
/// Publishes order messages to RabbitMQ.
/// Gets the long-lived connection from IRabbitMqConnectionProvider,
/// then creates a short-lived channel per publish and disposes it immediately.
/// </summary>
public class OrderPublisher : IOrderPublisher
{
    private readonly IRabbitMqConnectionProvider _connectionProvider;
    private readonly RabbitOptions _options;
    private readonly ILogger<OrderPublisher> _logger;

    public OrderPublisher(
        IRabbitMqConnectionProvider connectionProvider,
        IOptions<RabbitOptions> options,
        ILogger<OrderPublisher> logger)
    {
        _connectionProvider = connectionProvider;
        _options = options.Value;
        _logger = logger;
    }

    public async Task PublishAsync(OrderMessage order, CancellationToken ct = default)
    {
        var connection = await _connectionProvider.GetConnectionAsync(ct);

        // Channel is short-lived: created per operation, disposed when done.
        // This is intentional — channels are not thread-safe.
        await using var channel = await connection.CreateChannelAsync(cancellationToken: ct);

        // Declare exchange (idempotent).
        await channel.ExchangeDeclareAsync(
            exchange: _options.ExchangeName,
            type: _options.ExchangeType,
            durable: false,
            autoDelete: false,
            cancellationToken: ct);

        var body = JsonSerializer.SerializeToUtf8Bytes(order);

        var props = new BasicProperties
        {
            ContentType = "application/json",
            ContentEncoding = "UTF-8"
        };

        await channel.BasicPublishAsync(
            exchange: _options.ExchangeName,
            routingKey: _options.RoutingKey,
            mandatory: false,
            basicProperties: props,
            body: body,
            cancellationToken: ct);

        _logger.LogInformation(
            "[PUBLISH] OrderId={OrderId} Customer={CustomerId} Amount={Amount} -> '{Exchange}' [{RoutingKey}]",
            order.OrderId, order.CustomerId, order.Amount,
            _options.ExchangeName, _options.RoutingKey);
    }
}
