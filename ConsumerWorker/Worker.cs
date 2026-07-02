using ConsumerWorker.Models;
using ConsumerWorker.Options;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMinLab.ConsumerWorker.Services;
using System.Text.Json;

namespace ConsumerWorker;

public class Worker : BackgroundService
{
    private readonly ILogger<Worker> _logger;
    private readonly IOrderProcessor _orderProcessor;
    private readonly ConnectionFactory _connectionFactory;
    private readonly RabbitOptions _rabbitOptions;

    private const string RetryCountHeader = "x-retry-count";

    public Worker(
        ILogger<Worker> logger,
        IOrderProcessor orderProcessor,
        ConnectionFactory connectionFactory,
        IOptions<RabbitOptions> rabbitOptions)
    {
        _logger = logger;
        _orderProcessor = orderProcessor;
        _connectionFactory = connectionFactory;
        _rabbitOptions = rabbitOptions.Value;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // Retry initial connection — broker may not be ready on container startup.
        // AutorecoveringConnection handles reconnects AFTER the first connection;
        // this loop handles the first attempt.
        await using var connection = await ConnectWithRetryAsync(stoppingToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: stoppingToken);

        await SetupTopologyAsync(channel, stoppingToken);

        // Prefetch limit: broker sends at most 1 unacknowledged message per consumer.
        // Without this, one fast consumer could grab the entire queue before others connect.
        await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 1, global: false,
            cancellationToken: stoppingToken);

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += async (_, ea) =>
        {
            var body = ea.Body.ToArray();
            var retryCount = ReadRetryCount(ea.BasicProperties.Headers);

            // Deserialize — invalid JSON goes straight to DLQ, no retry.
            OrderMessage? order;
            try
            {
                order = JsonSerializer.Deserialize<OrderMessage>(body);
            }
            catch (JsonException ex)
            {
                _logger.LogError(ex, "[INVALID] Cannot deserialize message body. Sending to DLQ.");
                await channel.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: false, cancellationToken: stoppingToken);
                return;
            }

            if (order is null)
            {
                _logger.LogError("[INVALID] Deserialized message is null. Sending to DLQ.");
                await channel.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: false, cancellationToken: stoppingToken);
                return;
            }

            _logger.LogInformation(
                "[Attempt {Attempt}/{Max}] OrderId={OrderId} Customer={CustomerId}",
                retryCount + 1, _rabbitOptions.MaxRetryCount + 1, order.OrderId, order.CustomerId);

            try
            {
                await _orderProcessor.ProcessAsync(order);

                await channel.BasicAckAsync(
                    deliveryTag: ea.DeliveryTag,
                    multiple: false,
                    cancellationToken: stoppingToken);

                _logger.LogInformation("[ACK] Order {OrderId} acknowledged", order.OrderId);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "[FAIL] Order {OrderId} failed on attempt {Attempt}", order.OrderId, retryCount + 1);

                if (retryCount < _rabbitOptions.MaxRetryCount)
                {
                    await RepublishForRetryAsync(channel, body, ea.BasicProperties.Headers, retryCount, stoppingToken);

                    await channel.BasicAckAsync(
                        deliveryTag: ea.DeliveryTag,
                        multiple: false,
                        cancellationToken: stoppingToken);

                    _logger.LogInformation("[RETRY] Order {OrderId} requeued as attempt {Next}", order.OrderId, retryCount + 2);
                }
                else
                {
                    await channel.BasicNackAsync(
                        deliveryTag: ea.DeliveryTag,
                        multiple: false,
                        requeue: false,
                        cancellationToken: stoppingToken);

                    _logger.LogError(
                        "[DLQ] Order {OrderId} exceeded max retries ({Max}). Sent to '{DLQ}'",
                        order.OrderId, _rabbitOptions.MaxRetryCount + 1, _rabbitOptions.DeadLetterQueueName);
                }
            }
        };

        await channel.BasicConsumeAsync(
            queue: _rabbitOptions.QueueName,
            autoAck: false,
            consumer: consumer,
            cancellationToken: stoppingToken);

        _logger.LogInformation(
            "Consumer started. Listening on '{Queue}' | DLQ: '{DLQ}' | Max retries: {Max}",
            _rabbitOptions.QueueName, _rabbitOptions.DeadLetterQueueName, _rabbitOptions.MaxRetryCount);

        await Task.Delay(Timeout.Infinite, stoppingToken);
    }

    // -------------------------------------------------------------------------
    // Startup retry
    // -------------------------------------------------------------------------

    private async Task<IConnection> ConnectWithRetryAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                var connection = await _connectionFactory.CreateConnectionAsync(ct);
                _logger.LogInformation("RabbitMQ connection established");
                return connection;
            }
            catch (Exception ex)
            {
                _logger.LogWarning("RabbitMQ not ready — retrying in 3 s ({Message})", ex.Message);
                await Task.Delay(TimeSpan.FromSeconds(3), ct);
            }
        }

        throw new OperationCanceledException(ct);
    }

    // -------------------------------------------------------------------------
    // Topology setup
    // -------------------------------------------------------------------------

    private async Task SetupTopologyAsync(IChannel channel, CancellationToken ct)
    {
        // 1. Dead-letter exchange (direct) — receives rejected messages from main queue
        await channel.ExchangeDeclareAsync(
            exchange: _rabbitOptions.DeadLetterExchangeName,
            type: ExchangeType.Direct,
            durable: false,
            autoDelete: false,
            cancellationToken: ct);

        // 2. Dead-letter queue — holds messages that exceeded retry limit
        await channel.QueueDeclareAsync(
            queue: _rabbitOptions.DeadLetterQueueName,
            durable: false,
            exclusive: false,
            autoDelete: false,
            arguments: null,
            cancellationToken: ct);

        // 3. Bind DLQ to DLX using the DLQ name as routing key
        await channel.QueueBindAsync(
            queue: _rabbitOptions.DeadLetterQueueName,
            exchange: _rabbitOptions.DeadLetterExchangeName,
            routingKey: _rabbitOptions.DeadLetterQueueName,
            cancellationToken: ct);

        // 4. Main exchange — producer publishes here
        await channel.ExchangeDeclareAsync(
            exchange: _rabbitOptions.ExchangeName,
            type: _rabbitOptions.ExchangeType,
            durable: false,
            autoDelete: false,
            cancellationToken: ct);

        // 5. Main queue — on Nack(requeue:false) messages route to DLX
        //    NOTE: if this queue already exists without x-dead-letter-exchange,
        //    delete it first via the RabbitMQ management UI (http://localhost:15672)
        await channel.QueueDeclareAsync(
            queue: _rabbitOptions.QueueName,
            durable: false,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-dead-letter-exchange"] = _rabbitOptions.DeadLetterExchangeName,
                ["x-dead-letter-routing-key"] = _rabbitOptions.DeadLetterQueueName
            },
            cancellationToken: ct);

        // 6. Bind main queue to main exchange with routing key
        await channel.QueueBindAsync(
            queue: _rabbitOptions.QueueName,
            exchange: _rabbitOptions.ExchangeName,
            routingKey: _rabbitOptions.RoutingKey,
            cancellationToken: ct);

        _logger.LogInformation(
            "Topology ready: '{Exchange}' --[{RoutingKey}]--> '{Queue}' | DLX '{DLX}' -> '{DLQ}'",
            _rabbitOptions.ExchangeName, _rabbitOptions.RoutingKey, _rabbitOptions.QueueName,
            _rabbitOptions.DeadLetterExchangeName, _rabbitOptions.DeadLetterQueueName);
    }

    // -------------------------------------------------------------------------
    // Retry helpers
    // -------------------------------------------------------------------------

    private static int ReadRetryCount(IDictionary<string, object?>? headers)
    {
        if (headers is null || !headers.TryGetValue(RetryCountHeader, out var raw))
            return 0;

        return Convert.ToInt32(raw);
    }

    private async Task RepublishForRetryAsync(
        IChannel channel,
        byte[] body,
        IDictionary<string, object?>? incomingHeaders,
        int currentRetryCount,
        CancellationToken ct)
    {
        var headers = incomingHeaders is not null
            ? new Dictionary<string, object?>(incomingHeaders)
            : new Dictionary<string, object?>();

        headers[RetryCountHeader] = currentRetryCount + 1;

        var props = new BasicProperties
        {
            Headers = headers,
            ContentType = "application/json",
            ContentEncoding = "UTF-8"
        };

        await channel.BasicPublishAsync(
            exchange: "",
            routingKey: _rabbitOptions.QueueName,
            mandatory: false,
            basicProperties: props,
            body: body,
            cancellationToken: ct);
    }
}

