namespace ProducerApi.Messaging;

using RabbitMQ.Client;

/// <summary>
/// Singleton that owns one long-lived RabbitMQ connection for the lifetime
/// of the application. Thread-safe lazy initialization via SemaphoreSlim.
/// </summary>
public sealed class RabbitMqConnectionProvider : IRabbitMqConnectionProvider
{
    private readonly ConnectionFactory _factory;
    private readonly ILogger<RabbitMqConnectionProvider> _logger;
    private readonly SemaphoreSlim _semaphore = new(1, 1);
    private IConnection? _connection;

    public RabbitMqConnectionProvider(
        ConnectionFactory factory,
        ILogger<RabbitMqConnectionProvider> logger)
    {
        _factory = factory;
        _logger = logger;
    }

    public async Task<IConnection> GetConnectionAsync(CancellationToken ct = default)
    {
        // Fast path: connection already open, no lock needed.
        if (_connection is { IsOpen: true })
            return _connection;

        // Slow path: acquire lock, then double-check before creating.
        await _semaphore.WaitAsync(ct);
        try
        {
            if (_connection is { IsOpen: true })
                return _connection;

            _logger.LogInformation("Opening RabbitMQ connection...");
            _connection = await _factory.CreateConnectionAsync(ct);
            _logger.LogInformation("RabbitMQ connection opened");

            return _connection;
        }
        finally
        {
            _semaphore.Release();
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_connection is not null)
            await _connection.DisposeAsync();

        _semaphore.Dispose();
    }
}
