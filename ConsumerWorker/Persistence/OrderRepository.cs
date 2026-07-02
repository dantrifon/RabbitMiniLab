using Microsoft.Data.Sqlite;

namespace ConsumerWorker.Persistence;

public class OrderRepository : IOrderRepository
{
    private readonly string _connectionString;
    private readonly ILogger<OrderRepository> _logger;

    public OrderRepository(IConfiguration configuration, ILogger<OrderRepository> logger)
    {
        _connectionString = configuration.GetConnectionString("Orders")
            ?? "Data Source=orders.db";
        _logger = logger;
    }

    public async Task SaveAsync(OrderRecord record, CancellationToken ct = default)
    {
        await using var conn = new SqliteConnection(_connectionString);
        await conn.OpenAsync(ct);

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            INSERT INTO orders (order_id, customer_id, amount, item_count, processed_at)
            VALUES ($orderId, $customerId, $amount, $itemCount, $processedAt)
            """;

        cmd.Parameters.AddWithValue("$orderId", record.OrderId.ToString());
        cmd.Parameters.AddWithValue("$customerId", record.CustomerId);
        cmd.Parameters.AddWithValue("$amount", (double)record.Amount);
        cmd.Parameters.AddWithValue("$itemCount", record.ItemCount);
        cmd.Parameters.AddWithValue("$processedAt", record.ProcessedAt.ToString("O"));

        await cmd.ExecuteNonQueryAsync(ct);

        _logger.LogInformation("[DB] Order {OrderId} saved to orders.db", record.OrderId);
    }
}
