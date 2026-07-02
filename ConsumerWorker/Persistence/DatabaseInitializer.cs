using Microsoft.Data.Sqlite;

namespace ConsumerWorker.Persistence;

/// <summary>
/// Creates the SQLite schema on application startup if it does not exist.
/// </summary>
public class DatabaseInitializer
{
    private readonly string _connectionString;

    public DatabaseInitializer(IConfiguration configuration)
    {
        _connectionString = configuration.GetConnectionString("Orders")
            ?? "Data Source=orders.db";
    }

    public async Task InitializeAsync()
    {
        await using var conn = new SqliteConnection(_connectionString);
        await conn.OpenAsync();

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            CREATE TABLE IF NOT EXISTS orders (
                order_id     TEXT PRIMARY KEY,
                customer_id  TEXT NOT NULL,
                amount       REAL NOT NULL,
                item_count   INTEGER NOT NULL,
                processed_at TEXT NOT NULL
            )
            """;

        await cmd.ExecuteNonQueryAsync();
    }
}
