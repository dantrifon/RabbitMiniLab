namespace ConsumerWorker.Options;

public class RabbitOptions
{
    public string HostName { get; set; } = "localhost";
    public int Port { get; set; } = 5672;
    public string UserName { get; set; } = "guest";
    public string Password { get; set; } = "guest";
    public string QueueName { get; set; } = "";
    public string DeadLetterExchangeName { get; set; } = "";
    public string DeadLetterQueueName { get; set; } = "";
    public int MaxRetryCount { get; set; } = 3;
    public string ExchangeName { get; set; } = "";
    public string ExchangeType { get; set; } = "direct";
    public string RoutingKey { get; set; } = "";
}