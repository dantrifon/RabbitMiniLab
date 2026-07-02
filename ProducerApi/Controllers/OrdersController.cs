namespace ProducerApi.Controllers;

using Microsoft.AspNetCore.Mvc;
using ProducerApi.Messaging;
using ProducerApi.Models;

[ApiController]
[Route("api/orders")]
public class OrdersController : ControllerBase
{
    private readonly IOrderPublisher _publisher;

    public OrdersController(IOrderPublisher publisher)
    {
        _publisher = publisher;
    }

    [HttpPost]
    public async Task<IActionResult> Publish(
        [FromBody] PlaceOrderRequest request,
        CancellationToken ct)
    {
        var order = new OrderMessage(
            OrderId: Guid.NewGuid(),
            CustomerId: request.CustomerId,
            Amount: request.Amount,
            Items: request.Items,
            CreatedAt: DateTime.UtcNow);

        await _publisher.PublishAsync(order, ct);

        return Ok(new { orderId = order.OrderId, published = true });
    }
}

/// <summary>
/// HTTP request body. Use customerId containing "fail" to trigger the retry + DLQ path.
/// </summary>
public record PlaceOrderRequest(
    string CustomerId,
    decimal Amount,
    string[] Items);
