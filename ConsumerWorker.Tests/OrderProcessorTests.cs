using ConsumerWorker.Models;
using ConsumerWorker.Persistence;
using Microsoft.Extensions.Logging;
using Moq;
using RabbitMinLab.ConsumerWorker.Services;

namespace ConsumerWorker.Tests;

public class OrderProcessorTests
{
    private readonly Mock<ILogger<OrderProcessor>> _loggerMock = new();
    private readonly Mock<IOrderRepository> _repoMock = new();

    private OrderProcessor CreateSut() =>
        new OrderProcessor(_loggerMock.Object, _repoMock.Object);

    // -------------------------------------------------------------------------
    // Happy path
    // -------------------------------------------------------------------------

    [Fact]
    public async Task ProcessAsync_ValidOrder_CallsSaveOnce()
    {
        // Arrange
        var order = new OrderMessage(
            Guid.NewGuid(), "CUST-001", 99.99m, ["item-A", "item-B"], DateTime.UtcNow);

        // Act
        await CreateSut().ProcessAsync(order);

        // Assert — repository was called exactly once with matching OrderId
        _repoMock.Verify(
            r => r.SaveAsync(
                It.Is<OrderRecord>(rec => rec.OrderId == order.OrderId),
                default),
            Times.Once);
    }

    [Fact]
    public async Task ProcessAsync_ValidOrder_RecordFieldsMappedCorrectly()
    {
        // Arrange
        var items = new[] { "item-A", "item-B", "item-C" };
        var order = new OrderMessage(
            Guid.NewGuid(), "CUST-002", 150m, items, DateTime.UtcNow);

        // Act
        await CreateSut().ProcessAsync(order);

        // Assert
        _repoMock.Verify(
            r => r.SaveAsync(
                It.Is<OrderRecord>(rec =>
                    rec.OrderId == order.OrderId &&
                    rec.CustomerId == "CUST-002" &&
                    rec.Amount == 150m &&
                    rec.ItemCount == 3),
                default),
            Times.Once);
    }

    // -------------------------------------------------------------------------
    // Failure path
    // -------------------------------------------------------------------------

    [Fact]
    public async Task ProcessAsync_FailCustomer_ThrowsInvalidOperationException()
    {
        var order = new OrderMessage(
            Guid.NewGuid(), "fail-customer", 10m, ["item-X"], DateTime.UtcNow);

        await Assert.ThrowsAsync<InvalidOperationException>(
            () => CreateSut().ProcessAsync(order));
    }

    [Fact]
    public async Task ProcessAsync_FailCustomer_RepositoryNeverCalled()
    {
        // Arrange
        var order = new OrderMessage(
            Guid.NewGuid(), "fail-customer", 10m, ["item-X"], DateTime.UtcNow);

        // Act — ignore the exception
        try { await CreateSut().ProcessAsync(order); } catch { }

        // Assert — save must NOT be called when processing fails
        _repoMock.Verify(
            r => r.SaveAsync(It.IsAny<OrderRecord>(), default),
            Times.Never);
    }

    [Fact]
    public async Task ProcessAsync_FailCustomer_ExceptionContainsCustomerId()
    {
        var customerId = "fail-customer-007";
        var order = new OrderMessage(
            Guid.NewGuid(), customerId, 10m, [], DateTime.UtcNow);

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(
            () => CreateSut().ProcessAsync(order));

        Assert.Contains(customerId, ex.Message);
    }

    [Fact]
    public async Task ProcessAsync_FailCaseInsensitive_ThrowsForUppercaseFail()
    {
        var order = new OrderMessage(
            Guid.NewGuid(), "FAIL-CUSTOMER", 10m, [], DateTime.UtcNow);

        await Assert.ThrowsAsync<InvalidOperationException>(
            () => CreateSut().ProcessAsync(order));
    }
}
