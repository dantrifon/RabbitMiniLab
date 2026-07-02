using ConsumerWorker.Models;

namespace RabbitMinLab.ConsumerWorker.Services;

public interface IOrderProcessor
{
    Task ProcessAsync(OrderMessage order);
}