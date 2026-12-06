using System.Text.Json;
using KitchenWorker.Data;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Shared;

namespace KitchenWorker;

public sealed class Worker(
    ILogger<Worker> logger,
    IConfiguration configuration,
    OrderStatusStore orderStatusStore) : BackgroundService
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var factory = new ConnectionFactory
        {
            Uri = new Uri(configuration["RabbitMq:Uri"]
                ?? throw new InvalidOperationException("RabbitMq:Uri is required.")),
            AutomaticRecoveryEnabled = true,
            NetworkRecoveryInterval = TimeSpan.FromSeconds(5),
        };

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await using var connection = await factory.CreateConnectionAsync(stoppingToken);
                await using var channel = await connection.CreateChannelAsync(cancellationToken: stoppingToken);
                await channel.QueueDeclareAsync(
                    MessagingTopology.OrderPlacedQueue, true, false, false, cancellationToken: stoppingToken);
                await channel.QueueDeclareAsync(
                    MessagingTopology.OrderStatusQueue, true, false, false, cancellationToken: stoppingToken);
                await channel.BasicQosAsync(0, 1, false, stoppingToken);

                var consumer = new AsyncEventingBasicConsumer(channel);
                consumer.ReceivedAsync += async (_, delivery) =>
                {
                    try
                    {
                        var message = JsonSerializer.Deserialize<OrderPlacedMessage>(delivery.Body.Span, JsonOptions)
                            ?? throw new JsonException("Order message was empty.");
                        await ProcessOrderAsync(message, stoppingToken);
                        await channel.BasicAckAsync(delivery.DeliveryTag, false, stoppingToken);
                    }
                    catch (JsonException exception)
                    {
                        logger.LogError(exception, "Discarding malformed order message {DeliveryTag}", delivery.DeliveryTag);
                        await channel.BasicNackAsync(delivery.DeliveryTag, false, false, stoppingToken);
                    }
                    catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                    {
                        throw;
                    }
                    catch (Exception exception)
                    {
                        logger.LogError(exception, "Order processing failed; message will be retried.");
                        await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
                        await channel.BasicNackAsync(delivery.DeliveryTag, false, true, stoppingToken);
                    }
                };

                await channel.BasicConsumeAsync(
                    MessagingTopology.OrderPlacedQueue,
                    autoAck: false,
                    consumer,
                    stoppingToken);
                logger.LogInformation("Kitchen worker is consuming orders.");

                while (!stoppingToken.IsCancellationRequested && connection.IsOpen && channel.IsOpen)
                {
                    await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken);
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception exception)
            {
                logger.LogWarning(exception, "Kitchen worker connection unavailable; retrying in 5 seconds.");
                await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
            }
        }
    }

    private async Task ProcessOrderAsync(OrderPlacedMessage message, CancellationToken cancellationToken)
    {
        var started = await orderStatusStore.StartPreparingAsync(message.OrderId, cancellationToken);
        if (started is null)
        {
            logger.LogInformation("Order {OrderId} is already complete or unavailable.", message.OrderId);
            return;
        }

        if (started.Value)
        {
            logger.LogInformation("Order {OrderId} is now Preparing.", message.OrderId);
        }

        var seconds = Math.Clamp(configuration.GetValue("Kitchen:PreparationSeconds", 5), 0, 3600);
        await Task.Delay(TimeSpan.FromSeconds(seconds), cancellationToken);

        if (await orderStatusStore.MarkReadyAsync(message.OrderId, cancellationToken))
        {
            logger.LogInformation("Order {OrderId} is now Ready.", message.OrderId);
        }
    }
}
