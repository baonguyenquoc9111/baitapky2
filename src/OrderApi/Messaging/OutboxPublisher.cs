using System.Text;
using Microsoft.Extensions.Hosting;
using Npgsql;
using RabbitMQ.Client;
using Shared;

namespace OrderApi.Messaging;

public sealed class OutboxPublisher(
    NpgsqlDataSource dataSource,
    IConfiguration configuration,
    ILogger<OutboxPublisher> logger) : BackgroundService
{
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
                await using var channel = await connection.CreateChannelAsync(
                    new CreateChannelOptions(
                        publisherConfirmationsEnabled: true,
                        publisherConfirmationTrackingEnabled: true),
                    stoppingToken);
                await channel.QueueDeclareAsync(
                    MessagingTopology.OrderPlacedQueue, true, false, false, cancellationToken: stoppingToken);
                await channel.QueueDeclareAsync(
                    MessagingTopology.OrderStatusQueue, true, false, false, cancellationToken: stoppingToken);

                while (!stoppingToken.IsCancellationRequested && connection.IsOpen && channel.IsOpen)
                {
                    if (!await PublishBatchAsync(channel, stoppingToken))
                    {
                        await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken);
                    }
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception exception)
            {
                logger.LogWarning(exception, "RabbitMQ outbox publisher unavailable; retrying in 5 seconds.");
                await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
            }
        }
    }

    private async Task<bool> PublishBatchAsync(IChannel channel, CancellationToken cancellationToken)
    {
        var messages = new List<(long Id, string Type, byte[] Payload)>();
        await using (var connection = await dataSource.OpenConnectionAsync(cancellationToken))
        await using (var command = new NpgsqlCommand(
            """
            SELECT id, event_type, payload::text
            FROM outbox_messages
            WHERE published_at IS NULL
            ORDER BY id
            LIMIT 20;
            """,
            connection))
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                messages.Add((reader.GetInt64(0), reader.GetString(1), Encoding.UTF8.GetBytes(reader.GetString(2))));
            }
        }

        foreach (var message in messages)
        {
            var queue = message.Type switch
            {
                "OrderPlaced" => MessagingTopology.OrderPlacedQueue,
                "OrderStatusChanged" => MessagingTopology.OrderStatusQueue,
                _ => throw new InvalidOperationException($"Unknown outbox event type: {message.Type}"),
            };
            var properties = new BasicProperties
            {
                Persistent = true,
                ContentType = "application/json",
            };
            await channel.BasicPublishAsync(
                exchange: string.Empty,
                routingKey: queue,
                mandatory: true,
                basicProperties: properties,
                body: message.Payload,
                cancellationToken);

            await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
            await using var command = new NpgsqlCommand(
                "UPDATE outbox_messages SET published_at = NOW() WHERE id = @id AND published_at IS NULL;",
                connection);
            command.Parameters.AddWithValue("id", message.Id);
            await command.ExecuteNonQueryAsync(cancellationToken);
            logger.LogInformation("Published {EventType} outbox message {MessageId}", message.Type, message.Id);
        }

        return messages.Count > 0;
    }
}
