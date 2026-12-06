using Npgsql;

namespace KitchenWorker.Data;

public sealed class OrderStatusStore(NpgsqlDataSource dataSource)
{
    public async Task<bool?> StartPreparingAsync(Guid orderId, CancellationToken cancellationToken)
    {
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        string? status;
        await using (var command = new NpgsqlCommand(
            """
            UPDATE orders
            SET status = 'Preparing'
            WHERE id = @orderId AND status = 'Pending'
            RETURNING status;
            """,
            connection,
            transaction))
        {
            command.Parameters.AddWithValue("orderId", orderId);
            status = (string?)await command.ExecuteScalarAsync(cancellationToken);
        }

        if (status is null)
        {
            await using var currentStatus = new NpgsqlCommand(
                "SELECT status FROM orders WHERE id = @orderId;",
                connection,
                transaction);
            currentStatus.Parameters.AddWithValue("orderId", orderId);
            status = (string?)await currentStatus.ExecuteScalarAsync(cancellationToken);
        }

        if (status == "Preparing")
        {
            await AddStatusOutboxAsync(connection, transaction, orderId, status, cancellationToken);
            await transaction.CommitAsync(cancellationToken);
            return true;
        }

        await transaction.CommitAsync(cancellationToken);
        return status is null ? null : false;
    }

    public async Task<bool> MarkReadyAsync(Guid orderId, CancellationToken cancellationToken)
    {
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using var command = new NpgsqlCommand(
            """
            UPDATE orders
            SET status = 'Ready'
            WHERE id = @orderId AND status = 'Preparing'
            RETURNING status;
            """,
            connection,
            transaction);
        command.Parameters.AddWithValue("orderId", orderId);
        var status = (string?)await command.ExecuteScalarAsync(cancellationToken);
        if (status is null)
        {
            await transaction.CommitAsync(cancellationToken);
            return false;
        }

        await AddStatusOutboxAsync(connection, transaction, orderId, status, cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        return true;
    }

    private static async Task AddStatusOutboxAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        Guid orderId,
        string status,
        CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(
            """
            INSERT INTO outbox_messages (event_type, payload)
            VALUES (
                'OrderStatusChanged',
                jsonb_build_object('orderId', @orderId, 'status', @status, 'updatedAt', NOW())
            );
            """,
            connection,
            transaction);
        command.Parameters.AddWithValue("orderId", orderId);
        command.Parameters.AddWithValue("status", status);
        await command.ExecuteNonQueryAsync(cancellationToken);
    }
}
