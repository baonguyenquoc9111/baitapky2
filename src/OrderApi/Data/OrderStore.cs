using System.Text.Json;
using Npgsql;
using OrderApi.Models;
using Shared;

namespace OrderApi.Data;

public sealed class OrderStore(NpgsqlDataSource dataSource)
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    public async Task InitializeAsync(CancellationToken cancellationToken = default)
    {
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = new NpgsqlCommand(
            """
            CREATE TABLE IF NOT EXISTS menu_items (
                id SERIAL PRIMARY KEY,
                name TEXT NOT NULL UNIQUE,
                description TEXT NOT NULL DEFAULT '',
                price NUMERIC(10, 2) NOT NULL CHECK (price >= 0),
                available BOOLEAN NOT NULL DEFAULT TRUE
            );

            CREATE TABLE IF NOT EXISTS orders (
                id UUID PRIMARY KEY,
                customer_name TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'Pending'
                    CHECK (status IN ('Pending', 'Preparing', 'Ready', 'Cancelled')),
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );

            CREATE TABLE IF NOT EXISTS order_items (
                id SERIAL PRIMARY KEY,
                order_id UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
                menu_item_id INTEGER NOT NULL REFERENCES menu_items(id),
                item_name TEXT NOT NULL,
                quantity INTEGER NOT NULL CHECK (quantity > 0),
                unit_price NUMERIC(10, 2) NOT NULL CHECK (unit_price >= 0)
            );

            CREATE TABLE IF NOT EXISTS outbox_messages (
                id BIGSERIAL PRIMARY KEY,
                event_type TEXT NOT NULL,
                payload JSONB NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                published_at TIMESTAMPTZ
            );

            INSERT INTO menu_items (name, description, price)
            VALUES
                ('Phở bò', 'Phở bò truyền thống, nước dùng ninh kỹ', 55000),
                ('Bún chả', 'Bún chả Hà Nội với thịt nướng than hoa', 50000),
                ('Cơm gà', 'Cơm gà thơm mềm cùng sốt nhà làm', 45000),
                ('Gỏi cuốn', 'Gỏi cuốn tôm thịt tươi mát', 35000)
            ON CONFLICT (name) DO NOTHING;
            """,
            connection);
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    public async Task<IReadOnlyList<MenuItemResponse>> GetMenuAsync(CancellationToken cancellationToken)
    {
        const string sql = """
            SELECT id, name, description, price
            FROM menu_items
            WHERE available = TRUE
            ORDER BY id;
            """;

        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = new NpgsqlCommand(sql, connection);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        var items = new List<MenuItemResponse>();
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new MenuItemResponse(
                reader.GetInt32(0),
                reader.GetString(1),
                reader.GetString(2),
                reader.GetDecimal(3)));
        }

        return items;
    }

    public Task<IReadOnlyList<OrderResponse>> GetOrdersAsync(CancellationToken cancellationToken) =>
        ReadOrdersAsync(null, cancellationToken);

    public async Task<OrderResponse?> GetOrderAsync(Guid id, CancellationToken cancellationToken)
    {
        var orders = await ReadOrdersAsync(id, cancellationToken);
        return orders.FirstOrDefault();
    }

    public async Task<OrderResponse> CreateOrderAsync(
        CreateOrderRequest request,
        CancellationToken cancellationToken)
    {
        var items = request.Items!;
        var orderId = Guid.NewGuid();
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        const string menuSql = """
            SELECT id, name, price
            FROM menu_items
            WHERE id = ANY(@ids) AND available = TRUE;
            """;
        await using var menuCommand = new NpgsqlCommand(menuSql, connection, transaction);
        menuCommand.Parameters.AddWithValue("ids", items.Select(item => item.MenuItemId).ToArray());
        var menuById = new Dictionary<int, (string Name, decimal Price)>();
        await using (var reader = await menuCommand.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                menuById.Add(reader.GetInt32(0), (reader.GetString(1), reader.GetDecimal(2)));
            }
        }

        if (menuById.Count != items.Count)
        {
            throw new UnavailableMenuItemsException("One or more menu items are unavailable.");
        }

        await using (var orderCommand = new NpgsqlCommand(
            "INSERT INTO orders (id, customer_name) VALUES (@id, @customerName);",
            connection,
            transaction))
        {
            orderCommand.Parameters.AddWithValue("id", orderId);
            orderCommand.Parameters.AddWithValue("customerName", request.CustomerName!.Trim());
            await orderCommand.ExecuteNonQueryAsync(cancellationToken);
        }

        foreach (var item in items)
        {
            var menuItem = menuById[item.MenuItemId];
            await using var itemCommand = new NpgsqlCommand(
                """
                INSERT INTO order_items (order_id, menu_item_id, item_name, quantity, unit_price)
                VALUES (@orderId, @menuItemId, @name, @quantity, @unitPrice);
                """,
                connection,
                transaction);
            itemCommand.Parameters.AddWithValue("orderId", orderId);
            itemCommand.Parameters.AddWithValue("menuItemId", item.MenuItemId);
            itemCommand.Parameters.AddWithValue("name", menuItem.Name);
            itemCommand.Parameters.AddWithValue("quantity", item.Quantity);
            itemCommand.Parameters.AddWithValue("unitPrice", menuItem.Price);
            await itemCommand.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var outboxCommand = new NpgsqlCommand(
            """
            INSERT INTO outbox_messages (event_type, payload)
            VALUES ('OrderPlaced', jsonb_build_object('orderId', @orderId));
            """,
            connection,
            transaction))
        {
            outboxCommand.Parameters.AddWithValue("orderId", orderId);
            await outboxCommand.ExecuteNonQueryAsync(cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);
        return (await GetOrderAsync(orderId, cancellationToken))!;
    }

    private async Task<IReadOnlyList<OrderResponse>> ReadOrdersAsync(Guid? id, CancellationToken cancellationToken)
    {
        const string sql = """
            SELECT
                o.id,
                o.customer_name,
                o.status,
                o.created_at,
                COALESCE(
                    json_agg(json_build_object(
                        'menuItemId', oi.menu_item_id,
                        'name', oi.item_name,
                        'quantity', oi.quantity,
                        'unitPrice', oi.unit_price
                    )) FILTER (WHERE oi.id IS NOT NULL),
                    '[]'
                )::text
            FROM orders o
            LEFT JOIN order_items oi ON oi.order_id = o.id
            WHERE (@id::uuid IS NULL OR o.id = @id)
            GROUP BY o.id
            ORDER BY o.created_at DESC
            LIMIT 100;
            """;

        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddWithValue("id", (object?)id ?? DBNull.Value);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        var orders = new List<OrderResponse>();
        while (await reader.ReadAsync(cancellationToken))
        {
            var items = JsonSerializer.Deserialize<List<OrderItemResponse>>(reader.GetString(4), JsonOptions) ?? [];
            orders.Add(new OrderResponse(
                reader.GetGuid(0),
                reader.GetString(1),
                reader.GetString(2),
                reader.GetFieldValue<DateTimeOffset>(3),
                items));
        }

        return orders;
    }
}
