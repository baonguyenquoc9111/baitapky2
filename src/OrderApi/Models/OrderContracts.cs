namespace OrderApi.Models;

public sealed record CreateOrderRequest(string? CustomerName, List<CreateOrderItemRequest>? Items);

public sealed record CreateOrderItemRequest(int MenuItemId, int Quantity);

public sealed record MenuItemResponse(int Id, string Name, string Description, decimal Price);

public sealed record OrderItemResponse(int MenuItemId, string Name, int Quantity, decimal UnitPrice);

public sealed record OrderResponse(
    Guid Id,
    string CustomerName,
    string Status,
    DateTimeOffset CreatedAt,
    IReadOnlyList<OrderItemResponse> Items);

public sealed class UnavailableMenuItemsException(string message) : Exception(message);
