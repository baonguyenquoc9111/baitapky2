namespace Shared;

public sealed record OrderPlacedMessage(Guid OrderId);

public sealed record OrderStatusMessage(Guid OrderId, string Status, DateTimeOffset UpdatedAt);
