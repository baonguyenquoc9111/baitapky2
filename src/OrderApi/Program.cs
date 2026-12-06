using System.Text.Json;
using Microsoft.AspNetCore.Http.HttpResults;
using Npgsql;
using OrderApi.Data;
using OrderApi.Messaging;
using OrderApi.Models;

var builder = WebApplication.CreateBuilder(args);
var connectionString = builder.Configuration.GetConnectionString("Postgres")
    ?? throw new InvalidOperationException("ConnectionStrings:Postgres is required.");

builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(connectionString));
builder.Services.AddSingleton<OrderStore>();
builder.Services.AddHostedService<OutboxPublisher>();

var app = builder.Build();

await app.Services.GetRequiredService<OrderStore>().InitializeAsync();

app.MapGet("/health", async (NpgsqlDataSource dataSource, CancellationToken cancellationToken) =>
{
    await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
    await using var command = new NpgsqlCommand("SELECT 1", connection);
    await command.ExecuteScalarAsync(cancellationToken);
    return Results.Ok(new { status = "ok" });
});

app.MapGet("/menu", async (OrderStore store, CancellationToken cancellationToken) =>
    Results.Ok(await store.GetMenuAsync(cancellationToken)));

app.MapPost("/orders", async Task<Results<Created<OrderResponse>, ValidationProblem>> (
    CreateOrderRequest request,
    OrderStore store,
    ILogger<Program> logger,
    CancellationToken cancellationToken) =>
{
    var errors = Validate(request);
    if (errors.Count > 0)
    {
        return TypedResults.ValidationProblem(errors);
    }

    try
    {
        var order = await store.CreateOrderAsync(request, cancellationToken);
        logger.LogInformation("Order {OrderId} created for {CustomerName}", order.Id, order.CustomerName);
        return TypedResults.Created($"/orders/{order.Id}", order);
    }
    catch (UnavailableMenuItemsException exception)
    {
        return TypedResults.ValidationProblem(new Dictionary<string, string[]>
        {
            ["items"] = [exception.Message],
        });
    }
});

app.MapGet("/orders", async (OrderStore store, CancellationToken cancellationToken) =>
    Results.Ok(await store.GetOrdersAsync(cancellationToken)));

app.MapGet("/orders/{id:guid}", async Task<Results<Ok<OrderResponse>, NotFound>> (
    Guid id,
    OrderStore store,
    CancellationToken cancellationToken) =>
{
    var order = await store.GetOrderAsync(id, cancellationToken);
    return order is null ? TypedResults.NotFound() : TypedResults.Ok(order);
});

app.Run();

static Dictionary<string, string[]> Validate(CreateOrderRequest request)
{
    var errors = new Dictionary<string, string[]>();
    var customerName = request.CustomerName?.Trim();
    if (string.IsNullOrEmpty(customerName) || customerName.Length > 100)
    {
        errors["customerName"] = ["Customer name is required and must be at most 100 characters."];
    }

    if (request.Items is not { Count: > 0 and <= 20 })
    {
        errors["items"] = ["An order must contain between 1 and 20 items."];
        return errors;
    }

    if (request.Items.Any(item => item.MenuItemId <= 0 || item.Quantity is < 1 or > 20))
    {
        errors["items"] = ["Menu item ids must be positive and quantities must be between 1 and 20."];
    }
    else if (request.Items.Select(item => item.MenuItemId).Distinct().Count() != request.Items.Count)
    {
        errors["items"] = ["Each menu item can only appear once."];
    }

    return errors;
}

public partial class Program;
