using KitchenWorker;
using KitchenWorker.Data;
using Npgsql;

var builder = Host.CreateApplicationBuilder(args);
var connectionString = builder.Configuration.GetConnectionString("Postgres")
    ?? throw new InvalidOperationException("ConnectionStrings:Postgres is required.");
builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(connectionString));
builder.Services.AddSingleton<OrderStatusStore>();
builder.Services.AddHostedService<Worker>();

var host = builder.Build();
host.Run();
