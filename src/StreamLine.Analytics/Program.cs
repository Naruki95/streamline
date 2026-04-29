using StackExchange.Redis;
using RabbitMQ.Client;
using StreamLine.Analytics;

var builder = Host.CreateApplicationBuilder(args);

// 1. Connexion Redis (Singleton)
var redisConnectionString = builder.Configuration.GetConnectionString("Redis") ?? throw new InvalidOperationException("Redis HostName is missing in configuration.");
builder.Services.AddSingleton<IConnectionMultiplexer>(sp =>
    ConnectionMultiplexer.Connect(redisConnectionString));

// 2. Connexion RabbitMQ (Singleton)
builder.Services.AddSingleton<IConnectionFactory>(sp =>
    new ConnectionFactory
    {
      HostName = builder.Configuration["RabbitMQ:HostName"] ?? throw new InvalidOperationException("RabbitMQ HostName is missing in configuration.")
    });

builder.Services.AddHostedService<AnalyticsWorker>();

var host = builder.Build();
await host.RunAsync();
