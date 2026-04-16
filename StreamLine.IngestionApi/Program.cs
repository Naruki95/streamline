using RabbitMQ.Client;
using System.Text;
using System.Text.Json;

var builder = WebApplication.CreateBuilder(args);

// Injection de la connexion RabbitMQ en Singleton
builder.Services.AddSingleton<IConnectionFactory>(sp =>
    new ConnectionFactory { HostName = builder.Configuration["RabbitMQ:HostName"] ?? throw new InvalidOperationException("RabbitMQ HostName is missing in configuration.") });

var app = builder.Build();

app.MapPost("/ingest", async (SensorData data, IConnectionFactory factory, IConfiguration config) =>
{
  using var connection = await factory.CreateConnectionAsync();
  using var channel = await connection.CreateChannelAsync();

  var queueName = config["RabbitMQ:QueueName"];
  await channel.QueueDeclareAsync(queue: "sensor_data", durable: true, exclusive: false, autoDelete: false);

  var message = JsonSerializer.Serialize(data);
  var body = Encoding.UTF8.GetBytes(message);

  await channel.BasicPublishAsync(exchange: "", routingKey: "sensor_data", body: body);

  return Results.Accepted();
});

app.Run();

record SensorData(string DeviceId, double Temperature, DateTime Timestamp);
