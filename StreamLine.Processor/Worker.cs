using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;
using System.Text.Json;
using Polly;
using Polly.Retry;
using Npgsql;
using StreamLine.Processor.Models;
using StreamLine.Processor.Data;

namespace StreamLine.Processor;

public class Worker : BackgroundService
{
  private readonly ILogger<Worker> _logger;
  private readonly IServiceScopeFactory _scopeFactory;
  private readonly IConnectionFactory _connectionFactory;
  private readonly IConfiguration _config;
  private readonly AsyncRetryPolicy _retryPolicy;

  public Worker(ILogger<Worker> logger,
                IServiceScopeFactory scopeFactory,
                IConnectionFactory connectionFactory,
                IConfiguration config)
  {
    _logger = logger;
    _scopeFactory = scopeFactory;
    _connectionFactory = connectionFactory;
    _config = config;

    // On définit Polly une seule fois
    _retryPolicy = Policy
        .Handle<Exception>(ex => ex.InnerException is PostgresException || ex is InvalidOperationException)
        .WaitAndRetryAsync(3, retryAttempt => TimeSpan.FromSeconds(Math.Pow(2, retryAttempt)));
  }

  protected override async Task ExecuteAsync(CancellationToken stoppingToken)
  {
    using var connection = await _connectionFactory.CreateConnectionAsync(stoppingToken);
    using var channel = await connection.CreateChannelAsync(options: null, stoppingToken);

    var queueName = _config["RabbitMQ:QueueName"] ?? throw new InvalidOperationException("RabbitMQ QueueName is missing in appsettings.json");
    await channel.QueueDeclareAsync(queue: queueName, durable: true, exclusive: false, autoDelete: false);

    // Fair Dispatch : 1 message à la fois
    await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 1, global: false, cancellationToken: stoppingToken);

    var consumer = new AsyncEventingBasicConsumer(channel);
    consumer.ReceivedAsync += async (model, ea) =>
    {
      var json = Encoding.UTF8.GetString(ea.Body.ToArray());
      var data = JsonSerializer.Deserialize<SensorData>(json);

      if (data == null) return;

      try
      {
        await _retryPolicy.ExecuteAsync(async () =>
            {
              using var scope = _scopeFactory.CreateScope();
              var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();

              db.Readings.Add(new SensorReading
              {
                DeviceId = data.DeviceId,
                Temperature = data.Temperature,
                Timestamp = data.Timestamp
              });

              await db.SaveChangesAsync();
              await channel.BasicAckAsync(ea.DeliveryTag, false);
            });
      }
      catch (Exception ex)
      {
        _logger.LogError(ex, "Erreur critique après réessais pour le device {Device}", data.DeviceId);
        await channel.BasicNackAsync(ea.DeliveryTag, false, true);
      }
    };

    await channel.BasicConsumeAsync(queue: queueName, autoAck: false, consumer: consumer, cancellationToken: stoppingToken);
    await Task.Delay(Timeout.Infinite, stoppingToken);
  }
}
