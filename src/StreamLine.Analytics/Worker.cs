using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;
using System.Text.Json;
using StreamLine.Analytics.Models;
using StackExchange.Redis;

namespace StreamLine.Analytics;

public class AnalyticsWorker : BackgroundService
{
  private readonly ILogger<AnalyticsWorker> _logger;
  private readonly IConnectionFactory _mqFactory;
  private readonly IConnectionMultiplexer _redis;
  private readonly string _exchangeName = "telemetry_exchange";
  private readonly string _queueName = "analytics_queue";

  public AnalyticsWorker(ILogger<AnalyticsWorker> logger, IConnectionFactory mqFactory, IConnectionMultiplexer redis)
  {
    _logger = logger;
    _mqFactory = mqFactory;
    _redis = redis;
  }

  protected override async Task ExecuteAsync(CancellationToken stoppingToken)
  {
    using var connection = await _mqFactory.CreateConnectionAsync(stoppingToken);
    using var channel = await connection.CreateChannelAsync(null, stoppingToken);

    await channel.ExchangeDeclareAsync(_exchangeName, ExchangeType.Fanout, true);
    await channel.QueueDeclareAsync(_queueName, true, false, false);
    await channel.QueueBindAsync(_queueName, _exchangeName, "");

    var consumer = new AsyncEventingBasicConsumer(channel);
    consumer.ReceivedAsync += async (model, ea) =>
    {
      var json = Encoding.UTF8.GetString(ea.Body.ToArray());
      var success = await ProcessMessageAsync(json);

      if (success)
      {
        await channel.BasicAckAsync(ea.DeliveryTag, false);
      }
    };

    await channel.BasicConsumeAsync(_queueName, false, consumer);
    await Task.Delay(Timeout.Infinite, stoppingToken);
  }

  public async Task<bool> ProcessMessageAsync(string json)
  {
    try
    {
      var data = JsonSerializer.Deserialize<SensorData>(json);
      if (data == null) return false;

      var db = _redis.GetDatabase();
      await db.HashSetAsync($"device:{data.DeviceId}", new HashEntry[] {
                new("last_temp", data.Temperature),
                new("last_update", data.Timestamp.ToString("O"))
        });

      var pubsub = _redis.GetSubscriber();
      await pubsub.PublishAsync(RedisChannel.Literal("telemetry_updates"), json);

      _logger.LogInformation("Notification envoyée via Redis Pub/Sub");
      return true;
    }
    catch (Exception ex)
    {
      _logger.LogError(ex, "Erreur de traitement Analytics");
      return false;
    }
  }
}
