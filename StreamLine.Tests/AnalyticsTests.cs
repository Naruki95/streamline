using Moq;
using StackExchange.Redis;
using Microsoft.Extensions.Logging;
using System.Text.Json;
using StreamLine.Analytics;
using RabbitMQ.Client;

public class AnalyticsTests
{
  [Fact]
  public async Task ProcessMessage_ShouldPublishToRedis_WhenMessageIsValid()
  {
    // --- ARRANGE ---
    var mockDatabase = new Mock<IDatabase>();
    var mockSubscriber = new Mock<ISubscriber>();
    var mockRedis = new Mock<IConnectionMultiplexer>();

    // Mock de GetDatabase
    mockRedis.Setup(x => x.GetDatabase(It.IsAny<int>(), It.IsAny<object>()))
             .Returns(mockDatabase.Object);

    // Mock de GetSubscriber (nécessaire pour PublishAsync)
    mockRedis.Setup(x => x.GetSubscriber(It.IsAny<object>()))
             .Returns(mockSubscriber.Object);

    var mockLogger = new Mock<ILogger<AnalyticsWorker>>();
    var mockMqFactory = new Mock<IConnectionFactory>();

    var worker = new AnalyticsWorker(mockLogger.Object, mockMqFactory.Object, mockRedis.Object);

    var telemetry = new { DeviceId = "Sensor-01", Temperature = 22.5, Timestamp = DateTime.UtcNow };
    var jsonMessage = JsonSerializer.Serialize(telemetry);

    // --- ACT ---
    var result = await worker.ProcessMessageAsync(jsonMessage);

    // --- ASSERT ---
    Assert.True(result);

    // Vérifie que le message est bien publié sur le Pub/Sub
    mockSubscriber.Verify(s => s.PublishAsync(
        It.Is<RedisChannel>(c => c == "telemetry_updates"),
        It.Is<RedisValue>(v => v.ToString().Contains("Sensor-01")),
        It.IsAny<CommandFlags>()
    ), Times.Once);

    // Vérifie que l'état est bien sauvegardé dans le Hash Redis
    mockDatabase.Verify(db => db.HashSetAsync(
        It.Is<RedisKey>(k => k == "device:Sensor-01"),
        It.IsAny<HashEntry[]>(),
        It.IsAny<CommandFlags>()
    ), Times.Once);
  }
}
