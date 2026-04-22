using StreamLine.Dashboard.Hubs;
using StackExchange.Redis;
using Microsoft.AspNetCore.SignalR;

var builder = WebApplication.CreateBuilder(args);

// Add services to the container.
builder.Services.AddRazorPages();
builder.Services.AddSignalR();

var redisConnectionString = builder.Configuration.GetConnectionString("Redis") ?? throw new InvalidOperationException("Redis HostName is missing in configuration.");

// Connexion Redis
builder.Services.AddSingleton<IConnectionMultiplexer>(sp =>
    ConnectionMultiplexer.Connect(redisConnectionString));

var app = builder.Build();

app.UseStaticFiles();
app.MapRazorPages();
app.MapHub<TelemetryHub>("/telemetryHub");

// --- LOGIQUE D'ÉCOUTE REDIS ---
var redis = app.Services.GetRequiredService<IConnectionMultiplexer>();
var pubsub = redis.GetSubscriber();

pubsub.Subscribe(RedisChannel.Literal("telemetry_updates"), (channel, message) =>
{
  var hubContext = app.Services.GetRequiredService<IHubContext<TelemetryHub>>();
  // On envoie la donnée à TOUS les clients connectés au site web
  hubContext.Clients.All.SendAsync("ReceiveTelemetry", message.ToString());
});

app.Run();
