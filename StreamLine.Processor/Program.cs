using Microsoft.EntityFrameworkCore;
using StreamLine.Processor.Data;
using StreamLine.Processor;
using RabbitMQ.Client;

var builder = Host.CreateApplicationBuilder(args);

// Configuration DB
builder.Services.AddDbContext<AppDbContext>(options =>
    options.UseNpgsql(builder.Configuration.GetConnectionString("DefaultConnection") ?? throw new InvalidOperationException("Database ConnectionString 'DefaultConnection' is missing.")));

// Configuration RabbitMQ Factory
builder.Services.AddSingleton<IConnectionFactory>(sp =>
    new ConnectionFactory { HostName = builder.Configuration["RabbitMQ:HostName"] ?? throw new InvalidOperationException("RabbitMQ HostName is missing.") });

builder.Services.AddHostedService<Worker>();

var host = builder.Build();

// Migration automatique (pratique en dev)
using (var scope = host.Services.CreateScope())
{
  var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
  db.Database.EnsureCreated();
}

await host.RunAsync();
