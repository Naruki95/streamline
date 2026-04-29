using Microsoft.EntityFrameworkCore;
using StreamLine.Processor.Models;

namespace StreamLine.Processor.Data;

public class AppDbContext : DbContext
{
  public AppDbContext(DbContextOptions<AppDbContext> options) : base(options) { }
  public DbSet<SensorReading> Readings => Set<SensorReading>();
}
