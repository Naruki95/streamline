namespace StreamLine.Processor.Models;

public class SensorReading
{
  public int Id { get; set; }
  public string DeviceId { get; set; } = string.Empty;
  public double Temperature { get; set; }
  public DateTime Timestamp { get; set; }
}
