namespace NotifyService.DatabaseConsumer.Data;

public sealed class LogModel
{
    public int Id {get;set;}
    public string? NotifiedValue { get; set;}
    public string? NotifierTitle { get; set; }
    public DateTime CreatedAt { get; set;} = DateTime.UtcNow;
}