using System.Text.Json.Serialization;

namespace NotifyService.Producer;

public sealed class NotifyRequest
{
    public required string Name { get; init; }
    public required string Value { get; init; }
}
