using System.Text.Json;
using Confluent.Kafka;

namespace NotifyService.Producer;

public sealed class KafkaProducer(IConfiguration configuration) : IKafkaProducer, IDisposable
{
    private readonly IProducer<Null, string> _producer = new ProducerBuilder<Null, string>(
        new ProducerConfig { BootstrapServers = configuration["Kafka:BootstrapServers"] }
    ).Build();

    public void Dispose()
    {
        _producer.Dispose();
    }

    public async Task ProduceAsync<T>(
        string topic,
        T message,
        CancellationToken cancellationToken = default
    )
    {
        cancellationToken.ThrowIfCancellationRequested();

        var json = JsonSerializer.Serialize(message);

        await _producer.ProduceAsync(
            topic,
            new Message<Null, string>() { Value = json },
            cancellationToken
        );
    }
}
