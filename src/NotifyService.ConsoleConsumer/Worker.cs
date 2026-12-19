using System.Text.Json;
using Confluent.Kafka;

namespace NotifyService.ConsoleConsumer;

public class Worker(ILogger<Worker> logger, IConfiguration configuration) : BackgroundService
{
    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        return Task.Run(() => Consume(stoppingToken), stoppingToken);
    }

    private async Task Consume(CancellationToken cancellationToken)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = configuration["Kafka:BootstrapServers"],
            GroupId = configuration["Kafka:GroupId"],
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
        };

        using var consumer = new ConsumerBuilder<Ignore, string>(config).Build();

        consumer.Subscribe(configuration["Kafka:topic"]);

        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                try
                {
                    var result = consumer.Consume(cancellationToken);

                    var value = JsonSerializer.Deserialize<NotifyConsumeModel>(
                        result.Message.Value
                    );

                    Console.WriteLine($"Пришло сообщение: {value.Name}; \nЗначение: {value.Value}");

                    consumer.Commit(result);
                }
                catch (ConsumeException ex)
                {
                    logger.LogError(ex, "Ошибка прослушивания кафки");
                }
            }
        }
        catch (OperationCanceledException)
        {
            logger.LogInformation("Кавка стоп");
        }
        finally
        {
            consumer.Close();
        }
    }
}
