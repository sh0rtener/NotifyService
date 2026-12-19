using System.Text.Json;
using Confluent.Kafka;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Internal;
using NotifyService.DatabaseConsumer.Data;

namespace NotifyService.DatabaseConsumer;

public class Worker(
    IConfiguration configuration,
    ILogger<Worker> _logger,
    IDbContextFactory<AppDbContext> contextFactory
) : BackgroundService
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

        _logger.LogInformation("Подписываемся на топик {Topic}", configuration["Kafka:topic"]);

        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                using var context = await contextFactory.CreateDbContextAsync(cancellationToken);
                try
                {
                    var result = consumer.Consume(cancellationToken);

                    _logger.LogInformation("Received message: {Message}", result.Message.Value);

                    var value = JsonSerializer.Deserialize<NotifyConsumeModel>(
                        result.Message.Value
                    );

                    await context.LogModels.AddAsync(
                        new LogModel { NotifierTitle = value.Name, NotifiedValue = value.Value },
                        cancellationToken
                    );
                    await context.SaveChangesAsync(cancellationToken);

                    consumer.Commit(result);
                }
                catch (ConsumeException ex)
                {
                    _logger.LogError(ex, "Ошибка прослушивания кафки");
                }
            }
        }
        catch (OperationCanceledException)
        {
            _logger.LogInformation("Кавка стоп");
        }
        finally
        {
            consumer.Close();
        }
    }
}
