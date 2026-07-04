using Confluent.Kafka;

var builder = Host.CreateApplicationBuilder(args);


var config = new ConsumerConfig
{
    BootstrapServers = "localhost:9092",
    GroupId = "notification-group",
    AutoOffsetReset = AutoOffsetReset.Earliest
};

builder.Services.AddHostedService<KafkaConsumerWorker>();
builder.Services.AddSingleton(config);

var host = builder.Build();
host.Run();

public class KafkaConsumerWorker : BackgroundService
{
    private readonly ConsumerConfig _config;
    public KafkaConsumerWorker(ConsumerConfig config) => _config = config;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var consumer = new ConsumerBuilder<string, string>(_config).Build();
        consumer.Subscribe("test-topic");

        while (!stoppingToken.IsCancellationRequested)
        {
            var result = consumer.Consume(stoppingToken);
            Console.WriteLine($"Nachricht empfangen: {result.Message.Value}");
        }
    }
}