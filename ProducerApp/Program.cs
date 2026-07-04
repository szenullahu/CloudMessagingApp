using Confluent.Kafka;

var builder = WebApplication.CreateBuilder(args);

// Kafka Konfiguration
var config = new ProducerConfig { BootstrapServers = "localhost:9092" };

// Producer als Singleton registrieren
builder.Services.AddSingleton<IProducer<string, string>>(new ProducerBuilder<string, string>(config).Build());

var app = builder.Build();

// Endpunkt zum Senden einer Nachricht
app.MapPost("/send", async (string message, IProducer<string, string> producer) =>
{
    var result = await producer.ProduceAsync("test-topic", new Message<string, string> { Key = Guid.NewGuid().ToString(), Value = message });
    return Results.Ok($"Nachricht an Offset {result.Offset} gesendet");
});

app.Run();