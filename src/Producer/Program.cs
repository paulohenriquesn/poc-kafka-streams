using Confluent.Kafka;
using System.Text.Json;

var config = new ProducerConfig
{
    BootstrapServers = "localhost:9092"
};

using var producer = new ProducerBuilder<string, string>(config).Build();

Console.WriteLine("Enviando'...\n");

var evento = new UserEvent()
{
    DownloadedAt = DateTime.UtcNow
};

var result = await producer.ProduceAsync("user-activity", new Message<string, string>
   {
        Key = "usuario-id-teste",  
        Value = JsonSerializer.Serialize(evento)
});

Console.WriteLine(result.Value);

Console.WriteLine("\nEvento enviado!");

class UserEvent
{
    public DateTime DownloadedAt { get; set; }
}

