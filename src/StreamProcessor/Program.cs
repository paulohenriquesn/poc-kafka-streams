using Streamiz.Kafka.Net;
using Streamiz.Kafka.Net.SerDes;
using System.Text.Json;

var config = new StreamConfig<StringSerDes, StringSerDes>
{
    ApplicationId = "processador",
    BootstrapServers = "localhost:9092",
    AutoOffsetReset = Confluent.Kafka.AutoOffsetReset.Earliest,
    StateDir = Path.Combine(Path.GetTempPath(), "processador-estado"),
    ReplicationFactor = 1,
    NumStreamThreads = 1,
    DefaultKeySerDes = new StringSerDes(),
    DefaultValueSerDes = new StringSerDes()
};

config.AddConfig("num.stream.threads", 1);

using (var adminClient = new Confluent.Kafka.AdminClientBuilder(new Confluent.Kafka.AdminClientConfig { BootstrapServers = "localhost:9092" }).Build())
{
    try
    {
        await adminClient.CreateTopicsAsync(new[]
        {
            new Confluent.Kafka.Admin.TopicSpecification
            {
                Name = "user-activity",
                NumPartitions = 1,
                ReplicationFactor = 1
            }
        });
        Console.WriteLine("Tópico 'user-activity' criado com sucesso");
    }
    catch (Confluent.Kafka.Admin.CreateTopicsException e)
    {
        if (!e.Results[0].Error.Code.ToString().Contains("TopicAlreadyExists"))
        {
            Console.WriteLine($"Erro ao criar tópico: {e.Message}");
        }
        else
        {
            Console.WriteLine("Tópico 'user-activity' já existe");
        }
    }
}

var builder = new StreamBuilder();

builder
    .Stream<string, string>("user-activity")
    .Peek((userId, json, context) => {
        var evento = JsonSerializer.Deserialize<UserEvent>(json);
        Console.WriteLine($"Usuário {userId} baixou o app em {evento.DownloadedAt}");
    })
    .GroupByKey()
    .Count()
    .ToStream()
    .To("user-activity-count");

var topology = builder.Build();
var stream = new KafkaStream(topology, config);

Console.CancelKeyPress += (_, e) => { e.Cancel = true; stream.Dispose(); };


await stream.StartAsync();

class UserEvent
{
    public DateTime DownloadedAt { get; set; }
}