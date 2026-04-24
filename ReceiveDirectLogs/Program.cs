using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

var factory = new ConnectionFactory()
{
    HostName = "localhost",
    UserName = "admin",
    Password = "secure_password"
};

using var connection = await factory.CreateConnectionAsync();
using var channel = await connection.CreateChannelAsync();

// Criamos novamente a exchange
await channel.ExchangeDeclareAsync(exchange: "direct_logs", type: ExchangeType.Direct);

// aqui declaramos uma fila temporaria. O consumer depende da fila criada, por isso, ele é quem declara.
var queueDeclareResult = await channel.QueueDeclareAsync();
string queueName = queueDeclareResult.QueueName;

// EM nosso contexto, usamos um exchange do tipo "direct", onde as mensagens são roteadas para as filas de acordo com a routing key (severity). O consumer pode se interessar por uma ou mais severidades, e para isso, ele deve ligar a fila que ele criou para o exchange usando a routing key correspondente. Assim, o consumer irá receber apenas as mensagens que tiverem a routing key igual a severidade que ele se interessar.
// Aqui colocamos o routing key (severity) em args e iteramos para ver quais são as queues de interesse para o consumer.

// Nesse caso, podemos assumir 2 workers e cada um deles pode se interessar por uma ou mais severidades. Por exemplo, o worker 1 pode se interessar por "error" e "warning", enquanto o worker 2 pode se interessar por "info". Assim, o worker 1 irá receber apenas as mensagens com routing key "error" ou "warning", enquanto o worker 2 irá receber apenas as mensagens com routing key "info". Dessa forma, conseguimos distribuir as mensagens de acordo com a severidade, sem que um worker receba mensagens que ele não se interessa.
foreach (string? severity in args)
{
    await channel.QueueBindAsync(queueName, exchange: "direct_logs", routingKey: severity);
}

Console.WriteLine(" [*] Waiting for messages.");

// Consumimos normalmente, em sua maioria, esse código sempre se repete em qualquer tipo de exchange
var consumer = new AsyncEventingBasicConsumer(channel);
consumer.ReceivedAsync += async (model, ea) =>
{
    var body = ea.Body.ToArray();
    var message = Encoding.UTF8.GetString(body);
    var routingKey = ea.RoutingKey;
    Console.WriteLine($" [x] Received '{routingKey}':'{message}'");
};

// Consumimos.
await channel.BasicConsumeAsync(queueName, autoAck: true, consumer: consumer);

Console.WriteLine(" Press [enter] to exit.");
Console.ReadLine();