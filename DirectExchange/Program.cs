using RabbitMQ.Client;
using System.Text;

var factory = new ConnectionFactory() 
{ 
    HostName = "localhost",
    UserName = "admin",
    Password = "secure_password"
};

using var connection = await factory.CreateConnectionAsync();
using var channel = await connection.CreateChannelAsync();

// Criar o exchange do tipo "direct"
await channel.ExchangeDeclareAsync(exchange: "direct_logs", type: ExchangeType.Direct);

var severity = (args.Length > 0) ? args[0] : "info";
var message = (args.Length > 1) ? string.Join(" ", args.Skip(1).ToArray()) : "Hello World!";
var body = Encoding.UTF8.GetBytes(message);

// Já é possivel publicar a mensagem diretamente para o exchange, sem precisar declarar uma fila, pois o exchange irá rotear a mensagem para as filas que estiverem ligadas a ele com a mesma routing key (severity)
// O producer não depende dessa fila.
await channel.BasicPublishAsync(exchange: "direct_logs", routingKey: severity, body: body);

Console.WriteLine($" [x] Sent '{severity}':'{message}'");

Console.WriteLine(" Press [enter] to exit.");
Console.ReadLine();