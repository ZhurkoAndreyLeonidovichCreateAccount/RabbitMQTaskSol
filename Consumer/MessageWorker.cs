using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

namespace Consumer
{
    public class MessageWorker : BackgroundService
    {
        private readonly ILogger<MessageWorker> _logger;      
        private readonly string _consumerName;
        private readonly RabbitMqOptions _rabbitMqOptions;

        public MessageWorker(ILogger<MessageWorker> logger,
            IConfiguration config,
            IOptions<RabbitMqOptions> rabbitMqOptions)
        {
            _logger = logger;          
            _consumerName = config["CONSUMER_NAME"] ?? "unknown";
            _rabbitMqOptions = rabbitMqOptions.Value;
        }

        protected async override Task ExecuteAsync(CancellationToken stoppingToken)
        {
            var factory = new ConnectionFactory()
            {
                HostName = _rabbitMqOptions.Host,
                UserName = _rabbitMqOptions.User,
                Password = _rabbitMqOptions.Pass,
                Port = _rabbitMqOptions.Port
            };
            using var connection = await factory.CreateConnectionAsync();
            using var channel = await connection.CreateChannelAsync();

            await channel.ExchangeDeclareAsync("fanout_ex", ExchangeType.Fanout);
            var queueFanout = await channel.QueueDeclareAsync();
            await channel.QueueBindAsync(queueFanout.QueueName, "fanout_ex", "");
            
            await channel.ExchangeDeclareAsync("direct_ex", ExchangeType.Direct);
            var queueDirect = await channel.QueueDeclareAsync("direct_queue",
                                                              durable: false,
                                                              exclusive: false,
                                                              autoDelete: false);

            await channel.QueueBindAsync(queueDirect.QueueName, "direct_ex", "key");

            var consumer = new AsyncEventingBasicConsumer(channel);

            consumer.ReceivedAsync += (model, ea) =>
            {
                var body = ea.Body.ToArray();
                var message = Encoding.UTF8.GetString(body);
                _logger.LogInformation("[{name}] Received: {msg}", _consumerName, message);
                return Task.CompletedTask;
            };

            await channel.BasicConsumeAsync(queueFanout.QueueName, true, consumer);
            await channel.BasicConsumeAsync(queueDirect.QueueName, true, consumer);

            await Task.Delay(Timeout.Infinite, stoppingToken);
        }
    }
}
