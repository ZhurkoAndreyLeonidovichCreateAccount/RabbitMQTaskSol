using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using System.Text;

namespace Producer
{
    public class MessageWorker : BackgroundService
    {
        private readonly ILogger<MessageWorker> _logger;
        private readonly RabbitMqOptions _rabbitMqOptions;

        public MessageWorker(ILogger<MessageWorker> logger, IOptions<RabbitMqOptions> rabbitMqOptions)
        {
            _logger = logger;
            _rabbitMqOptions = rabbitMqOptions.Value;
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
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
            await channel.ExchangeDeclareAsync("direct_ex", ExchangeType.Direct);

            int counter = 0;
            var lastDirectSent = DateTime.UtcNow;

            while (!stoppingToken.IsCancellationRequested) 
            {
                var msg1 = $"[FANOUT] Hello all! {DateTime.Now:T}";
                var body1 = Encoding.UTF8.GetBytes(msg1);
                await channel.BasicPublishAsync("fanout_ex", "", body1);
                _logger.LogInformation("Sent: {msg}", msg1);
               
                if ((DateTime.UtcNow - lastDirectSent).TotalSeconds >= 20)
                {
                    lastDirectSent = DateTime.UtcNow;
                    var msg2 = $"[DIRECT] Exclusive message N{++counter} at {DateTime.Now:T}";
                    var body2 = Encoding.UTF8.GetBytes(msg2);
                    await channel.BasicPublishAsync("direct_ex", "key", body2);
                    _logger.LogInformation("Sent: {msg}", msg2);
                }

                await Task.Delay(TimeSpan.FromSeconds(10), stoppingToken);
            }
        }
    }
}
