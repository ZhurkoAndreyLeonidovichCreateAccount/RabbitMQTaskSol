
using Microsoft.Extensions.DependencyInjection;

namespace Producer
{
    public class Program
    {
        public static void Main(string[] args)
        {
            var builder = WebApplication.CreateBuilder(args);
             
            builder.Services.Configure<RabbitMqOptions>(builder.Configuration.GetSection("RabbitMq"));
            builder.Services.AddHostedService<MessageWorker>();

            var app = builder.Build();
                            
            app.MapGet("/", () => "Producer running...");
            
            app.Run();
        }
    }
}
