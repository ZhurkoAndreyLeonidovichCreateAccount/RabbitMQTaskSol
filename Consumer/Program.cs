
namespace Consumer
{
    public class Program
    {
        public static void Main(string[] args)
        {
            var builder = WebApplication.CreateBuilder(args);

            builder.Services.Configure<RabbitMqOptions>(builder.Configuration.GetSection("RabbitMq"));
            builder.Services.AddHostedService<MessageWorker>();

            var app = builder.Build();
                     
            app.MapGet("/", () => "Consumer running...");

            app.Run();
        }
    }
}
