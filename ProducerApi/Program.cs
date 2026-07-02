using Microsoft.Extensions.Options;
using ProducerApi.Messaging;
using ProducerApi.Options;
using RabbitMQ.Client;
using Serilog;

Log.Logger = new LoggerConfiguration()
    .WriteTo.Console()
    .CreateBootstrapLogger();

var builder = WebApplication.CreateBuilder(args);

builder.Host.UseSerilog((ctx, _, lc) =>
    lc.ReadFrom.Configuration(ctx.Configuration));

builder.Services.AddControllers();

builder.Services.Configure<RabbitOptions>(
    builder.Configuration.GetSection("RabbitMQ"));

// ConnectionFactory is configured once from options and shared by the provider.
builder.Services.AddSingleton(sp =>
{
    var opts = sp.GetRequiredService<IOptions<RabbitOptions>>().Value;
    return new ConnectionFactory
    {
        HostName = opts.HostName,
        Port = opts.Port,
        UserName = opts.UserName,
        Password = opts.Password
    };
});

// One connection for the lifetime of the application.
builder.Services.AddSingleton<IRabbitMqConnectionProvider, RabbitMqConnectionProvider>();

// One publisher instance per HTTP request.
builder.Services.AddScoped<IOrderPublisher, OrderPublisher>();

var app = builder.Build();

app.MapControllers();

app.Run();
