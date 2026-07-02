using ConsumerWorker;
using ConsumerWorker.Options;
using ConsumerWorker.Persistence;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMinLab.ConsumerWorker.Services;
using Serilog;

Log.Logger = new LoggerConfiguration()
	.ReadFrom.Configuration(
		new ConfigurationBuilder()
			.AddJsonFile("appsettings.json")
			.Build())
	.CreateBootstrapLogger();

try
{
	var builder = Host.CreateApplicationBuilder(args);

	builder.Services.AddSerilog((_, lc) =>
		lc.ReadFrom.Configuration(builder.Configuration));

	builder.Services.AddSingleton<IOrderProcessor, OrderProcessor>();
	builder.Services.AddSingleton<IOrderRepository, OrderRepository>();
	builder.Services.AddHostedService<Worker>();
	builder.Services.Configure<RabbitOptions>(builder.Configuration.GetSection("RabbitMQ"));
	builder.Services.AddSingleton(sp =>
	{
		var rabbitOptions = sp.GetRequiredService<IOptions<RabbitOptions>>().Value;

		return new ConnectionFactory
		{
			HostName = rabbitOptions.HostName,
			Port = rabbitOptions.Port,
			UserName = rabbitOptions.UserName,
			Password = rabbitOptions.Password
		};
	});

	var host = builder.Build();

	// Create SQLite schema before starting the consumer
	var dbInit = new DatabaseInitializer(host.Services.GetRequiredService<IConfiguration>());
	await dbInit.InitializeAsync();

	host.Run();
}
catch (Exception ex)
{
	Log.Fatal(ex, "ConsumerWorker terminated unexpectedly");
}
finally
{
	await Log.CloseAndFlushAsync();
}

