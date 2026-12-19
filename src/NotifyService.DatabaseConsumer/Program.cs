using Microsoft.EntityFrameworkCore;
using NotifyService.DatabaseConsumer;
using NotifyService.DatabaseConsumer.Data;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddDbContextFactory<AppDbContext>(x => x.UseNpgsql(builder.Configuration.GetConnectionString("Default")));
builder.Services.AddHostedService<Worker>();

var host = builder.Build();
host.Run();
