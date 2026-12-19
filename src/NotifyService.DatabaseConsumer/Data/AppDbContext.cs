using Microsoft.EntityFrameworkCore;

namespace NotifyService.DatabaseConsumer.Data;

public sealed class AppDbContext : DbContext
{
    public DbSet<LogModel> LogModels => Set<LogModel>();
    public AppDbContext(DbContextOptions<AppDbContext> options)
        : base(options) { }
}
