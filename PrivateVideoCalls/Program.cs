using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using System.IO; // added for MemoryStream
using PrivateVideoCalls.Services;

var builder = WebApplication.CreateBuilder(args);

// Add services to the container.
builder.Services.AddRazorPages();
builder.Services.AddSingleton<CallRelayService>();

var app = builder.Build();

// Configure the HTTP request pipeline.
if (!app.Environment.IsDevelopment())
{
    app.UseExceptionHandler("/Error");
}
app.UseStaticFiles();
app.UseRouting();
app.UseAuthorization();
app.UseWebSockets();

app.Map("/ws", async context =>
{
    var relay = context.RequestServices.GetRequiredService<CallRelayService>();
    await relay.HandleAsync(context);
});

app.MapRazorPages();
app.Run();
