using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.Extensions.DependencyInjection;

namespace Cortex.Tests.Mediator.Tests.AspNetCore
{
    /// <summary>
    /// Runs a real <see cref="WebApplication"/> on a loopback Kestrel port so tests can call it with <see cref="HttpClient"/>.
    /// </summary>
    public sealed class AspNetCoreTestHost : IAsyncDisposable
    {
        private readonly WebApplication _app;

        private AspNetCoreTestHost(WebApplication app, HttpClient client)
        {
            _app = app;
            Client = client;
        }

        public HttpClient Client { get; }

        public static async Task<AspNetCoreTestHost> StartAsync(
            Action<IServiceCollection> configureServices,
            Action<WebApplication> configureApp)
        {
            var builder = WebApplication.CreateSlimBuilder();
            builder.WebHost.UseUrls("http://127.0.0.1:0");
            configureServices(builder.Services);

            var app = builder.Build();
            app.UseExceptionHandler();
            configureApp(app);

            await app.StartAsync();

            var address = app.Services.GetRequiredService<IServer>()
                .Features.Get<IServerAddressesFeature>()!
                .Addresses.First();

            var client = new HttpClient { BaseAddress = new Uri(address) };
            return new AspNetCoreTestHost(app, client);
        }

        public async ValueTask DisposeAsync()
        {
            Client.Dispose();
            await _app.StopAsync();
            await _app.DisposeAsync();
        }
    }
}
