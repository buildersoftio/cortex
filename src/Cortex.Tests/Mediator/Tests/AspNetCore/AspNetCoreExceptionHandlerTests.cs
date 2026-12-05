using System.Text.Json;
using Cortex.Mediator.AspNetCore;
using Cortex.Mediator.Exceptions;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Diagnostics;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.DependencyInjection;

namespace Cortex.Tests.Mediator.Tests.AspNetCore
{
    public class AspNetCoreExceptionHandlerTests
    {
        private static Task<AspNetCoreTestHost> StartAsync(
            Action<CortexMediatorAspNetCoreOptions>? configure,
            Action<WebApplication> configureApp)
        {
            return AspNetCoreTestHost.StartAsync(
                services => services.AddCortexMediatorAspNetCore(configure),
                configureApp);
        }

        private static async Task<JsonElement> ReadJsonAsync(HttpResponseMessage response)
        {
            var text = await response.Content.ReadAsStringAsync();
            return JsonDocument.Parse(text).RootElement.Clone();
        }

        [Fact]
        public async Task ValidationException_WhenThrown_ShouldReturn400ValidationProblemDetails()
        {
            await using var host = await StartAsync(null, app =>
                app.MapGet("/fail", _ => throw new ValidationException(
                    new Dictionary<string, string[]> { ["Name"] = new[] { "Required" } })));

            var response = await host.Client.GetAsync("/fail");

            Assert.Equal(System.Net.HttpStatusCode.BadRequest, response.StatusCode);
            Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);
            var json = await ReadJsonAsync(response);
            Assert.Equal(400, json.GetProperty("status").GetInt32());
            var names = json.GetProperty("errors").GetProperty("Name");
            Assert.Equal(1, names.GetArrayLength());
            Assert.Equal("Required", names[0].GetString());
        }

        [Fact]
        public async Task MappedException_WithStatusOnly_ShouldReturnStatusAndNotLeakMessage()
        {
            await using var host = await StartAsync(o => o.Map<KeyNotFoundException>(404), app =>
                app.MapGet("/fail", _ => throw new KeyNotFoundException("secret-internal-detail")));

            var response = await host.Client.GetAsync("/fail");

            Assert.Equal(System.Net.HttpStatusCode.NotFound, response.StatusCode);
            var text = await response.Content.ReadAsStringAsync();
            Assert.DoesNotContain("secret-internal-detail", text);
            var json = JsonDocument.Parse(text).RootElement;
            Assert.Equal(404, json.GetProperty("status").GetInt32());
            Assert.Equal("Not Found", json.GetProperty("title").GetString());
        }

        [Fact]
        public async Task MappedException_WithFactory_ShouldReturnFactoryProblemDetails()
        {
            await using var host = await StartAsync(
                o => o.Map<NotSupportedException>(ex => new ProblemDetails
                {
                    Status = StatusCodes.Status418ImATeapot,
                    Title = "Custom title",
                    Detail = "custom: " + ex.Message
                }),
                app => app.MapGet("/fail", _ => throw new NotSupportedException("boom")));

            var response = await host.Client.GetAsync("/fail");

            Assert.Equal(418, (int)response.StatusCode);
            var json = await ReadJsonAsync(response);
            Assert.Equal(418, json.GetProperty("status").GetInt32());
            Assert.Equal("Custom title", json.GetProperty("title").GetString());
            Assert.Equal("custom: boom", json.GetProperty("detail").GetString());
        }

        [Fact]
        public async Task MappedException_WithBaseAndDerivedMappings_ShouldUseMostSpecificType()
        {
            await using var host = await StartAsync(
                o => o.Map<ArgumentException>(422).Map<ArgumentNullException>(409),
                app =>
                {
                    app.MapGet("/derived", _ => throw new ArgumentNullException("p"));
                    app.MapGet("/base", _ => throw new ArgumentException("p"));
                });

            var derived = await host.Client.GetAsync("/derived");
            var baseResponse = await host.Client.GetAsync("/base");

            Assert.Equal(409, (int)derived.StatusCode);
            Assert.Equal(422, (int)baseResponse.StatusCode);
        }

        [Fact]
        public async Task UnmappedException_WhenThrown_ShouldReturn500()
        {
            await using var host = await StartAsync(null, app =>
                app.MapGet("/fail", _ => throw new InvalidOperationException("unmapped")));

            var response = await host.Client.GetAsync("/fail");

            Assert.Equal(System.Net.HttpStatusCode.InternalServerError, response.StatusCode);
        }

        [Fact]
        public async Task OperationCanceledException_WhenRequestNotAborted_ShouldReturn500()
        {
            await using var host = await StartAsync(null, app =>
                app.MapGet("/fail", _ => throw new OperationCanceledException("not aborted")));

            var response = await host.Client.GetAsync("/fail");

            Assert.Equal(System.Net.HttpStatusCode.InternalServerError, response.StatusCode);
        }

        [Fact]
        public async Task OperationCanceledException_WhenRequestAborted_ShouldHandleWith499AndNoBody()
        {
            var services = new ServiceCollection();
            services.AddLogging();
            services.AddCortexMediatorAspNetCore();
            await using var provider = services.BuildServiceProvider();
            var handler = provider.GetServices<IExceptionHandler>()
                .OfType<CortexMediatorExceptionHandler>()
                .Single();

            using var cts = new CancellationTokenSource();
            cts.Cancel();
            var body = new MemoryStream();
            var httpContext = new DefaultHttpContext
            {
                RequestServices = provider,
                RequestAborted = cts.Token
            };
            httpContext.Response.Body = body;

            var handled = await handler.TryHandleAsync(
                httpContext, new OperationCanceledException(cts.Token), CancellationToken.None);

            Assert.True(handled);
            Assert.Equal(499, httpContext.Response.StatusCode);
            Assert.Equal(0, body.Length);
        }
    }
}
