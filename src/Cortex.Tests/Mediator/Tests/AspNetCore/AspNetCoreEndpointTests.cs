using System.Text;
using System.Text.Json;
using Cortex.Mediator.AspNetCore;
using Cortex.Mediator.Commands;
using Cortex.Mediator.DependencyInjection;
using Cortex.Mediator.Exceptions;
using Cortex.Mediator.Queries;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;

namespace Cortex.Tests.Mediator.Tests.AspNetCore
{
    public class AspNetCoreEndpointTests
    {
        public sealed class EndpointRecorder
        {
            public string? Seen { get; set; }
        }

        public record AspNetCoreEndpointCreateOrder(string Name) : ICommand<AspNetCoreEndpointOrder>;

        public record AspNetCoreEndpointOrder(int Id, string Name);

        public record AspNetCoreEndpointArchiveOrder(string Name) : ICommand;

        public record AspNetCoreEndpointGetOrder(int Id, bool IncludeLines) : IQuery<AspNetCoreEndpointOrderView>;

        public record AspNetCoreEndpointOrderView(int Id, bool IncludeLines);

        public record AspNetCoreEndpointFailingCommand(string Name) : ICommand<AspNetCoreEndpointOrder>;

        public class AspNetCoreEndpointCreateOrderHandler : ICommandHandler<AspNetCoreEndpointCreateOrder, AspNetCoreEndpointOrder>
        {
            public Task<AspNetCoreEndpointOrder> Handle(AspNetCoreEndpointCreateOrder command, CancellationToken cancellationToken)
                => Task.FromResult(new AspNetCoreEndpointOrder(42, command.Name));
        }

        public class AspNetCoreEndpointArchiveOrderHandler : ICommandHandler<AspNetCoreEndpointArchiveOrder>
        {
            private readonly EndpointRecorder _recorder;

            public AspNetCoreEndpointArchiveOrderHandler(EndpointRecorder recorder) => _recorder = recorder;

            public Task Handle(AspNetCoreEndpointArchiveOrder command, CancellationToken cancellationToken)
            {
                _recorder.Seen = command.Name;
                return Task.CompletedTask;
            }
        }

        public class AspNetCoreEndpointGetOrderHandler : IQueryHandler<AspNetCoreEndpointGetOrder, AspNetCoreEndpointOrderView>
        {
            public Task<AspNetCoreEndpointOrderView> Handle(AspNetCoreEndpointGetOrder query, CancellationToken cancellationToken)
                => Task.FromResult(new AspNetCoreEndpointOrderView(query.Id, query.IncludeLines));
        }

        public class AspNetCoreEndpointFailingCommandHandler : ICommandHandler<AspNetCoreEndpointFailingCommand, AspNetCoreEndpointOrder>
        {
            public Task<AspNetCoreEndpointOrder> Handle(AspNetCoreEndpointFailingCommand command, CancellationToken cancellationToken)
                => throw new ValidationException(
                    new Dictionary<string, string[]> { ["Name"] = new[] { "Required" } });
        }

        private static Task<AspNetCoreTestHost> StartAsync(Action<WebApplication> configureApp, EndpointRecorder? recorder = null)
        {
            return AspNetCoreTestHost.StartAsync(
                services =>
                {
                    services.AddSingleton(recorder ?? new EndpointRecorder());
                    services.AddCortexMediator(new[] { typeof(AspNetCoreEndpointTests) });
                    services.AddCortexMediatorAspNetCore();
                },
                configureApp);
        }

        private static StringContent Json(string json) => new(json, Encoding.UTF8, "application/json");

        [Fact]
        public async Task MapCommand_WithBody_ShouldReturn200AndJsonResult()
        {
            await using var host = await StartAsync(app =>
                app.MapCommand<AspNetCoreEndpointCreateOrder, AspNetCoreEndpointOrder>("/orders"));

            var response = await host.Client.PostAsync("/orders", Json("{\"name\":\"book\"}"));

            Assert.Equal(System.Net.HttpStatusCode.OK, response.StatusCode);
            var json = JsonDocument.Parse(await response.Content.ReadAsStringAsync()).RootElement;
            Assert.Equal(42, json.GetProperty("id").GetInt32());
            Assert.Equal("book", json.GetProperty("name").GetString());
        }

        [Fact]
        public async Task MapCommand_WithLocationFactory_ShouldReturn201WithLocationAndJsonResult()
        {
            await using var host = await StartAsync(app =>
                app.MapCommand<AspNetCoreEndpointCreateOrder, AspNetCoreEndpointOrder>(
                    "/orders", (command, result) => $"/orders/{result.Id}"));

            var response = await host.Client.PostAsync("/orders", Json("{\"name\":\"book\"}"));

            Assert.Equal(System.Net.HttpStatusCode.Created, response.StatusCode);
            Assert.Equal("/orders/42", response.Headers.Location?.OriginalString);
            var json = JsonDocument.Parse(await response.Content.ReadAsStringAsync()).RootElement;
            Assert.Equal(42, json.GetProperty("id").GetInt32());
            Assert.Equal("book", json.GetProperty("name").GetString());
        }

        [Fact]
        public async Task MapVoidCommand_WithBody_ShouldReturn204AndPassBodyToHandler()
        {
            var recorder = new EndpointRecorder();
            await using var host = await StartAsync(
                app => app.MapVoidCommand<AspNetCoreEndpointArchiveOrder>("/orders/archive"),
                recorder);

            var response = await host.Client.PostAsync("/orders/archive", Json("{\"name\":\"old\"}"));

            Assert.Equal(System.Net.HttpStatusCode.NoContent, response.StatusCode);
            Assert.Equal("old", recorder.Seen);
        }

        [Fact]
        public async Task MapQuery_WithRouteAndQueryValues_ShouldBindIntoQuery()
        {
            await using var host = await StartAsync(app =>
                app.MapQuery<AspNetCoreEndpointGetOrder, AspNetCoreEndpointOrderView>("/orders/{id}"));

            var response = await host.Client.GetAsync("/orders/7?includeLines=true");

            Assert.Equal(System.Net.HttpStatusCode.OK, response.StatusCode);
            var json = JsonDocument.Parse(await response.Content.ReadAsStringAsync()).RootElement;
            Assert.Equal(7, json.GetProperty("id").GetInt32());
            Assert.True(json.GetProperty("includeLines").GetBoolean());
        }

        [Fact]
        public async Task MapCommand_WhenHandlerThrowsValidationException_ShouldReturn400ProblemDetails()
        {
            await using var host = await StartAsync(app =>
                app.MapCommand<AspNetCoreEndpointFailingCommand, AspNetCoreEndpointOrder>("/failing"));

            var response = await host.Client.PostAsync("/failing", Json("{\"name\":\"\"}"));

            Assert.Equal(System.Net.HttpStatusCode.BadRequest, response.StatusCode);
            Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);
            var json = JsonDocument.Parse(await response.Content.ReadAsStringAsync()).RootElement;
            Assert.Equal("Required", json.GetProperty("errors").GetProperty("Name")[0].GetString());
        }

        [Fact]
        public async Task MapCommand_WithWithName_ShouldExposeEndpointNameMetadata()
        {
            WebApplication? captured = null;
            await using var host = await StartAsync(app =>
            {
                captured = app;
                app.MapCommand<AspNetCoreEndpointCreateOrder, AspNetCoreEndpointOrder>("/orders").WithName("create-order");
            });

            var endpoint = captured!.Services.GetRequiredService<EndpointDataSource>().Endpoints
                .Single(e => e is RouteEndpoint r && r.RoutePattern.RawText == "/orders");

            Assert.Equal("create-order", endpoint.Metadata.GetMetadata<IEndpointNameMetadata>()?.EndpointName);
        }

        [Theory]
        [InlineData("")]
        [InlineData("null")]
        public async Task MapCommand_WithMissingBody_ShouldReturn400(string body)
        {
            await using var host = await StartAsync(app =>
                app.MapCommand<AspNetCoreEndpointCreateOrder, AspNetCoreEndpointOrder>("/orders"));

            var response = await host.Client.PostAsync("/orders", Json(body));

            Assert.Equal(System.Net.HttpStatusCode.BadRequest, response.StatusCode);
        }

        [Theory]
        [InlineData("")]
        [InlineData("null")]
        public async Task MapCommand_WithLocationFactoryAndMissingBody_ShouldReturn400(string body)
        {
            await using var host = await StartAsync(app =>
                app.MapCommand<AspNetCoreEndpointCreateOrder, AspNetCoreEndpointOrder>(
                    "/orders", (command, result) => $"/orders/{result.Id}"));

            var response = await host.Client.PostAsync("/orders", Json(body));

            Assert.Equal(System.Net.HttpStatusCode.BadRequest, response.StatusCode);
        }

        [Theory]
        [InlineData("")]
        [InlineData("null")]
        public async Task MapVoidCommand_WithMissingBody_ShouldReturn400AndNotCallHandler(string body)
        {
            var recorder = new EndpointRecorder();
            await using var host = await StartAsync(
                app => app.MapVoidCommand<AspNetCoreEndpointArchiveOrder>("/orders/archive"),
                recorder);

            var response = await host.Client.PostAsync("/orders/archive", Json(body));

            Assert.Equal(System.Net.HttpStatusCode.BadRequest, response.StatusCode);
            Assert.Null(recorder.Seen);
        }
    }
}
