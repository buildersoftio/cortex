using System.Runtime.CompilerServices;
using System.Text.Json;
using Cortex.Mediator.AspNetCore;
using Cortex.Mediator.DependencyInjection;
using Cortex.Mediator.Exceptions;
using Cortex.Mediator.Streaming;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;

namespace Cortex.Tests.Mediator.Tests.AspNetCore
{
    public class AspNetCoreStreamEndpointTests
    {
        public record AspNetCoreStreamNumbers(int Count) : IStreamQuery<int>;

        public record AspNetCoreStreamFailing() : IStreamQuery<int>;

        public class AspNetCoreStreamNumbersHandler : IStreamQueryHandler<AspNetCoreStreamNumbers, int>
        {
            public async IAsyncEnumerable<int> Handle(
                AspNetCoreStreamNumbers query,
                [EnumeratorCancellation] CancellationToken cancellationToken)
            {
                for (var i = 1; i <= query.Count; i++)
                {
                    await Task.Yield();
                    yield return i;
                }
            }
        }

        public class AspNetCoreStreamFailingHandler : IStreamQueryHandler<AspNetCoreStreamFailing, int>
        {
            public async IAsyncEnumerable<int> Handle(
                AspNetCoreStreamFailing query,
                [EnumeratorCancellation] CancellationToken cancellationToken)
            {
                await Task.Yield();
                throw new ValidationException(
                    new Dictionary<string, string[]> { ["Count"] = new[] { "Invalid" } });
#pragma warning disable CS0162
                yield break;
#pragma warning restore CS0162
            }
        }

        private sealed class RecordingEnumerator : IAsyncEnumerator<int>
        {
            private readonly int[] _items;
            private int _index = -1;

            public RecordingEnumerator(int[] items) => _items = items;

            public int Disposed { get; private set; }

            public int Current => _items[_index];

            public ValueTask<bool> MoveNextAsync() => new(++_index < _items.Length);

            public ValueTask DisposeAsync()
            {
                Disposed++;
                return default;
            }
        }

        private static Task<AspNetCoreTestHost> StartAsync(Action<WebApplication> configureApp)
        {
            return AspNetCoreTestHost.StartAsync(
                services =>
                {
                    services.AddCortexMediator(new[] { typeof(AspNetCoreStreamEndpointTests) });
                    services.AddCortexMediatorAspNetCore();
                },
                configureApp);
        }

        [Fact]
        public async Task MapStreamQuery_WithThreeItems_ShouldReturn200AndJsonArrayInOrder()
        {
            await using var host = await StartAsync(app =>
                app.MapStreamQuery<AspNetCoreStreamNumbers, int>("/numbers"));

            var response = await host.Client.GetAsync("/numbers?count=3");

            Assert.Equal(System.Net.HttpStatusCode.OK, response.StatusCode);
            Assert.Equal("application/json", response.Content.Headers.ContentType?.MediaType);
            var json = JsonDocument.Parse(await response.Content.ReadAsStringAsync()).RootElement;
            Assert.Equal(new[] { 1, 2, 3 }, json.EnumerateArray().Select(e => e.GetInt32()).ToArray());
        }

        [Fact]
        public async Task MapStreamQuery_WithEmptyStream_ShouldReturnEmptyJsonArray()
        {
            await using var host = await StartAsync(app =>
                app.MapStreamQuery<AspNetCoreStreamNumbers, int>("/numbers"));

            var response = await host.Client.GetAsync("/numbers?count=0");

            Assert.Equal(System.Net.HttpStatusCode.OK, response.StatusCode);
            Assert.Equal("[]", await response.Content.ReadAsStringAsync());
        }

        [Fact]
        public async Task MapStreamQuery_WhenHandlerThrowsBeforeFirstItem_ShouldReturn400ProblemDetails()
        {
            await using var host = await StartAsync(app =>
                app.MapStreamQuery<AspNetCoreStreamFailing, int>("/failing"));

            var response = await host.Client.GetAsync("/failing");

            Assert.Equal(System.Net.HttpStatusCode.BadRequest, response.StatusCode);
            Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);
            var json = JsonDocument.Parse(await response.Content.ReadAsStringAsync()).RootElement;
            Assert.Equal("Invalid", json.GetProperty("errors").GetProperty("Count")[0].GetString());
        }

        [Fact]
        public async Task GetAsyncEnumerator_WithPrefetchedFirstItem_ShouldYieldFirstOnceThenRestAndDisposeSource()
        {
            var source = new RecordingEnumerator(new[] { 10, 20, 30 });
            Assert.True(await source.MoveNextAsync());
            var wrapper = new PrefetchedAsyncEnumerable<int>(source, hasFirst: true);

            var items = new List<int>();
            await foreach (var item in wrapper)
            {
                items.Add(item);
            }

            Assert.Equal(new[] { 10, 20, 30 }, items);
            Assert.Equal(1, source.Disposed);
        }

        [Fact]
        public async Task GetAsyncEnumerator_WithEmptyPrefetch_ShouldYieldNothingAndDisposeSource()
        {
            var source = new RecordingEnumerator(Array.Empty<int>());
            Assert.False(await source.MoveNextAsync());
            var wrapper = new PrefetchedAsyncEnumerable<int>(source, hasFirst: false);

            var items = new List<int>();
            await foreach (var item in wrapper)
            {
                items.Add(item);
            }

            Assert.Empty(items);
            Assert.Equal(1, source.Disposed);
        }

        [Fact]
        public async Task GetAsyncEnumerator_WhenCalledTwice_ShouldThrowInvalidOperationException()
        {
            var source = new RecordingEnumerator(new[] { 1 });
            Assert.True(await source.MoveNextAsync());
            var wrapper = new PrefetchedAsyncEnumerable<int>(source, hasFirst: true);

            await using var first = wrapper.GetAsyncEnumerator();

            Assert.Throws<InvalidOperationException>(() => { _ = wrapper.GetAsyncEnumerator(); });
        }
    }
}
