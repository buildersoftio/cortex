using Cortex.Mediator.Commands;
using Cortex.Mediator.Queries;
using Cortex.Mediator.Streaming;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.HttpResults;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Routing;
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace Cortex.Mediator.AspNetCore
{
    /// <summary>
    /// Minimal API endpoint helpers that send commands and queries through <see cref="IMediator"/>.
    /// Errors are not caught here: they flow to the exception handler added by <c>AddCortexMediatorAspNetCore</c>.
    /// A command endpoint answers 400 without calling the mediator when the request body is empty or the JSON literal <c>null</c>.
    /// </summary>
    public static class EndpointRouteBuilderExtensions
    {
        /// <summary>
        /// Maps a POST endpoint that reads <typeparamref name="TCommand"/> from the JSON body and returns the result with status 200.
        /// </summary>
        public static RouteHandlerBuilder MapCommand<TCommand, TResult>(
            this IEndpointRouteBuilder endpoints,
            string pattern)
            where TCommand : ICommand<TResult>
        {
            if (endpoints == null) throw new ArgumentNullException(nameof(endpoints));
            if (pattern == null) throw new ArgumentNullException(nameof(pattern));

            return endpoints.MapPost(pattern, async Task<Results<Ok<TResult>, BadRequest>> (
                [FromBody] TCommand command,
                IMediator mediator,
                CancellationToken cancellationToken) =>
            {
                if (command == null)
                {
                    return TypedResults.BadRequest();
                }

                var result = await mediator.SendCommandAsync<TCommand, TResult>(command, cancellationToken);
                return TypedResults.Ok(result);
            });
        }

        /// <summary>
        /// Maps a POST endpoint that reads <typeparamref name="TCommand"/> from the JSON body and returns the result with status 201
        /// and the <c>Location</c> header produced by <paramref name="location"/>.
        /// </summary>
        public static RouteHandlerBuilder MapCommand<TCommand, TResult>(
            this IEndpointRouteBuilder endpoints,
            string pattern,
            Func<TCommand, TResult, string> location)
            where TCommand : ICommand<TResult>
        {
            if (endpoints == null) throw new ArgumentNullException(nameof(endpoints));
            if (pattern == null) throw new ArgumentNullException(nameof(pattern));
            if (location == null) throw new ArgumentNullException(nameof(location));

            return endpoints.MapPost(pattern, async Task<Results<Created<TResult>, BadRequest>> (
                [FromBody] TCommand command,
                IMediator mediator,
                CancellationToken cancellationToken) =>
            {
                if (command == null)
                {
                    return TypedResults.BadRequest();
                }

                var result = await mediator.SendCommandAsync<TCommand, TResult>(command, cancellationToken);
                return TypedResults.Created(location(command, result), result);
            });
        }

        /// <summary>
        /// Maps a POST endpoint that reads <typeparamref name="TCommand"/> from the JSON body and returns status 204.
        /// </summary>
        public static RouteHandlerBuilder MapVoidCommand<TCommand>(
            this IEndpointRouteBuilder endpoints,
            string pattern)
            where TCommand : ICommand
        {
            if (endpoints == null) throw new ArgumentNullException(nameof(endpoints));
            if (pattern == null) throw new ArgumentNullException(nameof(pattern));

            return endpoints.MapPost(pattern, async Task<Results<NoContent, BadRequest>> (
                [FromBody] TCommand command,
                IMediator mediator,
                CancellationToken cancellationToken) =>
            {
                if (command == null)
                {
                    return TypedResults.BadRequest();
                }

                await mediator.SendCommandAsync<TCommand>(command, cancellationToken);
                return TypedResults.NoContent();
            });
        }

        /// <summary>
        /// Maps a GET endpoint that binds <typeparamref name="TQuery"/> from the route and query string and returns the result with status 200.
        /// </summary>
        public static RouteHandlerBuilder MapQuery<TQuery, TResult>(
            this IEndpointRouteBuilder endpoints,
            string pattern)
            where TQuery : IQuery<TResult>
        {
            if (endpoints == null) throw new ArgumentNullException(nameof(endpoints));
            if (pattern == null) throw new ArgumentNullException(nameof(pattern));

            return endpoints.MapGet(pattern, async Task<Ok<TResult>> (
                [AsParameters] TQuery query,
                IMediator mediator,
                CancellationToken cancellationToken) =>
            {
                var result = await mediator.SendQueryAsync<TQuery, TResult>(query, cancellationToken);
                return TypedResults.Ok(result);
            });
        }

        /// <summary>
        /// Maps a GET endpoint that binds <typeparamref name="TQuery"/> from the route and query string and streams the results
        /// as a JSON array with status 200. The endpoint waits for the first item before it writes the response, so an exception
        /// thrown before the first item reaches the exception handler and becomes a ProblemDetails response.
        /// An exception after the response has started aborts the response.
        /// </summary>
        public static RouteHandlerBuilder MapStreamQuery<TQuery, TResult>(
            this IEndpointRouteBuilder endpoints,
            string pattern)
            where TQuery : IStreamQuery<TResult>
        {
            if (endpoints == null) throw new ArgumentNullException(nameof(endpoints));
            if (pattern == null) throw new ArgumentNullException(nameof(pattern));

            return endpoints.MapGet(pattern, async Task<Ok<IAsyncEnumerable<TResult>>> (
                [AsParameters] TQuery query,
                IMediator mediator,
                CancellationToken cancellationToken) =>
            {
                var enumerator = mediator
                    .CreateStream<TQuery, TResult>(query, cancellationToken)
                    .GetAsyncEnumerator(cancellationToken);

                bool hasFirst;
                try
                {
                    hasFirst = await enumerator.MoveNextAsync();
                }
                catch
                {
                    await enumerator.DisposeAsync();
                    throw;
                }

                return TypedResults.Ok<IAsyncEnumerable<TResult>>(new PrefetchedAsyncEnumerable<TResult>(enumerator, hasFirst));
            });
        }
    }
}
