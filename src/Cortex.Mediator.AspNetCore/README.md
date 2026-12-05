# Cortex.Mediator.AspNetCore 🌐

**Cortex.Mediator.AspNetCore** connects [Cortex.Mediator](https://www.nuget.org/packages/Cortex.Mediator) to ASP.NET Core Minimal APIs. It maps commands, queries and streams to endpoints and turns validation errors and mapped exceptions into `ProblemDetails` responses.

Built as part of the [Cortex Data Framework](https://github.com/buildersoftio/cortex).

---

[![GitHub License](https://img.shields.io/github/license/buildersoftio/cortex)](https://github.com/buildersoftio/cortex/blob/master/LICENSE)
[![NuGet Version](https://img.shields.io/nuget/v/Cortex.Mediator.AspNetCore?label=Cortex.Mediator.AspNetCore)](https://www.nuget.org/packages/Cortex.Mediator.AspNetCore)
[![GitHub contributors](https://img.shields.io/github/contributors/buildersoftio/cortex)](https://github.com/buildersoftio/cortex)
[![Discord Shield](https://discord.com/api/guilds/1310034212371566612/widget.png?style=shield)](https://discord.gg/JnMJV33QHu)

Supported targets: `net8.0`, `net9.0`, `net10.0` and `net11.0`. The package depends on the `Microsoft.AspNetCore.App` shared framework and on `Cortex.Mediator`.

## 🚀 Getting Started

### Install via NuGet

```bash
dotnet add package Cortex.Mediator.AspNetCore
```

## 🛠️ Setup

In `Program.cs`:

```csharp
using Cortex.Mediator.AspNetCore;
using Cortex.Mediator.DependencyInjection;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddCortexMediator(new[] { typeof(Program) });
builder.Services.AddCortexMediatorAspNetCore(o => o
    .Map<NotFoundException>(StatusCodes.Status404NotFound));

var app = builder.Build();

app.UseExceptionHandler(); // required: AddCortexMediatorAspNetCore only registers the handler

app.MapCommand<CreateOrderCommand, Guid>("/orders", (command, id) => $"/orders/{id}");
app.MapVoidCommand<CancelOrderCommand>("/orders/cancel");
app.MapQuery<GetOrderQuery, OrderDto>("/orders/{id}");
app.MapStreamQuery<ListOrdersQuery, OrderDto>("/orders");

app.Run();
```

`AddCortexMediatorAspNetCore` calls `AddProblemDetails()` and registers the exception handler. The `configure` argument is optional.

## 📡 Endpoint helpers

All helpers are extension methods on `IEndpointRouteBuilder` and live in the `Cortex.Mediator.AspNetCore` namespace.

| Helper | Verb | Binding | Success status |
|---|---|---|---|
| `MapCommand<TCommand, TResult>(pattern)` | POST | JSON body | `200 OK` with the result |
| `MapCommand<TCommand, TResult>(pattern, location)` | POST | JSON body | `201 Created` with the result and a `Location` header from `location(command, result)` |
| `MapVoidCommand<TCommand>(pattern)` | POST | JSON body | `204 No Content` |
| `MapQuery<TQuery, TResult>(pattern)` | GET | route and query string through `[AsParameters]` | `200 OK` with the result |
| `MapStreamQuery<TQuery, TResult>(pattern)` | GET | route and query string through `[AsParameters]` | `200 OK` with a JSON array |

Every helper returns a `RouteHandlerBuilder`, so you can keep chaining endpoint metadata:

```csharp
app.MapCommand<CreateOrderCommand, Guid>("/orders", (command, id) => $"/orders/{id}")
   .RequireAuthorization()
   .WithName("CreateOrder");
```

The request's `RequestAborted` token is passed to the mediator.

### Command binding

- Commands are read from the JSON body only. Route values are not merged into the command. If a command needs a route id, map a custom endpoint with `app.MapPost(...)` and call `IMediator` yourself.
- Every settable property of the command (and of a query, through `[AsParameters]`) can be set by the caller. Keep server-owned values such as the current user or tenant out of the request type and add them in the handler.
- An empty body or the JSON literal `null` gives `400 Bad Request` and the mediator is not called.

### Streaming

`MapStreamQuery` writes the results of an `IStreamQuery<TResult>` as a JSON array while the handler produces them. It waits for the first item before it starts the response:

- An exception thrown before the first item reaches the exception handler and becomes a `ProblemDetails` response.
- An exception thrown after the first item has been sent aborts the response, because the status code and headers are already written.

## 🧯 Error mapping

Endpoints do not catch exceptions. They flow to `CortexMediatorExceptionHandler`, which is checked in this order:

| Exception | Response |
|---|---|
| `ValidationException` | `400` with `ValidationProblemDetails` listing the errors |
| `OperationCanceledException` while the request was aborted | `499` with no body |
| A type registered with `Map<TException>(int statusCode)` | That status with a `ProblemDetails` body (title only); the exception message is never written |
| A type registered with `Map<TException>(Func<TException, ProblemDetails> factory)` | The `ProblemDetails` your factory returns; its `Status` is used, or 500 when it is not set |
| Anything else | Not handled by this package; the next exception handler or the default 500 applies |

When several registered types match, the most specific one wins: the handler walks up the base types of the thrown exception. The built-in handling of `ValidationException` and cancellation always runs first.

```csharp
using Microsoft.AspNetCore.Mvc; // ProblemDetails

builder.Services.AddCortexMediatorAspNetCore(o => o
    .Map<NotFoundException>(StatusCodes.Status404NotFound)
    .Map<ConflictException>(ex => new ProblemDetails
    {
        Status = StatusCodes.Status409Conflict,
        Title = "Conflict",
        Detail = ex.Message // you decide what is safe to expose
    }));
```

`Result<T>` mapping is planned once the result-aware pipeline exists; it is not part of this release.

## 💬 Contributing
We welcome contributions from the community! Open an issue or a pull request at [github.com/buildersoftio/cortex](https://github.com/buildersoftio/cortex).

## 📄 License
This project is licensed under the MIT License.

## Contact
- Email: support@buildersoft.io
- Website: https://buildersoft.io
- GitHub Issues: [Cortex Data Framework Issues](https://github.com/buildersoftio/cortex/issues)
