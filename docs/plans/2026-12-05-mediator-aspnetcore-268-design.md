# Design: Cortex.Mediator.AspNetCore endpoints and ProblemDetails (#268)
Status: approved
Approved: 2026-12-05 via info.request
Request: "Lets implement the feature described at issue #268. and after implementing we create a PR to merge to v3.2/release."

## Why
Most Cortex.Mediator users call it from ASP.NET Core and repeat the same steps by hand on every endpoint: inject `IMediator`, send the request, and map `Cortex.Mediator.Exceptions.ValidationException` to a 400 response. The new package supplies these pieces.

## Goals
1. A new package, `Cortex.Mediator.AspNetCore`, with endpoint helpers `MapCommand`, `MapVoidCommand`, `MapQuery` and `MapStreamQuery`. Each helper returns `RouteHandlerBuilder`.
2. An ASP.NET Core 8 `IExceptionHandler` for mediator exceptions, cancelled requests and exception types the application registers.
3. A registration method: `services.AddCortexMediatorAspNetCore(o => ...)`.
4. The standard new-package checklist: csproj metadata, license, icon, README, solution entry and a root README badge.

## Non-goals
- Mapping `Result<T>` values to HTTP responses. The user chose to wait for the result-aware pipeline.
- Notifications, adding OpenAPI metadata beyond what typed results already provide, and AOT request-delegate generation.

## Constraints
- Targets: `net11.0;net10.0;net9.0;net8.0`. `LangVersion 12`, nullable left off, matching the other Mediator projects.
- Dependencies: `<FrameworkReference Include="Microsoft.AspNetCore.App" />` and a project reference to `Cortex.Mediator`. No new NuGet packages.
- Package metadata copied from `Cortex.Mediator.Behaviors.FluentValidation.csproj:3-61`, including `cortex.png`, `license.md` and its own README.
- Successful responses:
  - `MapCommand`: 200 with the result. An overload with a location factory `Func<TCommand, TResult, string>` returns 201 with a `Location` header.
  - `MapVoidCommand`: 204.
  - `MapQuery`: 200.
  - `MapStreamQuery`: 200 with the items as a streamed JSON array.
- Error responses:
  - `ValidationException`: 400 `ValidationProblemDetails` with `Errors` copied from `ValidationException.Errors`.
  - `OperationCanceledException` while `HttpContext.RequestAborted` is cancelled: status 499 if the response has not started, with no body.
  - Any other exception, unless a mapping is registered for it, goes to the next handler (by default ASP.NET Core returns 500).
- Branch: `v3/feature/268`. The PR goes into `v3.2/release`.

## Approaches
- **Chosen:** endpoints built on typed results (`TypedResults.Ok`, `Created`, `NoContent`) plus one `IExceptionHandler` that writes through `IProblemDetailsService`. This uses only built-in ASP.NET Core 8 features, so OpenAPI metadata and any `AddProblemDetails` customization keep working.
- **Rejected:** custom middleware. `IExceptionHandler` is the issue's explicit request and the ASP.NET Core 8 standard.
- **Rejected:** wrapping each endpoint in try/catch. It would bypass the application's exception pipeline and duplicate error handling.

## Decisions
- Commands are read from the JSON request body (`[FromBody] TCommand`). Queries are bound with `[AsParameters] TQuery`. Route values are not merged into commands. Applications that need a route id inside a command map that endpoint themselves; the README says so.
- Public types live in the `Cortex.Mediator.AspNetCore` namespace.
- Mappings:
  - `options.Map<TException>(int statusCode)` writes Status, Title (the standard reason phrase) and Type. It does not include `exception.Message`, so internal details are never exposed by default.
  - `options.Map<TException>(Func<TException, ProblemDetails> factory)` gives full control of the response.
  - When several registered types match, the most specific one wins: the handler walks up the exception's base types.
  - The built-in handling for `ValidationException` and cancellation always runs first.
- `AddCortexMediatorAspNetCore` registers both `AddProblemDetails()` and the handler. The application must still call `app.UseExceptionHandler()`; the README shows it.
- `MapStreamQuery` waits for the first item before writing the response. Errors before the first item become ProblemDetails. Errors after the response has started abort the response.
- `MapQuery` returns 200 with an empty body when the result is null. Missing resources are expected to throw an exception mapped to 404.
- Tests run a real `WebApplication` on a loopback Kestrel port (`127.0.0.1:0`) and call it with `HttpClient`, on both `net11.0` and `net8.0`. `Cortex.Tests.csproj` gains the ASP.NET Core framework reference and a reference to the new project. No test-host package is added.

## Left to the builder
- Internal class names and file layout inside `src/Cortex.Mediator.AspNetCore`.
- Test method names, following the existing `Method_Condition_ShouldResult` style.
