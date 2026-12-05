# Plan: Cortex.Mediator.AspNetCore endpoints and ProblemDetails (#268)
Status: done
Date: 2026-12-05 · Agent: lead-developer · Size: large · Base: v3.2/release@cbe7fbb · Branch: v3/feature/268
Approved: 2026-12-05 via info.request
Consent: Team per task (2026-12-05)
Execution: inline
Spec: docs/plans/2026-12-05-mediator-aspnetcore-268-design.md
Discovery: fast · Voice: plain
Request: "Lets implement the feature described at issue #268. and after implementing we create a PR to merge to v3.2/release."

## Goal
A new `Cortex.Mediator.AspNetCore` package, packed for net8.0-net11.0, provides `MapCommand`, `MapVoidCommand`, `MapQuery` and `MapStreamQuery` plus an `IExceptionHandler`, all proven by loopback Kestrel tests on net11.0 and net8.0, and a PR into v3.2/release.

## Context
- Issue: https://github.com/buildersoftio/cortex/issues/268 (labels enhancement, feature).
- Decision (2026-12-05): defer `Result<T>` HTTP mapping until the result-aware pipeline exists. No result-aware pipeline exists in `src/Cortex.Mediator` (a search for `Result<`/`IResult` finds none).
- Decision (2026-12-05): value commands return 200 by default; an explicit Location factory returns 201.
- The approved design note fixes the API, targets, responses and test approach.
- `src/Cortex.Mediator/IMediator.cs:24-108` provides the sending methods: `SendCommandAsync<TCommand,TResult>`, `SendCommandAsync<TCommand>` (void), `SendQueryAsync<TQuery,TResult>` and `CreateStream<TQuery,TResult>`.
- `src/Cortex.Mediator/Exceptions/ValidationException.cs:9-17` exposes `IReadOnlyDictionary<string, string[]> Errors`.
- `src/Cortex.Mediator/Mediator.cs:285` already unwraps `TargetInvocationException`, so handlers receive the original exception.
- `src/Cortex.Mediator/DependencyInjection/ServiceCollectionExtensions.cs:18` is `AddCortexMediator(IServiceCollection, Type[] handlerAssemblyMarkerTypes, Action<MediatorOptions>)`.
- Sibling template: `src/Cortex.Mediator.Behaviors.FluentValidation/Cortex.Mediator.Behaviors.FluentValidation.csproj:1-72`. It has the metadata block, packs `Assets\cortex.png` and `Assets\license.md`, and packs its own README.
- No project in `src` uses a `FrameworkReference` yet. Installed: SDK 11.0.100, plus the ASP.NET Core 8.0.34 and 11.0.0 runtimes.
- `src/Cortex.Tests/Cortex.Tests.csproj:4` targets `net11.0;net8.0`, with Nullable and ImplicitUsings enabled.
- `README.md:129-142` lists the Mediator family under Project Structure, with badges.
- AGENTS.md: "Code has to compile for every TFM in the list." "Commits use Conventional Commits with a scope." "Branches are named `v3/feature/<issue>`."

## Approach
Create the project from the FluentValidation sibling's csproj. Restrict targets to net8.0-net11.0 and replace the NuGet references with the ASP.NET Core framework reference. Build the exception handler and registration first, because every endpoint test relies on ProblemDetails. Then add the three request/response helpers, then the streaming helper with its first-item prefetch. Each piece starts from a failing loopback-Kestrel test in a shared test host helper. Finish with the package README, the root README badge and a pack check of the produced nupkg.
- Rejected: Microsoft.AspNetCore.TestHost, because it would be a new versioned test dependency per TFM; loopback Kestrel needs none.
- Rejected: custom middleware, or try/catch inside endpoints. See the design note.

## Global constraints
- Targets `net11.0;net10.0;net9.0;net8.0`; `LangVersion 12`; no `<Nullable>`; namespace `Cortex.Mediator.AspNetCore`.
- Package dependencies: only `FrameworkReference Microsoft.AspNetCore.App` and the `Cortex.Mediator` project reference. No new NuGet packages anywhere, the test project included.
- Responses:
  - Successes: MapCommand 200, or 201 with Location; MapVoidCommand 204; MapQuery 200; MapStreamQuery 200 with a JSON array.
  - Errors: ValidationException gives 400 ValidationProblemDetails with Errors; a cancelled request gives 499 with no body; a mapped exception gives its status with no exception message; anything else is not handled by this package.
- Do not hand-edit `<Version>`; keep `1.0.0` like the siblings. Do not publish packages or merge the PR.

## Out of scope
- `Result<T>` mapping, notifications, AOT request-delegate generation, wiki docs, and changes to `Cortex.Mediator` itself.

## Verification
- `dotnet build Cortex.sln -c Release -v quiet -consoleLoggerParameters:ErrorsOnly;Summary` → exit 0, 0 Error(s), with `Cortex.Mediator.AspNetCore.1.0.0.nupkg` produced.
- `dotnet test src/Cortex.Tests/Cortex.Tests.csproj -c Release --no-build --filter "FullyQualifiedName~Mediator" -v minimal` → exit 0, Failed: 0 on both net11.0 and net8.0.
- End to end: the AspNetCore tests start real Kestrel apps on 127.0.0.1:0 and assert status codes, headers and JSON bodies for every helper and error mapping. The nupkg contains README.md, license.md, cortex.png and four framework groups.

## Review focus
- 499 must only apply when `RequestAborted` is cancelled; any other OperationCanceledException is left unhandled (Task 1 test).
- Mapped exceptions must not leak `exception.Message`, and the most specific registered base type must win (Task 1 tests).
- The stream prefetch must not lose or duplicate the first item, and must dispose the enumerator (Task 3 tests).
- `[AsParameters]` binding on a generic closed type must work on net8.0 as well as net11.0 (Task 2, run on both TFMs).

## Orchestration
- Consent: Team per task (2026-12-05) · Estimate: 13 agents, 7 waves, about 38 cards (5 extra), ≈8× Solo tokens
- Companions: developer=developer · code-reviewer=code-reviewer

| Wave | Phase | Agents | Access | Briefs | Gate | Status |
|---|---|---|---|---|---|---|
| 1 | Implement Task 1 | developer + code-reviewer | write / read-only | impl, rev (dependsOn) | APPROVE + SPEC: MET; lead verify-and-commit | done |
| 2 | Implement Task 2 | developer + code-reviewer | write / read-only | impl, rev (dependsOn) | APPROVE + SPEC: MET; lead verify-and-commit | done |
| 3 | Implement Task 3 | developer + code-reviewer | write / read-only | impl, rev (dependsOn) | APPROVE + SPEC: MET; lead verify-and-commit | done |
| 4 | Implement Task 4 | developer + code-reviewer | write / read-only | impl, rev (dependsOn) | APPROVE + SPEC: MET; lead verify-and-commit | done |
| 5 | Final review | code-reviewer (cross-task) + security-reviewer | read-only | diff file | findings at THRESHOLD 80 | done |
| 6 | Refute | 3 code-reviewers | read-only | Critical/Important findings | ≥2 of 3 CONFIRMED | skipped: 0 Critical or Important findings |
| 7 | Critic | code-reviewer (completeness) | read-only | request, Goal, Verification, commits | COMPLETE | done |

## Tasks
### Task 1: Scaffold the package with registration and the exception handler
- [x] Done
Files: `src/Cortex.Mediator.AspNetCore/Cortex.Mediator.AspNetCore.csproj` (create), `src/Cortex.Mediator.AspNetCore/Assets/cortex.png` (create, copied from FluentValidation), `src/Cortex.Mediator.AspNetCore/Assets/license.md` (create, copied), `src/Cortex.Mediator.AspNetCore/README.md` (create, short placeholder heading so packing succeeds; completed in Task 4), `src/Cortex.Mediator.AspNetCore/CortexMediatorAspNetCoreOptions.cs` (create), `src/Cortex.Mediator.AspNetCore/CortexMediatorExceptionHandler.cs` (create), `src/Cortex.Mediator.AspNetCore/ServiceCollectionExtensions.cs` (create), `Cortex.sln` (modify), `src/Cortex.Tests/Cortex.Tests.csproj` (modify: FrameworkReference + ProjectReference), `src/Cortex.Tests/Mediator/Tests/AspNetCore/AspNetCoreTestHost.cs` (create), `src/Cortex.Tests/Mediator/Tests/AspNetCore/AspNetCoreExceptionHandlerTests.cs` (create), `docs/plans/2026-12-05-mediator-aspnetcore-268-design.md` (add), `docs/plans/2026-12-05-mediator-aspnetcore-268.md` (add)
Depends on: none
Covers: none
Interfaces: produces `public static IServiceCollection AddCortexMediatorAspNetCore(this IServiceCollection services, Action<CortexMediatorAspNetCoreOptions> configure = null)`; `CortexMediatorAspNetCoreOptions.Map<TException>(int statusCode)` and `Map<TException>(Func<TException, ProblemDetails> factory)` (where TException : Exception), each returning the options; `public sealed class CortexMediatorExceptionHandler : IExceptionHandler`. The test helper `AspNetCoreTestHost.StartAsync(Action<IServiceCollection>, Action<WebApplication>)` returns a disposable host with an `HttpClient Client`.
- [x] Create the csproj from the sibling template (targets net11.0-net8.0, FrameworkReference, project reference), copy the assets, add the placeholder README, and run `dotnet sln Cortex.sln add src/Cortex.Mediator.AspNetCore/Cortex.Mediator.AspNetCore.csproj`.
- [x] Add the test references and the loopback host helper. The helper uses `WebApplication.CreateSlimBuilder`, `UseUrls("http://127.0.0.1:0")`, `app.UseExceptionHandler()`, and reads the bound address from `IServerAddressesFeature`.
- [x] Red: write tests with endpoints that throw directly:
  - ValidationException → 400, `application/problem+json`, errors `{"Name":["Required"]}`.
  - A mapped `KeyNotFoundException` (status 404) → 404, title "Not Found", and the body does not contain the exception message.
  - A factory mapping → its ProblemDetails.
  - A base-type mapping (`ArgumentException`: 422) plus a derived-type mapping (`ArgumentNullException`: 409) → the derived type wins.
  - An unmapped `InvalidOperationException` → 500.
  - An OperationCanceledException with the request not aborted → 500.
  - An OperationCanceledException with `RequestAborted` cancelled → the handler returns true and the status is 499. Test this one by invoking the handler directly with a `DefaultHttpContext`, because a real client cannot read a reset response.
  Run them and see compile or behaviour failures.
- [x] Green: implement the options, the handler (writes via `IProblemDetailsService.TryWriteAsync`) and the registration (`AddProblemDetails`, `AddExceptionHandler<CortexMediatorExceptionHandler>`, `Configure`).
Run: `dotnet build Cortex.sln -c Release -v quiet -consoleLoggerParameters:ErrorsOnly;Summary && dotnet test src/Cortex.Tests/Cortex.Tests.csproj -c Release --no-build --filter "FullyQualifiedName~AspNetCore" -v minimal`
Expected: exit 0; build 0 Error(s); test summary Failed: 0 for net11.0 and net8.0, with at least 7 passed on each.
Commit: feat(mediator-aspnetcore): add package with ProblemDetails exception handler (#268)

### Task 2: Add MapCommand, MapVoidCommand and MapQuery
- [x] Done
Files: `src/Cortex.Mediator.AspNetCore/EndpointRouteBuilderExtensions.cs` (create), `src/Cortex.Tests/Mediator/Tests/AspNetCore/AspNetCoreEndpointTests.cs` (create), `docs/plans/2026-12-05-mediator-aspnetcore-268.md` (modify)
Depends on: Task 1
Covers: none
Interfaces: produces these extensions on `IEndpointRouteBuilder endpoints`, each returning `RouteHandlerBuilder`:
- `MapCommand<TCommand, TResult>(string pattern) where TCommand : ICommand<TResult>` (POST, `[FromBody]`, `Ok<TResult>`)
- `MapCommand<TCommand, TResult>(string pattern, Func<TCommand, TResult, string> location)` (POST, `Created<TResult>`)
- `MapVoidCommand<TCommand>(string pattern) where TCommand : ICommand` (POST, `NoContent`)
- `MapQuery<TQuery, TResult>(string pattern) where TQuery : IQuery<TResult>` (GET, `[AsParameters]`, `Ok<TResult>`)
Every helper passes `HttpContext.RequestAborted` to the mediator.
- [x] Red: write tests with real handlers registered through `AddCortexMediator(new[] { typeof(AspNetCoreEndpointTests) })`, in a nested public namespace so handler scanning stays local:
  - POST command → 200 and the JSON result.
  - The location overload → 201, `Location: /orders/<id>`, and the JSON result.
  - The void command → 204, and the handler observed the body value.
  - GET `/orders/{id}?includeLines=true` → 200, with route and query values bound into the query record.
  - A handler throwing ValidationException → 400 ProblemDetails.
  - `.WithName("x")` metadata appears on the endpoint (proves the RouteHandlerBuilder is returned).
- [x] Green: implement the extensions with typed results.
Run: `dotnet build Cortex.sln -c Release -v quiet -consoleLoggerParameters:ErrorsOnly;Summary && dotnet test src/Cortex.Tests/Cortex.Tests.csproj -c Release --no-build --filter "FullyQualifiedName~AspNetCore" -v minimal`
Expected: exit 0; Failed: 0 on both TFMs; the endpoint tests are included.
Commit: feat(mediator-aspnetcore): add command and query endpoint mapping (#268)

### Task 3: Add MapStreamQuery
- [x] Done
Files: `src/Cortex.Mediator.AspNetCore/EndpointRouteBuilderExtensions.cs` (modify), `src/Cortex.Mediator.AspNetCore/PrefetchedAsyncEnumerable.cs` (create, internal), `src/Cortex.Tests/Mediator/Tests/AspNetCore/AspNetCoreStreamEndpointTests.cs` (create), `docs/plans/2026-12-05-mediator-aspnetcore-268.md` (modify)
Depends on: Task 2
Covers: none
Interfaces: produces `MapStreamQuery<TQuery, TResult>(string pattern) where TQuery : IStreamQuery<TResult>`: GET, `[AsParameters]`, returns `RouteHandlerBuilder`.
- [x] Red: write tests:
  - A stream of 3 items → 200 and the JSON array `[1,2,3]` in order.
  - An empty stream → `[]`.
  - A stream handler that throws ValidationException before the first yield → 400 ProblemDetails, not a 200 with a broken body.
  - The internal prefetch wrapper yields the first item exactly once and disposes the source enumerator. This is a unit test, made visible with `InternalsVisibleTo Cortex.Tests` in the csproj.
- [x] Green: implement the prefetch (call `MoveNextAsync` once inside the handler, then return a wrapper that replays the first item) and the endpoint.
Run: `dotnet build Cortex.sln -c Release -v quiet -consoleLoggerParameters:ErrorsOnly;Summary && dotnet test src/Cortex.Tests/Cortex.Tests.csproj -c Release --no-build --filter "FullyQualifiedName~AspNetCore" -v minimal`
Expected: exit 0; Failed: 0 on both TFMs.
Commit: feat(mediator-aspnetcore): add streaming query endpoint mapping (#268)

### Task 4: Document the package and verify the pack
- [x] Done
Files: `src/Cortex.Mediator.AspNetCore/README.md` (modify), `README.md` (modify: Project Structure entry and badge after line 142), `docs/plans/2026-12-05-mediator-aspnetcore-268.md` (modify)
Depends on: Task 3
Covers: none
Interfaces: none
- [x] Write the package README: install, `AddCortexMediatorAspNetCore` with `Map<T>`, `app.UseExceptionHandler()`, the four helpers with their status codes, the note that commands are body-bound, and the note that Result mapping is pending.
- [x] Add the root README entry `Cortex.Mediator.AspNetCore` with its NuGet badge in the Mediator group.
- [x] Inspect the produced nupkg with PowerShell `System.IO.Compression.ZipFile`. It must list README.md, license.md and cortex.png, and the nuspec must have dependency groups for net8.0, net9.0, net10.0 and net11.0, each depending on Cortex.Mediator.
Run: `dotnet build Cortex.sln -c Release -v quiet -consoleLoggerParameters:ErrorsOnly;Summary && dotnet test src/Cortex.Tests/Cortex.Tests.csproj -c Release --no-build --filter "FullyQualifiedName~Mediator" -v minimal && powershell -NoProfile -Command "<nupkg content check>"`
Expected: exit 0; Failed: 0 for the Mediator filter on both TFMs; the check prints the 3 files and 4 groups.
Commit: docs(mediator-aspnetcore): document package and add README badge (#268)

## Risks
- Loopback Kestrel tests may be blocked by local firewall policy. Mitigation: bind only 127.0.0.1 and use port 0. If binding fails, stop and report rather than skip the tests.
- `[AsParameters]` with a generic type argument relies on the runtime RequestDelegateFactory. If it fails on one TFM, the fallback is a Ruling to bind queries by explicit parameter mapping, asked first because it changes the API.
- Streaming-aborted responses after the first item cannot carry ProblemDetails. This is documented behaviour, not a defect.

## Progress
- 2026-12-05 Task 1: complete — red run failed to compile (CS0234/CS0246: package not yet created); green: build 0 Error(s), AspNetCore tests Failed: 0, Passed: 7 on net11.0 and net8.0
- 2026-12-05 Review: Task 1 code-reviewer APPROVE, SPEC: MET; 1 Minor finding (project nested under a new `src` solution folder) fixed by the lead: nested under the `Mediator` folder
- 2026-12-05 Parked: P1 Minor src/Cortex.Mediator.AspNetCore/CortexMediatorExceptionHandler.cs:61-63 — the status is set before `TryWriteAsync`; when no ProblemDetails writer accepts the request (an Accept header without JSON), the handler returns false with the mapped status already set
- 2026-12-05 Task 2: complete — red run failed to compile (CS1061: MapCommand/MapVoidCommand/MapQuery missing); green: build 0 Error(s), AspNetCore tests Failed: 0 on net11.0 and net8.0
- 2026-12-05 Review: Task 2 code-reviewer APPROVE, SPEC: MET, 0 findings at 80; 1 POSSIBLE (empty body → 500) confirmed by the lead with a red run (4 failed: expected BadRequest, actual InternalServerError) and fixed
- 2026-12-05 Ruling: command endpoints return an empty 400 (`TypedResults.BadRequest()`) when the body is empty or `null` — the library is nullable-oblivious, so ASP.NET Core treats `[FromBody] TCommand` as optional and `EmptyBodyBehavior.Disallow` cannot make it required; an empty 400 matches ASP.NET Core's own response for a missing required body — cost if wrong: clients see no ProblemDetails body for this case
- 2026-12-05 Task 3: complete — red run failed to compile (CS1061 MapStreamQuery, CS0246 PrefetchedAsyncEnumerable); green: build 0 Error(s), AspNetCore tests Failed: 0, Passed: 25 on net11.0 and net8.0 (developer report; re-run by the lead in the commit command)
- 2026-12-05 Review: Task 3 code-reviewer APPROVE, SPEC: MET, 0 findings at 80; 2 minor points parked
- 2026-12-05 Parked: P2 Minor src/Cortex.Mediator.AspNetCore/PrefetchedAsyncEnumerable.cs:51 — with an empty prefetch the wrapper calls `MoveNextAsync` again on a source that already returned false; C# async iterators tolerate it, a hand-written enumerator might not
- 2026-12-05 Parked: P3 Minor src/Cortex.Mediator.AspNetCore/EndpointRouteBuilderExtensions.cs:159 — if an endpoint filter replaces the result, the prefetched enumerator is never enumerated or disposed until garbage collection
- 2026-12-05 Task 4: complete — direct: docs only, no test covers README text; code-reviewer APPROVE, SPEC: MET, 0 findings at 80; verified by the Verification chain in the Task 4 commit command
- 2026-12-05 Review: final cross-task code-reviewer APPROVE, SPEC: MET, 3 Minor findings, 0 Critical or Important; security-reviewer CLEAN (nothing at 8/10 or higher); critic COMPLETE; refute wave not needed; 0 confirmed, 0 fixed, 3 parked
- 2026-12-05 Ruling: README gains `using Microsoft.AspNetCore.Mvc;` in the factory-mapping sample and an over-posting note (security reviewer's hardening advice) — docs only, committed with the final plan edit — cost if wrong: none beyond wording
- 2026-12-05 Parked: F1 Minor AGENTS.md:7,22 — AGENTS.md still says 35 projects (now 36) and does not list the ASP.NET Core 8 and 11 runtimes that `Cortex.Tests` now needs; AGENTS.md changes need the user's approval
- 2026-12-05 Parked: F2 Minor src/Cortex.Tests/Mediator/Tests/AspNetCore/AspNetCoreEndpointTests.cs — no test proves `RequestAborted` reaches the mediator
- 2026-12-05 Parked: F3 Minor src/Cortex.Tests/Mediator/Tests/AspNetCore/AspNetCoreExceptionHandlerTests.cs — "unmapped exceptions are not handled" is checked only through the 500 status, not `TryHandleAsync` returning false
