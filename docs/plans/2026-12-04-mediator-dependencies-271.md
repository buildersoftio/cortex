# Plan: Trim Cortex.Mediator package dependencies (#271)
Status: done
Date: 2026-12-04 · Agent: lead-developer · Size: medium · Base: v3.2/release@3c3d07c4 · Branch: v3/feature/271
Approved: 2026-12-04 via info.request; test-project and smoke-app reference extensions approved 2026-12-05 via info.request
Consent: solo
Execution: inline
Spec: none
Discovery: fast · Voice: plain
Request: "Lets implement the feature described at issue #271. and after implementing we create a PR to merge to v3.2/release."

## Goal
Cortex.Mediator ships reduced dependencies for all seven target frameworks, with a passing Release solution build, passing Mediator tests, verified packed nuspec dependency groups, and a PR targeting v3.2/release.

## Context
- Issue: https://github.com/buildersoftio/cortex/issues/271 (Trim Cortex.Mediator package dependencies). Remove the unused configuration dependency and using; reference DI abstractions instead of the implementation; retain explicit System.Text.Json only where it is not in-box; defer extracting caching until a later major version.
- `src/Cortex.Mediator/Cortex.Mediator.csproj:4` targets net11.0, net10.0, net9.0, net8.0, net7.0, netstandard2.1, and netstandard2.0. Lines 63-70 declare the current unconditional dependencies, all at 9.0.3.
- `src/Cortex.Mediator/DependencyInjection/ServiceCollectionExtensions.cs:7` has the unused configuration using. Registration uses IServiceCollection, ServiceDescriptor, TryAddEnumerable and Configure, not the DI container implementation.
- `src/Cortex.Mediator/Caching/DefaultCacheKeyGenerator.cs:19-23,73` uses JsonSerializerOptions and JsonSerializer.Serialize, available in-box on every modern .NET target listed.
- `src/Cortex.Mediator/DependencyInjection/CachingServiceCollectionExtensions.cs:33,67` calls AddMemoryCache; caching dependencies and public types must remain.
- `AGENTS.md:35`: "Code has to compile for every TFM in the list." `AGENTS.md:48` requires Conventional Commits and `v3/feature/<issue>` branches, with PRs into the release branch.
- Pre-existing local modification: `src/Cortex.Tests/Cortex.Tests.csproj:4` changes net11.0;net8.0 to net11.0. Preserve this hunk and exclude it from commits; only the separately approved DI package reference is committed from that file.
- Installed SDK: 11.0.100; runtimes include .NET 8 and 11. GitHub CLI 2.97.0 is installed.
- Assumption: verify tests for the currently configured net11.0 target; do not override the user's test-project target selection. Every library target is still covered by the full solution build.
- `tools/Cortex.Mediator.SourceGenerator.Smoke/Program.cs:34` also builds a DI container, so its executable needs an explicit implementation reference after the library reference is removed.

## Approach
Make the smallest dependency edits without changing runtime APIs. Replace Microsoft.Extensions.DependencyInjection with Microsoft.Extensions.DependencyInjection.Abstractions at the existing 9.0.3 version, remove Configuration.Abstractions and its unused using, and add an explicit condition for System.Text.Json on the two netstandard targets. Add a PowerShell package regression check that reads the real nupkg, asserts all seven framework groups, and compares each group's dependency set with the required set, accounting for .NET 11's in-box abstractions and Options. Run that check against a freshly built baseline package before changing dependencies, then repeat against the updated package. Add an explicit DI implementation reference to Cortex.Tests, whose container tests previously relied on the library's transitive reference. Build the whole solution and run the Mediator test filter before committing. Review the change lens by lens, record final evidence in this plan, and ask to push and create the requested PR.
- Rejected: extracting caching now, because the issue explicitly defers that breaking change.
- Rejected: upgrading dependency versions, because this issue trims dependencies rather than updating them.

## Global constraints
- Preserve all seven existing target frameworks, public APIs, caching types and caching dependencies.
- Keep existing dependency versions at 9.0.3.
- System.Text.Json is explicit only for netstandard2.0 and netstandard2.1.
- Leave the pre-existing test-project target-framework modification untouched and outside every commit; selectively stage only the approved DI reference from this file.
- Use branch v3/feature/271; PR base v3.2/release. Do not publish packages or merge the PR.

## Out of scope
- A new Cortex.Mediator.Caching package, distributed caching (#218), dependency upgrades, runtime behavior changes, release automation changes, and unrelated test-project edits.

## Verification
- `dotnet build Cortex.sln -c Release -v quiet -consoleLoggerParameters:ErrorsOnly;Summary` → exit 0, 0 Error(s), every declared library TFM built and packages produced; warnings remain enabled but only their count is printed.
- `dotnet test src/Cortex.Tests/Cortex.Tests.csproj -c Release -f net11.0 --no-build --filter "FullyQualifiedName~Mediator" -v minimal` → exit 0, Failed: 0 and a nonzero test count.
- `powershell -NoProfile -File tools/Test-MediatorPackageDependencies.ps1` → exit 0, seven verified dependency groups and PACKAGE DEPENDENCIES OK.
- `dotnet run --project tools/Cortex.Mediator.SourceGenerator.Smoke -c Release -v quiet -consoleLoggerParameters:ErrorsOnly;Summary` → exit 0, SMOKE OK: 10 checks passed through GeneratedMediator.
- End to end: the freshly produced Cortex.Mediator.1.0.0.nupkg contains no configuration or DI implementation dependency, JSON only on netstandard, and the retained caching/logging/options/DI abstractions dependencies (in-box abstractions and Options are pruned on net11.0); Mediator tests still pass.

## Review focus
- Framework conditions must not drop JSON from either netstandard target or retain it on modern .NET.
- The package checker must reject missing/extra groups or dependencies rather than silently accepting zero checks.
- Caching registration and serialization must remain functional with the reduced package references.
- The test-project modification must stay outside the PR.

## Orchestration
Lead only. This is a small, coupled package configuration change; no sub-agents are needed.

## Tasks
### Task 1: Trim and verify Mediator dependencies
- [x] Done
Files: `src/Cortex.Mediator/Cortex.Mediator.csproj` (modify), `src/Cortex.Mediator/DependencyInjection/ServiceCollectionExtensions.cs` (modify), `src/Cortex.Tests/Cortex.Tests.csproj` (modify approved DI reference only), `tools/Cortex.Mediator.SourceGenerator.Smoke/Cortex.Mediator.SourceGenerator.Smoke.csproj` (modify), `tools/Test-MediatorPackageDependencies.ps1` (create), `docs/plans/2026-12-04-mediator-dependencies-271.md` (modify)
Depends on: none
Covers: none
Interfaces: none
- [x] Create a dependency checker for the generated nupkg: require exactly the seven existing TFM groups, compare each dependency set, and require JSON only on the two netstandard targets; dispose archive streams.
- [x] Build Cortex.Mediator in Release before editing its dependencies, run the checker and confirm it fails on the current excess/missing dependencies.
- [x] Remove Configuration.Abstractions and the unused using, replace the DI package with its abstractions, and condition System.Text.Json on netstandard2.0 or netstandard2.1.
- [x] Add Microsoft.Extensions.DependencyInjection 9.0.3 explicitly to Cortex.Tests; stage only this addition with a cached patch, not the pre-existing target-framework hunk. Verify the staged paths and diff before committing without a pathspec so Git preserves partial staging.
- [x] Add the same explicit DI reference to the source-generator smoke executable and verify its generated mediator dispatches correctly.
- [x] Check the four Review focus items against the code, package and test evidence.
Run: `dotnet build Cortex.sln -c Release -v quiet -consoleLoggerParameters:ErrorsOnly;Summary && dotnet test src/Cortex.Tests/Cortex.Tests.csproj -c Release -f net11.0 --no-build --filter "FullyQualifiedName~Mediator" -v minimal && powershell -NoProfile -File tools/Test-MediatorPackageDependencies.ps1 && dotnet run --project tools/Cortex.Mediator.SourceGenerator.Smoke -c Release -v quiet -consoleLoggerParameters:ErrorsOnly;Summary`
Expected: exit 0, 0 Error(s), Failed: 0 with tests executed, PACKAGE DEPENDENCIES OK for seven target groups, and SMOKE OK: 10 checks passed.
Commit: feat(mediator): trim package dependencies (#271)

## Risks
- Removing a direct reference does not remove dependencies transitively required by retained packages. Acceptance concerns the Cortex.Mediator nuspec's direct dependency groups.
- Existing package audit warnings or unrelated solution build/test failures may surface; report them separately and do not weaken checks.
- JSON behavior now follows each modern runtime's in-box version, as requested by the issue.

## Progress
- 2026-12-04 Ruling: run tests for net11.0 as locally configured, while compiling all library TFMs — preserve the user's existing test-project edit; net8.0 test execution is not covered.
- 2026-12-05 Task 1: baseline red — the Release Mediator build had 0 Error(s); the package checker exited 1 on net10.0's configuration/DI implementation dependencies instead of DI abstractions.
- 2026-12-05 Task 1: repair 1/3 — solution build failed with CS0246 for ServiceProvider in ScheduledCommandProcessorTests.cs:113; user approved a direct DI implementation reference at 9.0.3 in Cortex.Tests, with selective staging to exclude their target-framework edit.
- 2026-12-05 Ruling: require only Caching.Memory in net11.0's packed dependency group — project.assets.json lists Caching.Abstractions, DI.Abstractions, Logging.Abstractions and Options in packagesToPrune because .NET 11 supplies them in-box; the initial checker expectation was incorrect, not the package.
- 2026-12-05 Task 1: smoke-consumer red — its Release build failed with CS1061 for BuildServiceProvider at Program.cs:34; user approved an explicit DI 9.0.3 reference in the smoke executable. Green: SMOKE OK: 10 checks passed through GeneratedMediator.
- 2026-12-05 Task 1: complete — Release solution build succeeded with 0 Error(s), 103 Warning(s); net11.0 Mediator filter passed 441/441, 0 skipped; packed dependency check passed all seven groups. Final verify-and-commit repeats these checks plus the smoke run.
- 2026-12-05 Ruling: commit the inspected index without a pathspec after applying a one-hunk cached patch — a pathspec commit would include the user's unstaged target-framework hunk; staged diff contains only the new DI reference, and the unstaged diff contains only the original target change.
- 2026-12-05 Review: preliminary correctness, spec, tests/silent-failure, simplification and security checks found no remaining defect. The optional eng-review-checks reference tool is unavailable because the Docker sandbox is disabled; the role's own review checklist is used instead.
- 2026-12-05 Review: final committed branch review against v3.2/release — 0 findings, 0 confirmed, 0 fixed, 0 parked. Correctness: all seven library TFMs compile and package groups match the required dependency sets. Spec: every issue item and both approved consumer-reference extensions are present, with caching APIs and versions unchanged. Tests/silent failures: 441 Mediator tests execute with 0 failed and 0 skipped, the package checker failed before the metadata fix and validates exactly seven groups, and the smoke app passes 10 checks. Simplification: only dependency metadata, the unused import and package verification tooling changed. Security: no new trust boundary or credentials. Completeness: six committed files match the approved scope; the test-project target-framework hunk remains uncommitted.
- 2026-12-05 Task 1: committed as 12c24bd (feat(mediator): trim package dependencies (#271)); verify-and-commit passed with solution build 0 Error(s), 48 Warning(s), 441/441 Mediator tests, PACKAGE DEPENDENCIES OK (7 target groups), and SMOKE OK: 10 checks passed through GeneratedMediator.
- 2026-12-05 Ruling: runtime/library changes are direct configuration and unused-import cleanup; package-level regression evidence is red then green. The only consumers that construct the DI container now reference its implementation explicitly.
- 2026-12-05 Not covered: the net8.0 xUnit target and the unfiltered non-Mediator suite were not run; the net8.0 generated-mediator smoke executable was run. No independent-agent review was requested or used. No release, publish or merge is performed; PR creation follows the user's Git choice.
