param(
    [string]$PackagePath
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
Add-Type -AssemblyName System.IO.Compression.FileSystem

if (-not $PackagePath) {
    $projectPath = Join-Path $PSScriptRoot '../src/Cortex.Mediator/Cortex.Mediator.csproj'
    [xml]$project = Get-Content -LiteralPath $projectPath -Raw
    $version = $project.Project.PropertyGroup.Version
    $PackagePath = Join-Path $PSScriptRoot "../src/Cortex.Mediator/bin/Release/Cortex.Mediator.$version.nupkg"
}

$expectedFrameworks = @('.NETStandard2.0', '.NETStandard2.1', 'net7.0', 'net8.0', 'net9.0', 'net10.0', 'net11.0')
$commonDependencies = @(
    'Microsoft.Extensions.Caching.Abstractions',
    'Microsoft.Extensions.Caching.Memory',
    'Microsoft.Extensions.DependencyInjection.Abstractions',
    'Microsoft.Extensions.Logging.Abstractions',
    'Microsoft.Extensions.Options'
)

$archive = [System.IO.Compression.ZipFile]::OpenRead((Resolve-Path -LiteralPath $PackagePath).Path)
try {
    $entry = $archive.GetEntry('Cortex.Mediator.nuspec')
    if ($null -eq $entry) {
        throw 'Cortex.Mediator.nuspec is missing from the package.'
    }

    $reader = [System.IO.StreamReader]::new($entry.Open())
    try {
        [xml]$nuspec = $reader.ReadToEnd()
    }
    finally {
        $reader.Dispose()
    }

    $groups = @($nuspec.package.metadata.dependencies.group)
    $actualFrameworks = @($groups | ForEach-Object { $_.targetFramework })
    if ($groups.Count -ne $expectedFrameworks.Count -or
        (Compare-Object $expectedFrameworks $actualFrameworks)) {
        throw "Unexpected dependency groups: $($actualFrameworks -join ', ')."
    }

    foreach ($group in $groups) {
        $framework = $group.targetFramework
        $expected = @($commonDependencies)
        if ($framework -eq 'net11.0') {
            # .NET 11 provides the abstractions and Options in-box; NuGet prunes them.
            $expected = @('Microsoft.Extensions.Caching.Memory')
        }
        if ($framework -in @('.NETStandard2.0', '.NETStandard2.1')) {
            $expected += 'System.Text.Json'
        }

        $actual = @($group.dependency | ForEach-Object { $_.id })
        if (Compare-Object $expected $actual) {
            throw "Unexpected dependencies for ${framework}: $($actual -join ', '). Expected: $($expected -join ', ')."
        }

        Write-Output "Verified ${framework}: $($actual.Count) dependencies."
    }

    Write-Output "PACKAGE DEPENDENCIES OK ($($groups.Count) target groups)."
}
finally {
    $archive.Dispose()
}
