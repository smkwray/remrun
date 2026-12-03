# Invoke this launcher (& .\remrun.ps1, or pwsh -File); do not dot-source it.
$script:__remrun_dir = Split-Path -Parent $MyInvocation.MyCommand.Path
# Keep this launcher's variables out of the calling session: restore them afterwards.
$script:__remrun_names = 'REMRUN_ROOT', 'PYTHONPATH', 'REMRUN_CALLER_PYTHONPATH', 'REMRUN_LAUNCHER_PYTHONPATH'
$script:__remrun_saved = @{}
$script:__remrun_names | ForEach-Object {
    $script:__remrun_saved[$_] = [Environment]::GetEnvironmentVariable($_, 'Process')
}
try {
    $env:REMRUN_ROOT = Resolve-Path (Join-Path $script:__remrun_dir "..")
    # Commands remrun launches here get the caller's PYTHONPATH back, not this one.
    $env:REMRUN_CALLER_PYTHONPATH = if ($null -ne $script:__remrun_saved['PYTHONPATH']) {
        "set:$($script:__remrun_saved['PYTHONPATH'])"
    } else { 'unset' }
    $env:PYTHONPATH = "$env:REMRUN_ROOT\src;$env:PYTHONPATH"
    $env:REMRUN_LAUNCHER_PYTHONPATH = $env:PYTHONPATH
    python -m remrun.cli @args
} finally {
    # [NullString]::Value removes a variable that was absent; a plain $null would be
    # passed to .NET as an empty string, which newer PowerShell keeps as a value.
    $script:__remrun_names | ForEach-Object {
        if ($null -eq $script:__remrun_saved[$_]) {
            [Environment]::SetEnvironmentVariable($_, [NullString]::Value, 'Process')
        } else {
            [Environment]::SetEnvironmentVariable($_, $script:__remrun_saved[$_], 'Process')
        }
    }
}
exit $LASTEXITCODE
