$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
# Keep this launcher's variables out of the calling session: restore them afterwards.
$Names = 'REMRUN_ROOT', 'PYTHONPATH', 'REMRUN_CALLER_PYTHONPATH', 'REMRUN_LAUNCHER_PYTHONPATH'
$Saved = @{}
foreach ($Name in $Names) { $Saved[$Name] = [Environment]::GetEnvironmentVariable($Name) }
try {
    $env:REMRUN_ROOT = Resolve-Path (Join-Path $ScriptDir "..")
    # Commands remrun launches here get the caller's PYTHONPATH back, not this one.
    $env:REMRUN_CALLER_PYTHONPATH = if ($null -ne $Saved['PYTHONPATH']) { "set:$($Saved['PYTHONPATH'])" } else { "unset" }
    $env:PYTHONPATH = "$env:REMRUN_ROOT\src;$env:PYTHONPATH"
    $env:REMRUN_LAUNCHER_PYTHONPATH = $env:PYTHONPATH
    python -m remrun.cli @args
} finally {
    foreach ($Name in $Names) { [Environment]::SetEnvironmentVariable($Name, $Saved[$Name]) }
}
exit $LASTEXITCODE
