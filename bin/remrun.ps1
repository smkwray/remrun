$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$env:REMRUN_ROOT = Resolve-Path (Join-Path $ScriptDir "..")
# Commands remrun launches here get the caller's PYTHONPATH back, not this one.
$env:REMRUN_CALLER_PYTHONPATH = if (Test-Path Env:PYTHONPATH) { "set:$env:PYTHONPATH" } else { "unset" }
$env:PYTHONPATH = "$env:REMRUN_ROOT\src;$env:PYTHONPATH"
python -m remrun.cli @args
