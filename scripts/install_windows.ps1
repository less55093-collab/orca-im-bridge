$ErrorActionPreference = 'Stop'
if ($env:OS -ne 'Windows_NT') { throw 'Requires Windows' }
$root = Split-Path -Parent $PSScriptRoot
$venv = if ($env:ORCA_IM_VENV) { $env:ORCA_IM_VENV } else { Join-Path $root '.venv' }
$python = if ($env:ORCA_IM_PYTHON) { $env:ORCA_IM_PYTHON } else { 'python.exe' }
& $python -I -c 'import sys; sys.exit(sys.version_info < (3,10))'
if ($LASTEXITCODE) { throw 'Set ORCA_IM_PYTHON to Python 3.10+' }
$orca = @($env:ORCA_IM_ORCA_BIN, $env:ORCA_CLI_COMMAND, (Get-Command orca -ErrorAction SilentlyContinue).Source)
foreach ($dir in @("$env:LOCALAPPDATA\Programs", $env:ProgramFiles)) {
    $orca += @("$dir\Orca\resources\bin\orca.exe", "$dir\Orca\resources\bin\orca.cmd")
}
if (-not ($orca | Where-Object { $_ -and (Test-Path -LiteralPath $_ -PathType Leaf) })) {
    throw 'Install Orca or set ORCA_IM_ORCA_BIN'
}
& $python -I -m venv $venv
if ($LASTEXITCODE) { throw 'venv creation failed' }
& "$venv\Scripts\python.exe" -I -m pip install -e $root
if ($LASTEXITCODE) { throw 'Package installation failed' }
& "$root\bin\orca-im.cmd" --version
if ($LASTEXITCODE) { throw 'CLI smoke test failed' }
