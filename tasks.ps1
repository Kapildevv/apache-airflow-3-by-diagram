<#
The same verbs on every OS (macOS and Linux: ./tasks.sh <verb>).
If PowerShell says running scripts is disabled, see docs/troubleshooting.md.

  .\tasks.ps1 up            start Airflow (the first run creates .env and data\)
  .\tasks.ps1 down          stop it; your runs and the warehouse are kept
  .\tasks.ps1 reset         stop it and delete everything it made, to start again
  .\tasks.ps1 ps            list the containers and their health
  .\tasks.ps1 logs [svc]    follow the logs (all services, or one: airflow-worker)
  .\tasks.ps1 airflow ...   run an airflow command, e.g. .\tasks.ps1 airflow dags list
  .\tasks.ps1 data          make the bakery data again (data\)
  .\tasks.ps1 test          run the tests in tests\ (needs `up` first)
  .\tasks.ps1 lint          check the code with ruff, including Airflow's AIR rules
#>
param(
    [Parameter(Position = 0)][string]$Verb = 'help',
    [Parameter(ValueFromRemainingArguments = $true)][string[]]$Rest = @()
)
# Docker writes progress to stderr; check exit codes instead of stopping on it.
$ErrorActionPreference = 'Continue'
Set-Location -LiteralPath $PSScriptRoot
$EnvFile = Join-Path $PSScriptRoot '.env'

function Invoke-Native {
    & $args[0] $args[1..($args.Count - 1)]
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}

function Read-EnvLines {
    # Splitting on LF and trimming CR reads a file saved with either line ending.
    $text = [System.IO.File]::ReadAllText($EnvFile)
    return @($text -split "`n" | ForEach-Object { $_.TrimEnd("`r") })
}

function Write-EnvLines($lines) {
    # UTF-8 without a byte-order mark, LF line endings: what Docker Compose expects.
    $text = (($lines | Where-Object { $_ -ne $null }) -join "`n").TrimEnd("`n") + "`n"
    [System.IO.File]::WriteAllText($EnvFile, $text, (New-Object System.Text.UTF8Encoding $false))
}

function Get-EnvValue($key) {
    foreach ($line in Read-EnvLines) {
        if ($line.StartsWith("$key=")) { return $line.Substring($key.Length + 1) }
    }
    return ''
}

function Set-EnvValueIfEmpty($key, $value) {
    if ((Get-EnvValue $key) -ne '') { return }
    $lines = @(Read-EnvLines)
    $found = $false
    for ($i = 0; $i -lt $lines.Count; $i++) {
        if ($lines[$i].StartsWith("$key=")) { $lines[$i] = "$key=$value"; $found = $true }
    }
    if (-not $found) { $lines += "$key=$value" }
    Write-EnvLines $lines
}

function New-RandomBytes($count) {
    $bytes = New-Object byte[] $count
    [System.Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($bytes)
    return $bytes
}

function New-RandomText {
    # 24 random letters and digits
    $raw = [Convert]::ToBase64String((New-RandomBytes 48)) -replace '[^A-Za-z0-9]', ''
    return $raw.Substring(0, 24)
}

function Initialize-Env {
    if (-not (Test-Path -LiteralPath $EnvFile)) {
        Write-EnvLines (Get-Content -LiteralPath (Join-Path $PSScriptRoot '.env.example'))
        Write-Host 'Created .env with new random secrets.'
    }
    # A Fernet key is 32 random bytes in URL-safe base64.
    $fernet = [Convert]::ToBase64String((New-RandomBytes 32)).Replace('+', '-').Replace('/', '_')
    Set-EnvValueIfEmpty 'FERNET_KEY' $fernet
    Set-EnvValueIfEmpty 'AIRFLOW__API_AUTH__JWT_SECRET' (New-RandomText)
    Set-EnvValueIfEmpty 'WAREHOUSE_PASSWORD' (New-RandomText)
}

function Invoke-MakeData {
    Invoke-Native docker compose run --rm --no-deps airflow-cli `
        python /opt/oatmeadow/scripts/make_data.py --out /opt/oatmeadow/data
}

$DevTools = 'cd /opt/oatmeadow && pip install --quiet --disable-pip-version-check --group dev'

switch ($Verb) {
    'up' {
        Initialize-Env
        foreach ($dir in 'dags', 'logs', 'plugins', 'config', 'data') {
            New-Item -ItemType Directory -Force -Path $dir | Out-Null
        }
        if (-not (Test-Path -LiteralPath 'data\incoming')) { Invoke-MakeData }
        Invoke-Native docker compose up -d --wait --wait-timeout 600
        Write-Host "Airflow is running: http://localhost:$(Get-EnvValue 'AIRFLOW_PORT')"
        Write-Host 'Log in as airflow / airflow (the compose defaults: fine on a laptop, never on a server).'
    }
    'down' { Invoke-Native docker compose down }
    'reset' {
        Invoke-Native docker compose down --volumes --remove-orphans
        foreach ($dir in 'logs', 'data') {
            if (Test-Path -LiteralPath $dir) { Remove-Item -Recurse -Force -LiteralPath $dir }
        }
        Write-Host 'Removed the containers, both databases, logs\ and data\. .env is kept.'
    }
    'ps' { Invoke-Native docker compose ps }
    'logs' { Invoke-Native docker compose logs --follow --tail 100 @Rest }
    'airflow' { Invoke-Native docker compose exec airflow-scheduler airflow @Rest }
    'data' { Initialize-Env; Invoke-MakeData }
    'test' { Invoke-Native docker compose run --rm airflow-cli bash -c "$DevTools && python -m pytest $Rest" }
    'lint' { Invoke-Native docker compose run --rm --no-deps airflow-cli bash -c "$DevTools && ruff check $Rest" }
    default { Get-Content -LiteralPath $PSCommandPath -TotalCount 14 | Select-Object -Skip 1 }
}
