# Add the two GridWatch key-pair connections to ~/.snowflake/config.toml (local only, never git).
#   powershell -ExecutionPolicy Bypass -File tools\snowflake_connection.ps1
# Asks for the account identifier (ORG-ACCOUNT, shown by the last query of the bootstrap SQL).
# The private keys stay in ~/.snowflake/*.p8; only their paths go into the config.
$ErrorActionPreference = "Stop"
$home_ = Join-Path $env:USERPROFILE ".snowflake"
$cfg = Join-Path $home_ "config.toml"
$account = (Read-Host "Snowflake account identifier (ORG-ACCOUNT)").Trim()
if (-not $account) { throw "empty account identifier" }
$existing = if (Test-Path $cfg) { Get-Content $cfg -Raw } else { "" }
if ($existing -match "\[connections\.gridwatch\]") { throw "connection 'gridwatch' already exists in $cfg" }
$keyDir = $home_.Replace("\", "/")
$block = @"

[connections.gridwatch]
account = "$account"
user = "GRIDWATCH_LOADER_SVC"
authenticator = "SNOWFLAKE_JWT"
private_key_file = "$keyDir/gridwatch_loader.p8"
role = "GRIDWATCH_LOADER"
warehouse = "GRIDWATCH_WH"
database = "GRIDWATCH"
schema = "OPS"

[connections.gridwatch_ro]
account = "$account"
user = "GRIDWATCH_RO_SVC"
authenticator = "SNOWFLAKE_JWT"
private_key_file = "$keyDir/gridwatch_ro.p8"
role = "GRIDWATCH_RO"
warehouse = "GRIDWATCH_WH"
database = "GRIDWATCH"
schema = "DW"
"@
# UTF-8 without BOM: tomllib (Python) and the Snowflake CLI both reject a BOM.
[System.IO.File]::AppendAllText($cfg, $block, (New-Object System.Text.UTF8Encoding($false)))
Write-Output "Added connections 'gridwatch' and 'gridwatch_ro' to $cfg"
& snow connection test -c gridwatch
