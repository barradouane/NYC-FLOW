param([string]$Start='2017-01-01T01:00:00',[string]$End='2017-01-01T01:30:00',[double]$Speed=60)
$ErrorActionPreference='Stop'
$body=@{start=$Start;end=$End;speed=$Speed} | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri 'http://127.0.0.1:8000/api/simulation/start' -ContentType 'application/json' -Body $body
