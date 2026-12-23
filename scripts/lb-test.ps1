# Teste de distribuicao em volume: dispara N requisicoes ao balanceador e conta
# quantas cada instancia atendeu (pelo cabecalho X-Served-By).
# Uso: powershell -ExecutionPolicy Bypass -File scripts/lb-test.ps1 [-N 100] [-Url http://localhost:8080/api/health]
# (texto sem acentos de proposito: o Windows PowerShell 5.1 le .ps1 sem BOM como ANSI)
param(
    [int]$N = 100,
    [string]$Url = "http://localhost:8080/api/health"
)

$counts = @{}
$failures = 0
$sequence = @()
for ($i = 1; $i -le $N; $i++) {
    try {
        $r = Invoke-WebRequest -Uri $Url -UseBasicParsing -TimeoutSec 5
        $who = $r.Headers["X-Served-By"]
        if (-not $who) { $who = "(sem cabecalho)" }
    } catch {
        $who = "(falha)"
        $failures++
    }
    $counts[$who] = 1 + [int]$counts[$who]
    if ($i -le 12) { $sequence += $who }
}

Write-Host ""
Write-Host "Primeiras respostas: $($sequence -join ' -> ')"
Write-Host ""
Write-Host "Distribuicao de $N requisicoes em $Url"
$counts.GetEnumerator() | Sort-Object Name | ForEach-Object {
    $pct = [math]::Round(100 * $_.Value / $N, 1)
    $bar = "#" * [math]::Round($pct / 2)
    "{0,-16} {1,4}  ({2,5}%)  {3}" -f $_.Name, $_.Value, $pct, $bar
}
if ($failures -gt 0) { Write-Host "Falhas: $failures" }
