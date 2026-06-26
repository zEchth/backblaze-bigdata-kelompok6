$files = Get-ChildItem ..\dataset\processed\*.csv | Sort-Object Name

$total = $files.Count
$i = 0

foreach ($file in $files) {

    $i++

    Write-Host "[$i/$total] Import $($file.Name)"

    cmd /c "type ""$($file.FullName)"" | docker exec -i clickhouse clickhouse-client --database backblaze --query=""INSERT INTO smart_metrics FORMAT CSVWithNames"""

    if ($LASTEXITCODE -ne 0) {
        Write-Host "ERROR pada $($file.Name)"
        break
    }
}

Write-Host ""
Write-Host "SEMUA FILE BERHASIL DIIMPORT"