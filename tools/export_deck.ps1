# Export a .pptx to PDF and per-slide PNGs with the local PowerPoint (Windows only).
# Usage: powershell -File tools/export_deck.ps1 <deck.pptx> <png_dir> [-NoPdf]
# PNGs include hidden slides; the PDF (SaveAs) leaves them out.
param([string]$Deck, [string]$PngDir, [switch]$NoPdf)
$Deck = (Resolve-Path $Deck).Path
New-Item -ItemType Directory -Force $PngDir | Out-Null
$PngDir = (Resolve-Path $PngDir).Path
Get-ChildItem $PngDir -Filter *.png | Remove-Item -Force
$app = New-Object -ComObject PowerPoint.Application
$pres = $app.Presentations.Open($Deck, $true, $false, $false)
$pdf = "(skipped)"
if (-not $NoPdf) {
    $pdf = [System.IO.Path]::ChangeExtension($Deck, ".pdf")
    $pres.SaveAs($pdf, 32)  # 32 = ppSaveAsPDF
}
$i = 1
foreach ($s in $pres.Slides) { $s.Export("$PngDir\slide$i.png", "PNG", 1600, 900); $i++ }
$pres.Close()
$app.Quit()
Write-Output "pdf: $pdf"
Write-Output "png: $PngDir ($($i - 1) slides)"
