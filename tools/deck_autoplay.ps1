# Make every embedded video in a deck play automatically when its slide appears (local PowerPoint).
# Needed for the demo slides: PowerPoint's Record and "Create a Video" then include the whole clip
# without a click. Verified on Nov 29: an exported test video lasted exactly the slides' time
# plus both clips.
#   powershell -NoProfile -ExecutionPolicy Bypass -File tools\deck_autoplay.ps1 docs\checkin\final\GridWatch_Final.pptx
param([Parameter(Mandatory = $true)][string]$Deck)
$ErrorActionPreference = "Stop"
$Deck = (Resolve-Path $Deck).Path
$app = New-Object -ComObject PowerPoint.Application
$pres = $app.Presentations.Open($Deck, $false, $false, $false)
try {
    $n = 0
    foreach ($s in $pres.Slides) {
        foreach ($sh in $s.Shapes) {
            if ($sh.Type -eq 16) {  # msoMedia
                $sh.AnimationSettings.PlaySettings.PlayOnEntry = -1
                $sh.AnimationSettings.PlaySettings.HideWhileNotPlaying = 0
                $n++
                Write-Output "slide $($s.SlideIndex): the video plays when the slide appears"
            }
        }
    }
    if ($n) { $pres.Save() } else { Write-Output "no embedded videos" }
} finally {
    $pres.Close()
    $app.Quit()
}
