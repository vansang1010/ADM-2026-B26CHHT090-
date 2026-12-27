param(
    [Parameter(Mandatory = $true)][string]$Command,
    [Parameter(Mandatory = $true)][string]$FileName
)

$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$output = Join-Path $root "reports\lab2\$FileName"
if ([IO.Path]::GetFileName($FileName) -ne $FileName -or -not $FileName.EndsWith('.png')) {
    throw 'FileName must be a simple .png name'
}

Add-Type -AssemblyName System.Drawing
Add-Type -TypeDefinition @'
using System;
using System.Runtime.InteropServices;
public class Lab2Window {
    [StructLayout(LayoutKind.Sequential)] public struct Rect { public int Left, Top, Right, Bottom; }
    [DllImport("user32.dll")] public static extern bool GetWindowRect(IntPtr h, out Rect r);
    [DllImport("user32.dll")] public static extern bool MoveWindow(IntPtr h, int x, int y, int w, int height, bool repaint);
    [DllImport("user32.dll")] public static extern bool SetForegroundWindow(IntPtr h);
}
'@
$tempScript = 'X:\reports\lab2\capture_command.ps1'
@("Set-Location X:\", "Write-Host 'Executed command: $Command'", $Command) |
    Set-Content -Path $tempScript -Encoding UTF8
$proc = Start-Process powershell.exe -ArgumentList @('-NoExit', '-ExecutionPolicy', 'Bypass', '-File', $tempScript) -PassThru -WindowStyle Normal
try {
    Start-Sleep -Seconds 3
    $proc.Refresh()
    if ($proc.MainWindowHandle -eq 0) { throw 'No visible terminal window' }
    [Lab2Window]::MoveWindow($proc.MainWindowHandle, 40, 40, 1100, 730, $true) | Out-Null
    [Lab2Window]::SetForegroundWindow($proc.MainWindowHandle) | Out-Null
    Start-Sleep -Seconds 2
    $rect = New-Object Lab2Window+Rect
    [Lab2Window]::GetWindowRect($proc.MainWindowHandle, [ref]$rect) | Out-Null
    $bitmap = New-Object System.Drawing.Bitmap(($rect.Right - $rect.Left), ($rect.Bottom - $rect.Top))
    $graphics = [System.Drawing.Graphics]::FromImage($bitmap)
    try {
        $graphics.CopyFromScreen($rect.Left, $rect.Top, 0, 0, $bitmap.Size)
        $bitmap.Save($output, [System.Drawing.Imaging.ImageFormat]::Png)
    } finally {
        $graphics.Dispose()
        $bitmap.Dispose()
    }
    Write-Output "Captured $output"
} finally {
    if (-not $proc.HasExited) { Stop-Process -Id $proc.Id }
    Remove-Item -LiteralPath $tempScript -ErrorAction SilentlyContinue
}
