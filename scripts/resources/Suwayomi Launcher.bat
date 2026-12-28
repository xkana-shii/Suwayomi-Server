@echo off
setlocal EnableExtensions

set "LAUNCHER_REPO=xkana-shii/Suwayomi-Launcher"
set "SERVER_REPO=xkana-shii/Suwayomi-Server-preview"
set "LAUNCHER_JAR=Suwayomi-Launcher.jar"
set "SERVER_DIR=bin"
set "SERVER_JAR=%SERVER_DIR%\Suwayomi-Server.jar"

cd /d "%~dp0" || exit /b 1

if not exist "jre\bin\javaw.exe" (
  echo ERROR: JRE not found at jre\bin\javaw.exe
  exit /b 1
)

REM --- Update the launcher and the server jar from their latest GitHub releases. ---
REM A failed check never blocks the start; the jars that are already here are used.
call :update
if "%errorlevel%"=="3" (
  echo The launcher is already running, so it cannot be updated. Close it and start it again.
  pause
  exit /b 1
)

REM --- Ensure bin\Suwayomi-Server.jar exists, using a versioned jar if necessary ---
if not exist "%SERVER_JAR%" (
  for %%f in ("%SERVER_DIR%\Suwayomi-Server-*.jar") do (
    if /I not "%%~nxf"=="Suwayomi-Server.jar" (
      copy "%%f" "%SERVER_JAR%" >nul
      del /q "%SERVER_DIR%\Suwayomi-Server-*.jar"
      goto :found_server_jar
    )
  )
  echo ERROR: Could not find %SERVER_JAR% or any versioned Suwayomi-Server-*.jar in %SERVER_DIR%
  exit /b 1
)
:found_server_jar

start "" "jre\bin\javaw.exe" --add-exports=java.desktop/sun.awt=ALL-UNNAMED -jar "%LAUNCHER_JAR%" %*
exit /b 0

:update
powershell -NoProfile -ExecutionPolicy Bypass -Command "$s=[IO.File]::ReadAllText('%~f0'); iex $s.Substring($s.LastIndexOf('#PS'+'BEGIN'))"
exit /b %errorlevel%

#PSBEGIN - everything below is PowerShell, run by the :update label above and never by cmd
$ErrorActionPreference = 'Stop'
$LauncherRepo = $env:LAUNCHER_REPO
$ServerRepo = $env:SERVER_REPO
$LauncherJar = Join-Path (Get-Location) $env:LAUNCHER_JAR
$ServerJar = Join-Path (Get-Location) $env:SERVER_JAR
$ProgressPreference = 'SilentlyContinue' # the progress bar makes Invoke-WebRequest many times slower
[Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12
$headers = @{ 'User-Agent' = 'Suwayomi-Launcher-Updater' }
Add-Type -AssemblyName System.IO.Compression.FileSystem

function Read-JarManifest([string]$Path) {
    $zip = [System.IO.Compression.ZipFile]::OpenRead($Path)
    try {
        $entry = $zip.GetEntry('META-INF/MANIFEST.MF')
        if (-not $entry) { return '' }
        $reader = New-Object System.IO.StreamReader($entry.Open())
        try { return $reader.ReadToEnd() } finally { $reader.Dispose() }
    } finally { $zip.Dispose() }
}

function Get-ManifestValue([string]$Manifest, [string]$Key) {
    $match = [regex]::Match($Manifest, '(?m)^' + [regex]::Escape($Key) + ':\s*(.+?)\s*$')
    if ($match.Success) { return $match.Groups[1].Value.Trim() }
    return ''
}

function Test-Locked([string]$Path) {
    try {
        $stream = [System.IO.File]::Open($Path, 'Open', 'ReadWrite', 'None')
        $stream.Dispose()
        return $false
    } catch { return $true }
}

# Returns 'current', 'updated', 'locked' or 'failed'.
function Update-Jar([string]$Name, [string]$Repo, [string]$Path, [string]$VersionKey, [string]$AssetPattern, [string]$Title, [bool]$KeepPrevious) {
    $temp = "$Path.download"
    try {
        $folder = Split-Path -Parent $Path
        if (-not (Test-Path -LiteralPath $folder)) { New-Item -ItemType Directory -Path $folder | Out-Null }
        if (Test-Path -LiteralPath $temp) { Remove-Item -LiteralPath $temp -Force }
        $release = Invoke-RestMethod -Uri "https://api.github.com/repos/$Repo/releases/latest" -Headers $headers -TimeoutSec 30
        $latest = [string]$release.tag_name
        $local = ''
        if (Test-Path -LiteralPath $Path) { $local = Get-ManifestValue (Read-JarManifest $Path) $VersionKey }
        if ($local -and $local -eq $latest) {
            Write-Host "$Name is up to date ($local)."
            return 'current'
        }

        $asset = $release.assets | Where-Object { $_.name -match $AssetPattern } | Select-Object -First 1
        if (-not $asset) { throw "the latest release $latest has no jar for $Name" }
        if ((Test-Path -LiteralPath $Path) -and (Test-Locked $Path)) {
            Write-Warning "$Name $latest is available but $Path is in use. Close it to update."
            return 'locked'
        }

        Write-Host "Updating $Name from '$local' to $latest ($([math]::Round($asset.size / 1MB, 1)) MB)..."
        Invoke-WebRequest -Uri $asset.browser_download_url -Headers $headers -OutFile $temp -UseBasicParsing -TimeoutSec 600
        if ((Get-Item -LiteralPath $temp).Length -ne [int64]$asset.size) {
            throw "the download is $((Get-Item -LiteralPath $temp).Length) bytes, the release says $($asset.size)"
        }
        $manifest = Read-JarManifest $temp
        if ((Get-ManifestValue $manifest 'Implementation-Title') -ne $Title -or -not (Get-ManifestValue $manifest 'Main-Class')) {
            throw 'the download is not the expected jar'
        }

        if ($KeepPrevious -and (Test-Path -LiteralPath $Path)) {
            Copy-Item -LiteralPath $Path -Destination ([IO.Path]::ChangeExtension($Path, '.previous.jar')) -Force
        }
        Move-Item -LiteralPath $temp -Destination $Path -Force
        Write-Host "$Name is now $latest."
        return 'updated'
    } catch {
        Write-Warning "$Name was not updated: $($_.Exception.Message)"
        return 'failed'
    } finally {
        if (Test-Path -LiteralPath $temp) { Remove-Item -LiteralPath $temp -Force -ErrorAction SilentlyContinue }
    }
}

$launcher = Update-Jar 'The launcher' $LauncherRepo $LauncherJar 'Implementation-Version' '^Suwayomi-Launcher.*\.jar$' 'Suwayomi-Launcher' $false
$server = Update-Jar 'The server' $ServerRepo $ServerJar 'Specification-Version' '^Suwayomi-Server-.*\.jar$' 'Suwayomi-Server' $true

if ($launcher -eq 'locked') { exit 3 }
exit 0
