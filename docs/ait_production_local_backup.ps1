# Local read-only backup. Never supply the URL as a command argument.
[CmdletBinding()]
param(
    [string]$BackupDirectory = (Join-Path ([Environment]::GetFolderPath('UserProfile')) 'AIT-Database-Backups'),
    [string]$PostgreSqlBin = 'C:\Program Files\PostgreSQL\18\bin'
)
Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$secureUrl = $null
$plainUrl = $null
$bstr = [IntPtr]::Zero
$worker = $null
$workerStarted = $false
$backupRoot = [IO.Path]::GetFullPath($BackupDirectory)
$pgBin = [IO.Path]::GetFullPath($PostgreSqlBin)
$helperPath = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..\scripts\ait_local_pg_backup.py'))
foreach ($name in @('pg_dump.exe','pg_restore.exe')) {
    if (-not (Test-Path -LiteralPath (Join-Path $pgBin $name))) { throw 'PostgreSQL backup clients are missing from the configured client directory.' }
}
$python = (Get-Command python -ErrorAction Stop).Source
$repo = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..')).TrimEnd('\')
$destination = [IO.Path]::GetFullPath($backupRoot).TrimEnd('\')
if ($destination.Equals($repo,[StringComparison]::OrdinalIgnoreCase) -or $destination.StartsWith($repo+'\',[StringComparison]::OrdinalIgnoreCase)) { throw 'Backup destination must be outside the repository.' }
$drive = New-Object IO.DriveInfo([IO.Path]::GetPathRoot($backupRoot))
if (-not $drive.IsReady -or $drive.DriveType -ne [IO.DriveType]::Fixed) { throw 'Backup destination must be on a ready local fixed drive.' }
# Check all ancestors, not just the final directory, before creating anything.
$candidate = $backupRoot
while ($candidate) {
    if (Test-Path -LiteralPath $candidate) {
        $item = Get-Item -LiteralPath $candidate -Force
        if (-not $item.PSIsContainer -or ($item.Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0) { throw 'Backup path and its ancestors must be genuine directories, not filesystem links.' }
    }
    $candidate = [IO.Path]::GetDirectoryName($candidate.TrimEnd('\'))
}
if (-not (Test-Path -LiteralPath $backupRoot)) { [void](New-Item -ItemType Directory -Path $backupRoot) }
if (((Get-Item -LiteralPath $backupRoot -Force).Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0) { throw 'Backup root must not be a filesystem link.' }
# Inspect the DACL first. Never request auditing/security privileges or change ownership.
$sid = [Security.Principal.WindowsIdentity]::GetCurrent().User
$inherit = [Security.AccessControl.InheritanceFlags]'ContainerInherit,ObjectInherit'
$allowedSids = @($sid.Value,'S-1-5-18')
function Test-BackupDacl($security) {
    $entries = @($security.GetAccessRules($true,$true,[Security.Principal.SecurityIdentifier]))
    if (-not $security.AreAccessRulesProtected -or $entries.Count -ne 2) { return $false }
    if (@($entries | ForEach-Object { $_.IdentityReference.Value } | Select-Object -Unique).Count -ne 2) { return $false }
    foreach ($entry in $entries) {
        if ($entry.IdentityReference.Value -notin $allowedSids -or $entry.AccessControlType -ne [Security.AccessControl.AccessControlType]::Allow -or $entry.FileSystemRights -ne [Security.AccessControl.FileSystemRights]::FullControl -or $entry.InheritanceFlags -ne $inherit -or $entry.PropagationFlags -ne [Security.AccessControl.PropagationFlags]::None -or $entry.IsInherited) { return $false }
    }
    return $true
}
$directory = Get-Item -LiteralPath $backupRoot -Force
$owner = $directory.GetAccessControl([Security.AccessControl.AccessControlSections]::Owner).GetOwner([Security.Principal.SecurityIdentifier])
if ($owner.Value -ne $sid.Value) { throw 'Backup directory ownership differs from the current user. No ownership change or connection attempted.' }
$verifiedAcl = $directory.GetAccessControl([Security.AccessControl.AccessControlSections]::Access)
if (Test-BackupDacl $verifiedAcl) {
    Write-Host 'Existing backup directory permissions verified; no ACL modification needed.'
} else {
    # Only Access is populated/modified on this descriptor. Owner, Group and Audit
    # are absent and are not persisted by DirectoryInfo.SetAccessControl.
    $daclOnly = New-Object Security.AccessControl.DirectorySecurity
    $daclOnly.SetAccessRuleProtection($true,$false)
    foreach ($principal in @($sid,(New-Object Security.Principal.SecurityIdentifier('S-1-5-18')))) {
        $rule = New-Object Security.AccessControl.FileSystemAccessRule($principal,[Security.AccessControl.FileSystemRights]::FullControl,$inherit,[Security.AccessControl.PropagationFlags]::None,[Security.AccessControl.AccessControlType]::Allow)
        $daclOnly.AddAccessRule($rule)
    }
    try { $directory.SetAccessControl($daclOnly) } catch { throw 'Cannot secure the backup DACL with current-user permissions. No auditing privilege, elevation or database connection requested.' }
    $verifiedAcl = $directory.GetAccessControl([Security.AccessControl.AccessControlSections]::Access)
    if (-not (Test-BackupDacl $verifiedAcl)) { throw 'Backup discretionary permissions could not be verified. No connection attempted.' }
}
Write-Host 'Verified local backup directory with protected current-user and SYSTEM access.'
try {
    Write-Host ('Backup destination: '+$backupRoot)
    Write-Host 'Paste the current Render External Database URL at the masked prompt. Do not enter it as a command.'
    $secureUrl = Read-Host 'External Database URL' -AsSecureString
    if ($secureUrl.Length -eq 0) { throw 'No URL supplied.' }
    $bstr = [Runtime.InteropServices.Marshal]::SecureStringToBSTR($secureUrl)
    $plainUrl = [Runtime.InteropServices.Marshal]::PtrToStringBSTR($bstr)
    $start = New-Object Diagnostics.ProcessStartInfo
    $start.FileName = $python
    $start.Arguments = '-u "'+$helperPath+'" "'+$backupRoot+'" "'+$pgBin+'"'
    $start.UseShellExecute = $false
    $start.RedirectStandardInput = $true
    $start.RedirectStandardOutput = $true
    $start.RedirectStandardError = $true
    $start.CreateNoWindow = $true
    $worker = New-Object Diagnostics.Process
    $worker.StartInfo = $start
    if (-not $worker.Start()) { throw 'Cannot start isolated backup worker.' }
    $workerStarted = $true
    # Drain stderr concurrently; stream only the credential-safe worker stdout.
    $errorTask = $worker.StandardError.ReadToEndAsync()
    $worker.StandardInput.WriteLine($plainUrl)
    $worker.StandardInput.Close()
    $plainUrl = $null
    [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($bstr)
    $bstr = [IntPtr]::Zero
    $secureUrl.Dispose()
    $secureUrl = $null
    try { Set-Clipboard -Value '' } catch { Write-Warning 'Clear the clipboard manually.' }
    $sawOutput = $false
    while ($null -ne ($safeLine = $worker.StandardOutput.ReadLine())) {
        $sawOutput = $true
        Write-Host $safeLine
    }
    $worker.WaitForExit()
    $privateError = $errorTask.GetAwaiter().GetResult()
    if ($worker.ExitCode -ne 0) {
        if (-not $sawOutput) {
            Write-Warning 'Worker failed before stage logging. Check the selected Python and helper availability. Raw stderr is suppressed to protect credentials.'
        }
        $privateError = $null
        throw ('Backup stopped (worker exit '+$worker.ExitCode+'). See the stage diagnostic above and backup-diagnostic-*.jsonl in '+$backupRoot+'. Do not use a .partial archive.')
    }
    $privateError = $null
    Write-Host 'Backup and archive verification completed. Preserve the .dump, .sha256 and .verification.json files securely.'
} finally {
    $plainUrl = $null
    if ($bstr -ne [IntPtr]::Zero) { [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($bstr) }
    if ($null -ne $secureUrl) { $secureUrl.Dispose() }
    try { Set-Clipboard -Value '' } catch { Write-Warning 'Clear the clipboard manually.' }
    if ($null -ne $worker) {
        if ($workerStarted -and -not $worker.HasExited) {
            $worker.StandardInput.Close()
            $worker.WaitForExit()
        }
        $worker.Dispose()
    }
}
