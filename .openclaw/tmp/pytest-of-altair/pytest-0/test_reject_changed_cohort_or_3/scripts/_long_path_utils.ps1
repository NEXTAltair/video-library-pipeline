
New-PSDrive -Name X -PSProvider FileSystem -Root $env:BUNDLE_ROOT | Out-Null
function Convert-ToLongPathLiteral([string]$Path) {
  if ($Path -match '^X:[\\/]') { return $env:BUNDLE_ROOT + '/' + $Path.Substring(3).Replace('\','/') }
  return $Path
}
function Test-PathFileLong([string]$Path) { [IO.File]::Exists((Convert-ToLongPathLiteral $Path)) }
function Test-PathDirLong([string]$Path) { [IO.Directory]::Exists((Convert-ToLongPathLiteral $Path)) }
function Test-PathAnyLong([string]$Path) { (Test-PathFileLong $Path) -or (Test-PathDirLong $Path) }
function Ensure-DirectoryLong([string]$Path) { [void][IO.Directory]::CreateDirectory((Convert-ToLongPathLiteral $Path)) }
function Move-FileLong([string]$Src,[string]$Dst,[bool]$Overwrite) {
  $script:counter++
  if ($env:BUNDLE_FAIL -and $script:counter -eq [int]$env:BUNDLE_FAIL) { throw 'injected_move_failure' }
  if ($env:BUNDLE_ROLLBACK_FAIL -and $script:counter -gt [int]$env:BUNDLE_FAIL) { throw 'injected_rollback_failure' }
  [IO.File]::Move((Convert-ToLongPathLiteral $Src),(Convert-ToLongPathLiteral $Dst),$false)
  if ($env:BUNDLE_LATE_SOURCE -and $Src.EndsWith('.mp4')) {
    [IO.File]::WriteAllText((Convert-ToLongPathLiteral ($Src + '.program.txt')), 'late metadata')
  }
  if ($env:BUNDLE_LATE_DESTINATION -and $Src.EndsWith('.mp4')) {
    [IO.File]::WriteAllText((Convert-ToLongPathLiteral ($Dst + '.program.txt')), 'late metadata')
  }
}
