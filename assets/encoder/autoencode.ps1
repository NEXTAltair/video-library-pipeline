# _EDCBX_HIDE_
#Requires -Version 7.0
<#
.SYNOPSIS
EDCB録画後処理スクリプト (HandBrakeによるエンコード)

.DESCRIPTION
EDCBの録画完了後に呼び出され、指定されたTSファイルをHandBrakeCLIでエンコードします。
エンコード設定は HandBrake GUI に保存されたプリセットを使用します。
ログは指定されたLogディレクトリに出力されます。
EDCBからは環境変数経由でファイルパス($env:FilePath)を受け取ります。
#>

param(
    # CLIからのテスト実行用に、引数でファイルパスを受け取る
    [Parameter(Mandatory=$false, Position=0)] # Mandatory=$false にしてEDCB実行時にもエラーにならないように
    [string]$CliInputPath
)

# --- 設定 --- Start ---

# HandBrakeCLI.exe のフルパス
$handbrakeCliPath = "C:\TVRec\EDCB\HandBrakeCLI.exe"

# エンコード済みファイルの出力先ディレクトリ
$outputDir = "B:\未視聴"

# ログファイルの出力先ディレクトリ
$logDir = "C:\TVRec\EDCB\autoencode\Log"

# HandBrake GUI に保存されたプリセット名
# 映画・ドラマ・アニメ・特撮だけを高画質、それ以外を 720p にする
$highQualityPresetName = "MovieDramaAnime"
$defaultPresetName = "News720"

# エラーファイルを移動するディレクトリ
$errorDir = "J:\TVFile\EncodeError"

# 字幕抽出と文字起こし (encoder.config.json が無ければ何もしない)
$transcribeEnabled = $false
$pythonPath = "python"
$ffmpegPath = "ffmpeg"
$ffprobePath = "ffprobe"
$haasExePath = ""
$haasModelPath = ""
$haasThreads = 16
$transcribeScriptPath = Join-Path $PSScriptRoot "transcribe_batch.py"

# video_pipeline_deploy_encoder が生成する encoder.config.json で上書きする。
# 読めなくても上の値のままエンコードは従来どおり進める。
$encoderConfigPath = Join-Path $PSScriptRoot "encoder.config.json"
$encoderConfigError = $null
if (Test-Path -LiteralPath $encoderConfigPath -PathType Leaf) {
    try {
        $encoderConfig = Get-Content -LiteralPath $encoderConfigPath -Raw -Encoding utf8 -ErrorAction Stop | ConvertFrom-Json -ErrorAction Stop
        if ($encoderConfig.handbrake_cli) { $handbrakeCliPath = [string]$encoderConfig.handbrake_cli }
        if ($encoderConfig.output_dir) { $outputDir = [string]$encoderConfig.output_dir }
        if ($encoderConfig.log_dir) { $logDir = [string]$encoderConfig.log_dir }
        if ($encoderConfig.error_dir) { $errorDir = [string]$encoderConfig.error_dir }
        if ($encoderConfig.high_quality_preset) { $highQualityPresetName = [string]$encoderConfig.high_quality_preset }
        if ($encoderConfig.default_preset) { $defaultPresetName = [string]$encoderConfig.default_preset }
        if ($encoderConfig.python) { $pythonPath = [string]$encoderConfig.python }
        if ($encoderConfig.ffmpeg) { $ffmpegPath = [string]$encoderConfig.ffmpeg }
        if ($encoderConfig.ffprobe) { $ffprobePath = [string]$encoderConfig.ffprobe }
        if ($encoderConfig.haas_exe) { $haasExePath = [string]$encoderConfig.haas_exe }
        if ($encoderConfig.haas_model) { $haasModelPath = [string]$encoderConfig.haas_model }
        if ($encoderConfig.haas_threads) { $haasThreads = [int]$encoderConfig.haas_threads }
        $transcribeEnabled = ($encoderConfig.transcribe_enabled -eq $true)
    } catch {
        $encoderConfigError = $_.Exception.Message
    }
}

# --- 設定 --- End ----

# --- メイン処理 --- Start ---

# 文字コードをUTF-8に設定 (スクリプトとログ出力のため)
$OutputEncoding = [System.Text.Encoding]::UTF8
[System.Console]::OutputEncoding = [System.Text.Encoding]::UTF8

# ログファイルパスの生成
$timestamp = Get-Date -Format "yyyy-MM-dd_HH-mm-ss.ff"
$logFileName = "encode_$timestamp.log"
$logFilePath = Join-Path -Path $logDir -ChildPath $logFileName

# ログディレクトリ作成
if (-not (Test-Path -Path $logDir -PathType Container)) {
    try {
        New-Item -Path $logDir -ItemType Directory -ErrorAction Stop | Out-Null
    } catch {
        Write-Error "ログディレクトリの作成に失敗しました: $logDir $($_.Exception.Message)"
        exit 1 # ディレクトリ作成失敗は致命的
    }
}

# ログ出力関数
function Write-Log {
    param(
        [Parameter(Mandatory=$true)]
        [string]$Message
    )
    $logTimestamp = Get-Date -Format "yyyy/MM/dd HH:mm:ss"
    "$logTimestamp $Message" | Out-File -FilePath $logFilePath -Append -Encoding utf8
}

# --- 関数定義: エラーフォルダへの移動 ---
function Move-ToErrorFolder {
    param(
        [Parameter(Mandatory=$true)]
        [string]$SourcePath
    )
    # エラーディレクトリ作成 (存在しない場合)
    if (-not (Test-Path -LiteralPath $script:errorDir -PathType Container)) { # スクリプトスコープの変数を参照
        try {
            New-Item -Path $script:errorDir -ItemType Directory -ErrorAction Stop | Out-Null
            Write-Log "エラーファイル移動先ディレクトリを作成しました: $script:errorDir"
        } catch {
            Write-Log "エラー: エラーファイル移動先ディレクトリの作成に失敗しました: $script:errorDir $($_.Exception.Message)"
            # ディレクトリ作成失敗時は移動を試みない
            return
        }
    }
    
    $destinationPath = Join-Path -Path $script:errorDir -ChildPath ([System.IO.Path]::GetFileName($SourcePath))
    Write-Log "元のファイルをエラーフォルダへ移動します: $destinationPath"
    try {
        Move-Item -LiteralPath $SourcePath -Destination $destinationPath -Force -ErrorAction Stop
        Write-Log "元のファイルをエラーフォルダへ移動しました。"
    } catch {
        Write-Log "エラー: 元ファイルの移動に失敗しました: $($_.Exception.Message)"
    }
}

# --- 関数定義: EPG ジャンルから HandBrake プリセットを選択 ---
function Get-EncodePreset {
    param(
        [Parameter(Mandatory=$true)]
        [string]$InputPath
    )

    # EDCB は録画開始時に同名の .program.txt へ EPG 情報を保存する。
    # 番組情報が取得できない場合は、容量を優先して News720 を使う。
    $programInfoPath = "$InputPath.program.txt"
    if (-not (Test-Path -LiteralPath $programInfoPath -PathType Leaf)) {
        return @{ PresetName = $script:defaultPresetName; Genre = "(番組情報なし)"; Reason = "既定" }
    }

    try {
        $programInfo = Get-Content -LiteralPath $programInfoPath -Raw -Encoding utf8 -ErrorAction Stop
    } catch {
        return @{ PresetName = $script:defaultPresetName; Genre = "(番組情報の読込失敗)"; Reason = "既定" }
    }

    # .program.txt の「ジャンル :」欄を取り出す。複数ジャンルがある場合も全て判定する。
    $genreMatch = [regex]::Match($programInfo, '(?ms)^ジャンル\s*:\s*\r?\n(?<genres>.*?)(?:\r?\n\s*\r?\n|\z)')
    $genre = if ($genreMatch.Success) { $genreMatch.Groups['genres'].Value.Trim() } else { "(ジャンル未設定)" }

    # 大分類の「映画」「ドラマ」「アニメ／特撮」を高画質対象にする。
    # 一部の放送局が「映画 - アニメ」と分類するケースも映画として高画質になる。
    if ($genre -match '(?m)^(映画|ドラマ|アニメ[・／/]特撮)\s*[-－]') {
        return @{ PresetName = $script:highQualityPresetName; Genre = $genre; Reason = "高画質対象ジャンル" }
    }

    return @{ PresetName = $script:defaultPresetName; Genre = $genre; Reason = "既定" }
}


# Immutable preservation: create-only, byte-verified files; never overwrite evidence.
# The archive is independent of subsequent library moves. Adjacent files travel with MP4.
function Get-EvidenceHash {
    param([byte[]]$Bytes)
    $sha = [Security.Cryptography.SHA256]::Create()
    try { return [BitConverter]::ToString($sha.ComputeHash($Bytes)).Replace('-', '').ToLowerInvariant() }
    finally { $sha.Dispose() }
}

function Write-EvidenceBytes {
    param([string]$Path, [byte[]]$Bytes)
    if ([System.IO.File]::Exists($Path)) {
        $existing = [System.IO.File]::ReadAllBytes($Path)
        if ((Get-EvidenceHash $existing) -ne
            (Get-EvidenceHash $Bytes)) {
            throw "Evidence collision: $Path"
        }
        return
    }
    $stream = [System.IO.File]::Open($Path, [IO.FileMode]::CreateNew, [IO.FileAccess]::Write, [IO.FileShare]::None)
    try { $stream.Write($Bytes, 0, $Bytes.Length); $stream.Flush($true) }
    finally { $stream.Dispose() }
    $verified = [System.IO.File]::ReadAllBytes($Path)
    if ((Get-EvidenceHash $verified) -ne
        (Get-EvidenceHash $Bytes)) {
        throw "Evidence verification failed: $Path"
    }
}

function Save-RecordingEvidence {
    param([string]$Source, [string]$Output, [string]$Preset)
    $programPath = "$Source.program.txt"
    # Any failure here is only logged as a warning by the caller; TS deletion and the
    # error-folder handling stay exactly as before. The original program.txt remains next to the TS.
    $programBytes = [System.IO.File]::ReadAllBytes($programPath)
    if ($programBytes.Length -eq 0) { throw "Empty program.txt: $programPath" }
    $sourceInfo = Get-Item -LiteralPath $Source -ErrorAction Stop
    $outputInfo = Get-Item -LiteralPath $Output -ErrorAction Stop
    $programHash = (Get-EvidenceHash $programBytes)
    $record = [ordered]@{
        schema_version = 1
        source_path = $sourceInfo.FullName
        ts_filename_stem = [IO.Path]::GetFileNameWithoutExtension($Source)
        source_size_bytes = $sourceInfo.Length
        source_mtime_utc = $sourceInfo.LastWriteTimeUtc.ToString('o')
        output_path_at_encode = $outputInfo.FullName
        output_size_bytes = $outputInfo.Length
        output_mtime_utc = $outputInfo.LastWriteTimeUtc.ToString('o')
        program_txt_source_path = $programPath
        program_txt_sha256 = $programHash
        preset_name = $Preset
    }
    $manifestBytes = [Text.UTF8Encoding]::new($false).GetBytes(($record | ConvertTo-Json -Depth 6))
    $evidenceId = (Get-EvidenceHash $manifestBytes)
    $archiveDir = Join-Path (Join-Path $script:logDir 'SidecarArchive') $evidenceId
    [IO.Directory]::CreateDirectory($archiveDir) | Out-Null
    Write-EvidenceBytes -Path (Join-Path $archiveDir 'program.txt') -Bytes $programBytes
    Write-EvidenceBytes -Path (Join-Path $archiveDir 'recording.json') -Bytes $manifestBytes
    Write-EvidenceBytes -Path "$Output.program.txt" -Bytes $programBytes
    Write-EvidenceBytes -Path "$Output.recording.json" -Bytes $manifestBytes
    Write-Log "Recording evidence verified: $evidenceId ($archiveDir)"
}

# --- 関数定義: 子プロセスを実行して出力をログへ取り込む (字幕・文字起こし用) ---
# 失敗しても例外は呼び出し側で握りつぶし、エンコード結果の終了コードには混ぜない。
function Invoke-LoggedTool {
    param([string]$Tag, [string]$FilePath, [string[]]$ArgumentList)
    Write-Log "[$Tag] 開始: `"$FilePath`" $($ArgumentList -join ' ')"
    $output = & $FilePath @ArgumentList 2>&1
    $code = $LASTEXITCODE
    foreach ($line in @($output)) {
        if (-not [string]::IsNullOrWhiteSpace([string]$line)) { Write-Log "[$Tag] $line" }
    }
    Write-Log "[$Tag] 終了コード: $code"
    return $code
}

# --- 関数定義: TS から放送字幕 (ARIB) を取り出す。TS 削除前に呼ぶ ---
function Invoke-CaptionExtract {
    param([string]$Source, [string]$Output)
    if (-not $script:transcribeEnabled) { return }
    try {
        $null = Invoke-LoggedTool -Tag 'caption' -FilePath $script:pythonPath -ArgumentList @(
            $script:transcribeScriptPath, 'caption', $Source, '--video', $Output,
            '--ffmpeg', $script:ffmpegPath, '--ffprobe', $script:ffprobePath)
    } catch {
        Write-Log "[caption] 警告: 字幕の取り出しに失敗しました (エンコード結果は変えません): $($_.Exception.Message)"
    }
}

# --- 関数定義: エンコード済み mp4 を Haas で文字起こしする。TS 削除後に呼ぶ ---
function Invoke-HaasStt {
    param([string]$Output)
    if (-not $script:transcribeEnabled) { return }
    try {
        if (-not (Test-Path -LiteralPath $script:haasExePath -PathType Leaf) -or -not (Test-Path -LiteralPath $script:haasModelPath -PathType Leaf)) {
            Write-Log "[haas] 警告: haas-gguf またはモデルが見つかりません: $($script:haasExePath) / $($script:haasModelPath)"
            return
        }
        $null = Invoke-LoggedTool -Tag 'haas' -FilePath $script:pythonPath -ArgumentList @(
            $script:transcribeScriptPath, 'stt', $Output,
            '--haas', $script:haasExePath, '--model', $script:haasModelPath,
            '--threads', [string]$script:haasThreads,
            '--ffmpeg', $script:ffmpegPath, '--ffprobe', $script:ffprobePath)
    } catch {
        Write-Log "[haas] 警告: 文字起こしに失敗しました (エンコード結果は変えません): $($_.Exception.Message)"
    }
}

Write-Log "==== バッチファイル開始 ===="
if ($encoderConfigError) {
    Write-Log "警告: encoder.config.json を読めなかったため既定値で続けます: $encoderConfigError"
}

# 入力ファイルの取得
$inputFile = $null
if (-not [string]::IsNullOrEmpty($CliInputPath)) {
    # CLIから引数が渡された場合 (テスト実行)
    $inputFile = $CliInputPath
    Write-Log "入力ファイル (CLI引数): $inputFile"
} else {
    # EDCBからの実行の場合 (環境変数)
    $inputFile = $env:FilePath
    if ([string]::IsNullOrEmpty($inputFile)) {
        Write-Log "エラー: 入力ファイルパスが環境変数から取得できませんでした。"
        exit 1
    }
    Write-Log "入力ファイル (環境変数): $inputFile"
}

# 録画タグのログ出力 現時点ではログに記録するだけ
if (-not [string]::IsNullOrEmpty($env:BatFileTag)) {
    Write-Log "録画タグ (BatFileTag): $($env:BatFileTag)"
} else {
    Write-Log "録画タグ (BatFileTag): (設定なし)"
}

# 入力ファイルの存在確認 (念のため)
if (-not (Test-Path -LiteralPath $inputFile -PathType Leaf)) {
    Write-Log "エラー: 指定された入力ファイルが存在しません: $inputFile"
    exit 1
}

# HandBrakeCLIの存在確認
if (-not (Test-Path -Path $handbrakeCliPath -PathType Leaf)) {
    Write-Log "エラー: HandBrakeCLIが見つかりません: $handbrakeCliPath"
    exit 1
}

# 出力ディレクトリ作成 (存在しない場合)
if (-not (Test-Path -Path $outputDir -PathType Container)) {
    try {
        New-Item -Path $outputDir -ItemType Directory -ErrorAction Stop | Out-Null
        Write-Log "出力ディレクトリを作成しました: $outputDir"
    } catch {
        Write-Log "エラー: 出力ディレクトリの作成に失敗しました: $outputDir $($_.Exception.Message)"
        exit 1
    }
}

# 出力ファイル名の生成
$inputBaseName = [System.IO.Path]::GetFileNameWithoutExtension($inputFile)
$outputFileName = "$inputBaseName.mp4"
$outputFilePath = Join-Path -Path $outputDir -ChildPath $outputFileName

Write-Log "出力ファイル: $outputFilePath"

# EPG ジャンルに応じた HandBrake GUI プリセットを選択
$preset = Get-EncodePreset -InputPath $inputFile
$presetName = $preset.PresetName
Write-Log "ジャンル: $($preset.Genre)"
Write-Log "選択プリセット: $presetName ($($preset.Reason))"

# HandBrakeCLIの引数リストを作成
$arguments = @(
    "-i", "`"$inputFile`"",
    "-o", "`"$outputFilePath`"",
    "--preset-import-gui",
    "--preset", "`"$presetName`""
)

Write-Log "エンコード開始: $(Get-Date -Format 'yyyy/MM/dd HH:mm:ss')"
Write-Log "コマンド: `"$handbrakeCliPath`" $($arguments -join ' ')"

# HandBrakeCLIの実行とログリダイレクト
$processInfo = New-Object System.Diagnostics.ProcessStartInfo
$processInfo.FileName = $handbrakeCliPath
$processInfo.Arguments = $arguments -join ' '
$processInfo.RedirectStandardOutput = $true
$processInfo.RedirectStandardError = $true
$processInfo.UseShellExecute = $false
$processInfo.CreateNoWindow = $true # コンソールウィンドウを表示しない
$processInfo.StandardOutputEncoding = [System.Text.Encoding]::UTF8
$processInfo.StandardErrorEncoding = [System.Text.Encoding]::UTF8

$process = New-Object System.Diagnostics.Process
$process.StartInfo = $processInfo

# 標準出力と標準エラー出力をログファイルに追記するイベントハンドラ
$process.EnableRaisingEvents = $true
$stdOutEvent = Register-ObjectEvent -InputObject $process -EventName OutputDataReceived -Action {
    if (-not [string]::IsNullOrEmpty($EventArgs.Data)) {
        # HandBrakeの進捗表示(行頭が)はログに出さないようにする (任意)
        if ($EventArgs.Data -notmatch '^\r') {
             ("$($EventArgs.Data)") | Out-File -FilePath $script:logFilePath -Append -Encoding utf8
        }
    }
} -SourceIdentifier StdOutHandler
$stdErrEvent = Register-ObjectEvent -InputObject $process -EventName ErrorDataReceived -Action {
    if (-not [string]::IsNullOrEmpty($EventArgs.Data)) {
        ("ERROR: $($EventArgs.Data)") | Out-File -FilePath $script:logFilePath -Append -Encoding utf8
    }
} -SourceIdentifier StdErrHandler

$process.Start() | Out-Null
$process.BeginOutputReadLine()
$process.BeginErrorReadLine()

$process.WaitForExit()

# イベントハンドラの解除
Unregister-Event -SourceIdentifier StdOutHandler
Unregister-Event -SourceIdentifier StdErrHandler
$stdOutEvent | Remove-Job
$stdErrEvent | Remove-Job

$exitCode = $process.ExitCode

if ($exitCode -eq 0) {
    # HandBrake 正常終了
    Write-Log "HandBrake 正常終了 (終了コード: 0)"

    # 1. 出力ファイルの存在確認
    if (Test-Path -LiteralPath $outputFilePath -PathType Leaf) {
        Write-Log "出力ファイルが存在します: $outputFilePath"

        # 2. 出力ファイルのサイズ確認 (例: 1MB以上)
        $outputFileSize = $null
        try {
            $outputFileSize = (Get-Item -LiteralPath $outputFilePath -ErrorAction Stop).Length
        } catch {
             Write-Log "エラー: 出力ファイルの情報取得に失敗しました: $($_.Exception.Message)"
             exit 1 # ファイル情報が取れないのは異常
        }
        
        if ($outputFileSize -gt 1MB) { # 1MB = 1048576 bytes
            Write-Log "出力ファイルのサイズが妥当です ($([Math]::Round($outputFileSize / 1MB, 2)) MB)"

            # --- ここまでのチェックをクリア ---
            Write-Log "エンコード成功と判断しました。"
            # HandBrake の mp4 には字幕が残らないので、TS を消す前に取り出す。
            Invoke-CaptionExtract -Source $inputFile -Output $outputFilePath
            # Preserve raw EPG and source/output mapping before irreversible TS deletion.
            try {
                Save-RecordingEvidence -Source $inputFile -Output $outputFilePath -Preset $presetName
            } catch {
                Write-Log "警告: 番組情報の同伴保存に失敗しました。TSの削除は従来どおり進めます (元の .program.txt は録画フォルダに残ります): $($_.Exception.Message)"
            }
            Write-Log "元のファイルを削除します: $inputFile"
            try {
                Remove-Item -LiteralPath $inputFile -Force -ErrorAction Stop
                Write-Log "元のファイルを削除しました。"
                # 文字起こしの成否は終了コードに混ぜない
                Invoke-HaasStt -Output $outputFilePath
                # 正常終了
                exit 0
            } catch {
                Write-Log "エラー: 元ファイルの削除に失敗しました: $($_.Exception.Message)"
                exit 1 # 削除失敗はエラー扱い
            }

        } else {
            Write-Log "エラー: 出力ファイルのサイズが小さすぎます ($outputFileSize バイト)。エンコード失敗と判断します。"
            # 失敗したので、念のため生成された（かもしれない）小さい出力ファイルも削除する (任意)
            try {
                Remove-Item -LiteralPath $outputFilePath -Force -ErrorAction SilentlyContinue # エラーは無視
                Write-Log "サイズの小さい出力ファイルを削除しました: $outputFilePath"
            } catch {}
            # 元ファイルをエラーフォルダへ移動
            Move-ToErrorFolder $inputFile
            exit 1
        }
    } else {
        Write-Log "エラー: 出力ファイルが見つかりません。エンコード失敗と判断します。"
        # 元ファイルをエラーフォルダへ移動
        Move-ToErrorFolder $inputFile
        exit 1
    }
} else {
    # HandBrake 異常終了
    Write-Log "エラー: HandBrake が異常終了しました (終了コード: $exitCode)"
    # 元ファイルをエラーフォルダへ移動
    Move-ToErrorFolder $inputFile
    exit 1
}

# --- メイン処理 --- End ---- 


# --- メイン処理 --- End ---- 
