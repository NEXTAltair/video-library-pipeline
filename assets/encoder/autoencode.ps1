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
    [string]$CliInputPath,
    [string]$PublishReviewJobId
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
$radioAudioBitrate = "192k"
$minVideoOutputBytes = 1MB
$minRadioOutputBytes = 64KB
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
        if ($encoderConfig.radio_audio_bitrate) { $radioAudioBitrate = [string]$encoderConfig.radio_audio_bitrate }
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
$logFileName = "encode_${timestamp}_$PID.log"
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
        [IO.File]::Move($SourcePath, $destinationPath)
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
        edcb_recording_result = $script:recordingResult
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

# --- 関数定義: ffprobe で映像/音声ストリームの有無と長さを取得 ---
function Get-MediaStreamInfo {
    param([Parameter(Mandatory=$true)][string]$Path)
    $result = @{ Probed = $false; HasVideo = $false; HasAudio = $false; Duration = $null }
    try {
        $raw = & $script:ffprobePath -v error -show_entries stream=codec_type -show_entries format=duration -of json $Path 2>$null
        if ($LASTEXITCODE -ne 0 -or [string]::IsNullOrWhiteSpace(($raw -join "`n"))) {
            return $result
        }
        $info = ($raw -join "`n") | ConvertFrom-Json -ErrorAction Stop
        $result.Probed = $true
        foreach ($s in @($info.streams)) {
            if ($s.codec_type -eq 'video') { $result.HasVideo = $true }
            elseif ($s.codec_type -eq 'audio') { $result.HasAudio = $true }
        }
        if ($info.format -and $null -ne $info.format.duration) {
            $parsed = 0.0
            if ([double]::TryParse([string]$info.format.duration, [Globalization.NumberStyles]::Float, [Globalization.CultureInfo]::InvariantCulture, [ref]$parsed)) {
                $result.Duration = $parsed
            }
        }
    } catch {
        Write-Log "[ffprobe] 警告: ストリーム判定に失敗しました: $($_.Exception.Message)"
    }
    return $result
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

function Write-JobRecord {
    param([string]$Path, [hashtable]$Record)
    $tmp = "$Path.tmp"
    [IO.File]::WriteAllText($tmp, ($Record | ConvertTo-Json -Depth 4), [Text.UTF8Encoding]::new($false))
    [IO.File]::Move($tmp, $Path)
}

$jobDir = Join-Path $logDir 'EncodeJobs'
[IO.Directory]::CreateDirectory($jobDir) | Out-Null
# Reuse a completed review encode without rerunning HandBrake or changing the TS.
if ($PublishReviewJobId) {
    try {
        if ($PublishReviewJobId -cnotmatch '^[0-9a-f]{32}$' -or $CliInputPath) { throw 'Invalid review job argument' }
        $reviewPath = Join-Path $jobDir "$PublishReviewJobId.review.json"
        $donePath = Join-Path $jobDir "$PublishReviewJobId.done.json"
        if (Test-Path -LiteralPath $donePath) { throw 'Completion receipt already exists' }
        $r = Get-Content -LiteralPath $reviewPath -Raw -ErrorAction Stop | ConvertFrom-Json -ErrorAction Stop
        if ($r.recording_result -cne '次の予約開始のためにキャンセルされました') { throw 'Recording result is not eligible' }
        $stem = [IO.Path]::GetFileNameWithoutExtension($r.source)
        $reviewDir = Join-Path (Split-Path -Parent $outputDir) 'TVFile-要確認'
        $reviewMp4 = Join-Path $reviewDir "$stem.mp4"
        if ($r.output -ine $reviewMp4) { throw 'Review output path mismatch' }
        $media = Get-Item -LiteralPath $reviewMp4 -ErrorAction Stop
        $evidence = Get-Content -LiteralPath "$reviewMp4.recording.json" -Raw -ErrorAction Stop | ConvertFrom-Json -ErrorAction Stop
        if ($evidence.source_path -ine $r.source -or $evidence.output_path_at_encode -ine $reviewMp4 -or
            $evidence.output_size_bytes -ne $media.Length -or
            ([datetime]$evidence.output_mtime_utc).ToUniversalTime().Ticks -ne $media.LastWriteTimeUtc.Ticks) { throw 'Evidence mismatch' }
        $info = Get-MediaStreamInfo -Path $reviewMp4
        if (-not ($info.Probed -and $info.HasVideo -and $info.HasAudio -and $info.Duration -gt 0)) { throw 'Review media failed validation' }
        $moves = @()
        foreach ($ext in @('.mp4.program.txt', '.mp4.recording.json', '.mp4.transcript.json', '.ja.srt', '.stt.srt', '.mp4')) {
            $src = Join-Path $reviewDir "$stem$ext"
            $dst = Join-Path $outputDir "$stem$ext"
            if (Test-Path -LiteralPath $dst) { throw "Existing destination: $dst" }
            if (Test-Path -LiteralPath $src -PathType Leaf) { $moves += @{ src = $src; dst = $dst } }
        }
        $moved = @()
        try {
            foreach ($move in $moves) {
                [IO.File]::Move($move.src, $move.dst)
                $moved += $move
            }
        } catch {
            for ($i = $moved.Count - 1; $i -ge 0; $i--) { [IO.File]::Move($moved[$i].dst, $moved[$i].src) }
            throw
        }
        $published = Join-Path $outputDir "$stem.mp4"
        Write-JobRecord -Path $donePath -Record @{
            source = $r.source; output = $published; recording_result = $r.recording_result
            preserve_original = $true; replayed_from = $reviewPath; log = $logFilePath
        }
        Write-Log "通常完了: 変換済み出力を通常ルートへ引き渡しました: $published / 元TSは保持"
        exit 0
    } catch {
        Write-Log "再引き渡し失敗: $($_.Exception.Message)"
        Write-Error $_
        exit 1
    }
}

foreach ($pending in Get-ChildItem -LiteralPath $jobDir -Filter '*.pending.json' -File) {
    # An active runner is identified by PID and creation time, not PID alone.
    try {
        $record = Get-Content -LiteralPath $pending.FullName -Raw -ErrorAction Stop | ConvertFrom-Json -ErrorAction Stop
        $owner = Get-Process -Id $record.pid -ErrorAction SilentlyContinue
        if ($owner -and $owner.StartTime.ToUniversalTime().Ticks.ToString() -eq $record.owner_start) { continue }
        $review = $pending.FullName -replace '\.pending\.json$', '.interrupted.json'
        [IO.File]::Move($pending.FullName, $review)
        Write-Log "前回の処理が中断: $($record.source) / 要確認: $review (元TS・部分出力は保持)"
    } catch {
        if (Test-Path -LiteralPath $pending.FullName) {
            Write-Log "中断記録の確認に失敗: $($pending.FullName) $($_.Exception.Message)"
        }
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

# EDCB Result describes recording completion, not the encode outcome.
$recordingResult = [string]$env:Result
$loggedResult = if ($recordingResult) { $recordingResult } else { '(なし)' }
Write-Log "EDCB録画結果: $loggedResult"

# A broken/missing validator is an environment failure, not a bad recording.
try {
    $probeCommand = Get-Command -Name $ffprobePath -CommandType Application -ErrorAction Stop | Select-Object -First 1
    & $probeCommand.Source -version 2>&1 | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "ffprobe -version failed ($LASTEXITCODE)" }
} catch {
    Write-Log "エラー: ffprobe を実行できないため処理を開始しません。元TSは移動しません: $($_.Exception.Message)"
    exit 1
}

$jobId = [guid]::NewGuid().ToString('N')
$pendingPath = Join-Path $jobDir "$jobId.pending.json"
$finalPath = Join-Path $outputDir ([IO.Path]::GetFileNameWithoutExtension($inputFile) + '.mp4')
$stageDir = Join-Path $outputDir '.autoencode-staging'
$stagePath = Join-Path $stageDir "$jobId.partial"
Write-JobRecord -Path $pendingPath -Record @{
    pid = $PID
    owner_start = (Get-Process -Id $PID).StartTime.ToUniversalTime().Ticks.ToString()
    source = $inputFile
    output = $finalPath
    staging = $stagePath
    recording_result = $recordingResult
    log = $logFilePath
}
try {
if (Test-Path -LiteralPath $finalPath) { throw "既存出力があるため上書きしません: $finalPath" }
[IO.Directory]::CreateDirectory($stageDir) | Out-Null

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
$outputFilePath = $stagePath

Write-Log "出力ファイル: $outputFilePath"

# 映像/音声ストリームを確認し、ラジオ (音声のみ) かテレビかを判定
$streamInfo = Get-MediaStreamInfo -Path $inputFile
$isRadio = ($streamInfo.Probed -and (-not $streamInfo.HasVideo) -and $streamInfo.HasAudio)

if ($isRadio) {
    $encoderName = "ffmpeg"
    $encoderPath = $ffmpegPath
    $presetName = "RadioAudioAAC"
    Write-Log "種別判定: ラジオ (音声のみ / Duration=$($streamInfo.Duration))"
    Write-Log "選択プリセット: $presetName (AAC $radioAudioBitrate / .mp4)"
    if (-not (Get-Command $ffmpegPath -ErrorAction SilentlyContinue) -and -not (Test-Path -LiteralPath $ffmpegPath -PathType Leaf)) {
        Write-Log "エラー: ffmpegが見つかりません: $ffmpegPath"
        exit 1
    }
    $arguments = @(
        "-n", "-hide_banner", "-nostats", "-loglevel", "warning",
        "-i", "`"$inputFile`"",
        "-vn",
        "-map", "0:a:0",
        "-c:a", "aac",
        "-b:a", $radioAudioBitrate,
        "-movflags", "+faststart", "-f", "mp4",
        "`"$outputFilePath`""
    )
} else {
    $encoderName = "HandBrake"
    $encoderPath = $handbrakeCliPath
    # HandBrakeCLIの存在確認
    if (-not (Test-Path -Path $handbrakeCliPath -PathType Leaf)) {
        Write-Log "エラー: HandBrakeCLIが見つかりません: $handbrakeCliPath"
        exit 1
    }
    # EPG ジャンルに応じた HandBrake GUI プリセットを選択
    $preset = Get-EncodePreset -InputPath $inputFile
    $presetName = $preset.PresetName
    Write-Log "ジャンル: $($preset.Genre)"
    Write-Log "選択プリセット: $presetName ($($preset.Reason))"
    # HandBrakeCLIの引数リストを作成
    $arguments = @(
        "-i", "`"$inputFile`"",
        "-o", "`"$outputFilePath`"",
        "-f", "av_mp4", "--preset-import-gui",
        "--preset", "`"$presetName`""
    )
}

Write-Log "エンコード開始: $(Get-Date -Format 'yyyy/MM/dd HH:mm:ss')"
Write-Log "コマンド: `"$encoderPath`" $($arguments -join ' ')"

# エンコーダの実行とログリダイレクト
$processInfo = New-Object System.Diagnostics.ProcessStartInfo
$processInfo.FileName = $encoderPath
$processInfo.Arguments = $arguments -join ' '
$processInfo.RedirectStandardOutput = $true
$processInfo.RedirectStandardError = $true
$processInfo.UseShellExecute = $false
$processInfo.CreateNoWindow = $true # コンソールウィンドウを表示しない
$processInfo.StandardOutputEncoding = [System.Text.Encoding]::UTF8
$processInfo.StandardErrorEncoding = [System.Text.Encoding]::UTF8

$process = New-Object System.Diagnostics.Process
$process.StartInfo = $processInfo
$stderrPath = "$logFilePath.stderr"
$stderrFile = [IO.File]::Open($stderrPath, 'CreateNew', 'Write', 'Read')
try {
    if (-not $process.Start()) { throw "エンコーダを起動できません: $encoderPath" }
    $stdoutCopy = $process.StandardOutput.BaseStream.CopyToAsync([IO.Stream]::Null)
    $stderrCopy = $process.StandardError.BaseStream.CopyToAsync($stderrFile)
    if (-not $process.WaitForExit(21600000)) {
        $process.Kill($true)
        if (-not $process.WaitForExit(30000)) { throw "エンコーダ停止を確認できません" }
        throw "エンコーダが6時間の実行上限に達しました"
    }
    $stdoutCopy.GetAwaiter().GetResult()
    $stderrCopy.GetAwaiter().GetResult()
    $exitCode = $process.ExitCode
} finally {
    $stderrFile.Dispose()
    $process.Dispose()
}
Write-Log "終了コード: $exitCode / エンコーダ詳細: $stderrPath"

if ($exitCode -eq 0) {
    # エンコーダ正常終了
    Write-Log "$encoderName 正常終了 (終了コード: 0)"

    # 1. 出力ファイルの存在確認
    if (Test-Path -LiteralPath $outputFilePath -PathType Leaf) {
        Write-Log "出力ファイルが存在します: $outputFilePath"

        # 2. 出力ファイルのサイズ確認 (テレビ: 1MB超 / ラジオ: 64KB超)
        $outputFileSize = $null
        try {
            $outputFileSize = (Get-Item -LiteralPath $outputFilePath -ErrorAction Stop).Length
        } catch {
             Write-Log "エラー: 出力ファイルの情報取得に失敗しました: $($_.Exception.Message)"
             exit 1 # ファイル情報が取れないのは異常
        }

        $minOutputBytes = if ($isRadio) { $minRadioOutputBytes } else { $minVideoOutputBytes }
        if ($outputFileSize -gt $minOutputBytes) {
            Write-Log "出力ファイルのサイズが妥当です ($([Math]::Round($outputFileSize / 1MB, 2)) MB)"

            # ラジオは音声ストリームと再生時間も確認する
            if ($isRadio) {
                $outStreamInfo = Get-MediaStreamInfo -Path $outputFilePath
                if (-not $outStreamInfo.Probed -or -not $outStreamInfo.HasAudio -or ($null -ne $outStreamInfo.Duration -and $outStreamInfo.Duration -le 0)) {
                    Write-Log "エラー: 出力ファイルの音声検証に失敗しました (Probed=$($outStreamInfo.Probed), HasAudio=$($outStreamInfo.HasAudio), Duration=$($outStreamInfo.Duration))"
                    try {
                        Remove-Item -LiteralPath $outputFilePath -Force -ErrorAction SilentlyContinue
                        Write-Log "不正な出力ファイルを削除しました: $outputFilePath"
                    } catch {}
                    Move-ToErrorFolder $inputFile
                    exit 1
                }
                Write-Log "ラジオ出力検証 OK (HasAudio=$($outStreamInfo.HasAudio), Duration=$($outStreamInfo.Duration)s)"
            }

            $outInfo = Get-MediaStreamInfo -Path $outputFilePath
            if (-not $outInfo.Probed -or -not $outInfo.HasAudio -or (-not $isRadio -and -not $outInfo.HasVideo) -or $outInfo.Duration -le 0) {
                Write-Log "エラー: 出力の映像・音声・尺の検証に失敗: $outputFilePath"
                Move-ToErrorFolder $inputFile
                exit 1
            }
            if ($streamInfo.Duration -gt 0 -and [Math]::Abs($outInfo.Duration - $streamInfo.Duration) -gt [Math]::Max(5, $streamInfo.Duration * 0.02)) {
                $durationWarning = "入力と出力の尺が一致しません: $($streamInfo.Duration)s / $($outInfo.Duration)s"
                Write-Log "警告: $durationWarning"
            }
            [IO.File]::Move($stagePath, $finalPath)
            $outputFilePath = $finalPath
            Write-Log "検証済み出力: $outputFilePath"
            # --- ここまでのチェックをクリア ---
            Write-Log "エンコード成功と判断しました。"
            if ($isRadio) {
                Write-Log "[caption] ラジオ (音声のみ) のため放送字幕抽出をスキップします。"
            } else {
                # HandBrake の mp4 には字幕が残らないので、TS を消す前に取り出す。
                Invoke-CaptionExtract -Source $inputFile -Output $outputFilePath
            }
            # Preserve raw EPG and source/output mapping before irreversible TS deletion.
            try {
                Save-RecordingEvidence -Source $inputFile -Output $outputFilePath -Preset $presetName
            } catch {
                Write-Log "警告: 番組情報の同伴保存に失敗しました。(元の .program.txt は録画フォルダに残ります): $($_.Exception.Message)"
            }
            Write-Log "元のファイルを削除します: $inputFile"
            try {
                Remove-Item -LiteralPath $inputFile -Force -ErrorAction Stop
                Write-Log "元のファイルを削除しました。"
                [IO.File]::Move($pendingPath, ($pendingPath -replace '\.pending\.json$', '.done.json'))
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
    # エンコーダ異常終了
    Write-Log "エラー: $encoderName が異常終了しました (終了コード: $exitCode)"
    Move-ToErrorFolder $inputFile
    # Never clean up the source or a completed output as a failed artifact.
    if (Test-Path -LiteralPath $stagePath -PathType Leaf) {
        try {
            Remove-Item -LiteralPath $stagePath -Force -ErrorAction Stop
        } catch {
            Write-Log "一時出力を削除できません: $stagePath ($($_.Exception.Message))"
        }
    }
    exit 1
}

# --- メイン処理 --- End ----

} catch {
    Write-Log "エラー: $($_.Exception.Message) (元TSは保持。詳細: $pendingPath)"
    exit 1
} finally {
    if (Test-Path -LiteralPath $pendingPath) {
        try {
            [IO.File]::Move($pendingPath, ($pendingPath -replace '\.pending\.json$', '.failed.json'))
        } catch {
            Write-Log "失敗記録を確定できません: $($_.Exception.Message)"
        }
    }
}
