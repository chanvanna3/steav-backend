import asyncio
import ipaddress
import json
import logging
import math
import os
import re
import shutil
import socket
import struct
import time
import wave
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Callable, Optional
from urllib.parse import urlparse

import edge_tts
from google import genai
from google.genai import types
from groq import Groq

logger = logging.getLogger("khmer_dubber.pipeline")

VOICE_MAP: dict[str, str] = {
    "male": "km-KH-PisethNeural",
    "female": "km-KH-SreymomNeural",
}

VOICE_PREVIEW_TEXT: dict[str, str] = {
    "male": "សួស្តីបងប្អូន! នេះជាសំឡេងពិសិដ្ឋ សម្រាប់បកប្រែវីដេអូជាភាសាខ្មែរ។",
    "female": "សួស្តីអ្នកទាំងអស់គ្នា! នេះជាសំឡេងស្រីមុំ សម្រាប់បកប្រែវីដេអូជាភាសាខ្មែរ។",
}

SUPPORTED_SOURCE_LANGS = {"auto", "zh", "en", "th", "vi"}

AUDIO_SAMPLE_RATE = 44100
AUDIO_CHANNELS = 1
AUDIO_SAMPLE_WIDTH = 2  # 16-bit PCM


@dataclass
class Segment:
    id: int
    start: float
    end: float
    text: str
    khmer_text: str = ""


DUCKING_PRESETS: dict[str, tuple[float, float]] = {
    "light": (0.025, 4.0),
    "medium": (0.015, 12.0),
    "strong": (0.010, 20.0),
}


@dataclass
class DubbingOptions:
    source_lang: str = "auto"
    voice_gender: str = "female"
    audio_mode: str = "ducking"  # "ducking" | "mute_original"
    burn_subtitles: bool = False
    blur_original_subtitles: bool = False
    fast_mode: bool = False
    bgm_volume: float = 1.0  # 0.1 to 1.0
    dub_volume: float = 1.15  # 0.5 to 1.6
    ducking_level: str = "medium"  # "light" | "medium" | "strong"
    logo_x: float = 0.85
    logo_y: float = 0.15


@dataclass
class PipelineResult:
    output_path: Path
    duration: float
    segment_count: int
    detected_language: str
    voice_name: str
    segments: list[dict[str, Any]]


ProgressCallback = Callable[[int, str], None]


def _noop_progress(_progress: int, _stage: str) -> None:
    return


def _encoding_progress_from_time(out_time: str, duration: float) -> Optional[int]:
    if duration <= 0:
        return None
    try:
        hours, minutes, seconds = out_time.split(":")
        elapsed = int(hours) * 3600 + int(minutes) * 60 + float(seconds)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(elapsed) or elapsed < 0:
        return None
    return min(99, max(86, 86 + int(elapsed / duration * 13)))


def validate_public_url(raw_url: str) -> str:
    """Validate URL scheme and block loopback/private network targets against SSRF."""
    url = raw_url.strip()
    parsed = urlparse(url)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError("Invalid video URL. Must start with http:// or https://.")

    hostname = parsed.hostname
    if not hostname:
        raise ValueError("Invalid URL hostname.")

    lowered = hostname.lower()
    if lowered in {"localhost", "0.0.0.0"} or lowered.endswith(".local"):
        raise ValueError("Local or private network URLs are not allowed.")

    try:
        ip_obj = ipaddress.ip_address(lowered)
        if (
            ip_obj.is_private
            or ip_obj.is_loopback
            or ip_obj.is_link_local
            or ip_obj.is_multicast
            or ip_obj.is_reserved
        ):
            raise ValueError("Private or reserved IP addresses are not allowed.")
    except ValueError as exc:
        if "not allowed" in str(exc):
            raise
        # Domain name: resolve DNS and verify public IP
        try:
            addr_info = socket.getaddrinfo(hostname, None)
            for info in addr_info:
                resolved_ip = ipaddress.ip_address(info[4][0])
                if (
                    resolved_ip.is_private
                    or resolved_ip.is_loopback
                    or resolved_ip.is_link_local
                    or resolved_ip.is_reserved
                ):
                    raise ValueError("Target hostname resolves to a private network address.")
        except socket.gaierror:
            # Let yt-dlp report DNS errors clearly if resolution fails
            pass

    return url


async def run_subprocess(cmd: list[str], error_prefix: str) -> tuple[str, str]:
    """Execute a subprocess safely without a shell and raise detailed errors on failure."""
    process = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    communication = asyncio.create_task(process.communicate())
    try:
        stdout_bytes, stderr_bytes = await asyncio.shield(communication)
    except asyncio.CancelledError:
        await _terminate_subprocess(process)
        await communication
        raise
    stdout = stdout_bytes.decode("utf-8", errors="replace")
    stderr = stderr_bytes.decode("utf-8", errors="replace")

    if process.returncode != 0:
        tail = "\n".join(stderr.strip().splitlines()[-12:])
        raise RuntimeError(f"{error_prefix} (exit {process.returncode}): {tail}")
    return stdout, stderr


async def _terminate_subprocess(process: asyncio.subprocess.Process) -> None:
    if process.returncode is not None:
        return
    try:
        process.terminate()
    except ProcessLookupError:
        pass
    try:
        await asyncio.wait_for(process.wait(), timeout=5)
    except asyncio.TimeoutError:
        try:
            process.kill()
        except ProcessLookupError:
            pass
        await process.wait()


async def _run_ffmpeg_with_progress(
    cmd: list[str],
    duration: float,
    on_progress: ProgressCallback,
) -> None:
    process = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    last_progress = 86

    async def read_progress() -> None:
        nonlocal last_progress
        while line := await process.stdout.readline():
            progress_line = line.decode("utf-8", errors="replace").strip()
            key, separator, value = progress_line.partition("=")
            if key != "out_time" or not separator:
                continue
            progress = _encoding_progress_from_time(value, duration)
            if progress is not None and progress > last_progress:
                last_progress = progress
                on_progress(progress, "Merging Video")

    stdout_task = asyncio.create_task(read_progress())
    stderr_task = asyncio.create_task(process.stderr.read())
    readers = asyncio.gather(stdout_task, stderr_task)
    try:
        await asyncio.shield(readers)
        return_code = await process.wait()
    except asyncio.CancelledError:
        await _terminate_subprocess(process)
        await readers
        raise
    stderr = stderr_task.result().decode("utf-8", errors="replace")

    if return_code != 0:
        tail = "\n".join(stderr.strip().splitlines()[-12:])
        raise RuntimeError(f"Final video encoding failed (exit {return_code}): {tail}")


async def probe_media(media_path: Path) -> dict[str, Any]:
    """Return duration and stream capabilities using ffprobe."""
    stdout, _ = await run_subprocess(
        [
            "ffprobe",
            "-v",
            "quiet",
            "-print_format",
            "json",
            "-show_format",
            "-show_streams",
            str(media_path),
        ],
        "ffprobe failed",
    )
    data = json.loads(stdout or "{}")
    streams = data.get("streams", [])
    fmt = data.get("format", {})

    duration = float(fmt.get("duration") or 0.0)
    if duration <= 0.0:
        for stream in streams:
            stream_dur = stream.get("duration")
            if stream_dur:
                duration = max(duration, float(stream_dur))

    has_video = any(s.get("codec_type") == "video" for s in streams)
    has_audio = any(s.get("codec_type") == "audio" for s in streams)
    return {
        "duration": duration,
        "has_video": has_video,
        "has_audio": has_audio,
    }


async def download_video_from_url(url: str, dest_dir: Path, max_mb: int) -> Path:
    """Download a social media video (YouTube, TikTok, Douyin, etc.) using yt-dlp."""
    safe_url = validate_public_url(url)
    dest_dir.mkdir(parents=True, exist_ok=True)
    output_template = str(dest_dir / "source_video.%(ext)s")

    cmd = [
        "yt-dlp",
        "--no-playlist",
        "--no-warnings",
        "--socket-timeout",
        "25",
        "--retries",
        "2",
        "--max-filesize",
        f"{max_mb}M",
        "-f",
        "bestvideo[ext=mp4][height<=1080]+bestaudio[ext=m4a]/best[ext=mp4][height<=1080]/best[ext=mp4]/best",
        "--merge-output-format",
        "mp4",
        "-o",
        output_template,
        safe_url,
    ]
    await run_subprocess(cmd, "Failed to download video URL with yt-dlp")

    candidates = [
        p
        for p in dest_dir.iterdir()
        if p.is_file() and p.name.startswith("source_video.") and not p.name.endswith(".part")
    ]
    if not candidates:
        raise RuntimeError("Video download completed but no output file was produced.")

    downloaded = max(candidates, key=lambda p: p.stat().st_size)
    size_mb = downloaded.stat().st_size / (1024 * 1024)
    if size_mb > max_mb:
        raise ValueError(
            f"Downloaded video ({size_mb:.1f} MB) exceeds the {max_mb} MB server limit."
        )
    return downloaded


async def extract_audio_for_stt(video_path: Path, output_mp3: Path) -> Path:
    """Extract 16kHz mono MP3 audio sized cleanly within Groq Whisper's 25MB limit."""
    await run_subprocess(
        [
            "ffmpeg",
            "-y",
            "-i",
            str(video_path),
            "-vn",
            "-ac",
            "1",
            "-ar",
            "16000",
            "-c:a",
            "libmp3lame",
            "-b:a",
            "64k",
            str(output_mp3),
        ],
        "Audio extraction failed",
    )

    if output_mp3.stat().st_size > 24 * 1024 * 1024:
        # Downsample bitrate for unusually long videos so Groq accepts the upload
        compact_mp3 = output_mp3.with_name("audio_compact.mp3")
        await run_subprocess(
            [
                "ffmpeg",
                "-y",
                "-i",
                str(video_path),
                "-vn",
                "-ac",
                "1",
                "-ar",
                "16000",
                "-c:a",
                "libmp3lame",
                "-b:a",
                "32k",
                str(compact_mp3),
            ],
            "Compact audio extraction failed",
        )
        compact_mp3.replace(output_mp3)

    if output_mp3.stat().st_size > 24.8 * 1024 * 1024:
        raise ValueError("Extracted audio exceeds Groq API's 25MB upload limit.")

    return output_mp3


def _transcribe_with_groq_sync(
    audio_path: Path, source_lang: str, groq_api_key: str
) -> tuple[list[Segment], str]:
    client = Groq(api_key=groq_api_key)
    kwargs: dict[str, Any] = {
        "model": "whisper-large-v3",
        "response_format": "verbose_json",
        "timestamp_granularities": ["segment"],
        "temperature": 0.0,
    }
    if source_lang != "auto" and source_lang in SUPPORTED_SOURCE_LANGS:
        kwargs["language"] = source_lang

    with audio_path.open("rb") as audio_file:
        transcription = client.audio.transcriptions.create(
            file=(audio_path.name, audio_file),
            **kwargs,
        )

    raw_segments = getattr(transcription, "segments", None)
    detected_language = getattr(transcription, "language", None) or source_lang

    if raw_segments is None and isinstance(transcription, dict):
        raw_segments = transcription.get("segments", [])
        detected_language = transcription.get("language", source_lang)

    segments: list[Segment] = []
    for raw in raw_segments or []:
        if isinstance(raw, dict):
            start = float(raw.get("start", 0.0))
            end = float(raw.get("end", 0.0))
            text = str(raw.get("text", "")).strip()
        else:
            start = float(getattr(raw, "start", 0.0))
            end = float(getattr(raw, "end", 0.0))
            text = str(getattr(raw, "text", "")).strip()

        start = max(0.0, start)
        if not text or end - start < 0.12:
            continue
        segments.append(Segment(id=len(segments), start=start, end=end, text=text))

    if not segments:
        full_text = (
            getattr(transcription, "text", "")
            if not isinstance(transcription, dict)
            else transcription.get("text", "")
        )
        full_text = str(full_text or "").strip()
        if full_text:
            segments.append(Segment(id=0, start=0.0, end=3.0, text=full_text))

    return _merge_short_segments(segments), str(detected_language)


def _merge_short_segments(
    segments: list[Segment],
    max_gap_sec: float = 0.30,
    max_duration_sec: float = 7.0,
    max_chars: int = 120,
) -> list[Segment]:
    """Merge consecutive short speech segments to reduce TTS roundtrips and improve phrasing."""
    if len(segments) <= 1:
        return segments

    merged: list[Segment] = [
        Segment(id=0, start=segments[0].start, end=segments[0].end, text=segments[0].text)
    ]
    for curr in segments[1:]:
        prev = merged[-1]
        gap = curr.start - prev.end
        combined_end = max(prev.end, curr.end)
        if (
            gap <= max_gap_sec
            and (combined_end - prev.start) <= max_duration_sec
            and (len(prev.text) + 1 + len(curr.text)) <= max_chars
        ):
            prev.end = combined_end
            prev.text = f"{prev.text} {curr.text}".strip()
        else:
            merged.append(
                Segment(id=len(merged), start=curr.start, end=curr.end, text=curr.text)
            )
    return merged


async def transcribe_audio_groq(
    audio_path: Path, source_lang: str, groq_api_key: str
) -> tuple[list[Segment], str]:
    if not groq_api_key:
        raise RuntimeError("GROQ_API_KEY is not configured.")
    return await asyncio.to_thread(
        _transcribe_with_groq_sync, audio_path, source_lang, groq_api_key
    )


def _extract_json_payload(raw_text: str) -> dict[str, Any]:
    cleaned = raw_text.strip()
    if cleaned.startswith("```"):
        cleaned = re.sub(r"^```(?:json)?\s*", "", cleaned)
        cleaned = re.sub(r"\s*```$", "", cleaned)
    return json.loads(cleaned)


def _translate_batch_gemini_sync(
    batch: list[Segment],
    detected_language: str,
    gemini_api_key: str,
    context_hint: str,
) -> dict[int, str]:
    client = genai.Client(api_key=gemini_api_key)

    payload_items = [
        {
            "id": seg.id,
            "duration_sec": round(max(0.3, seg.end - seg.start), 2),
            "text": seg.text,
        }
        for seg in batch
    ]

    system_instruction = (
        "You are an expert Khmer video dubbing scriptwriter and translator. "
        "Translate each spoken transcript segment into natural, conversational spoken Khmer "
        "(ភាសាខ្មែរនិយាយធម្មជាតិ មិនបុរាណពេក មិនរឹងពេក) suitable for voiceover dubbing.\n"
        "CRITICAL TIMING RULE:\n"
        "- Each segment has `duration_sec`. A natural Khmer narrator speaks ~3.5 to 4.5 syllables per second.\n"
        "- Adjust your Khmer phrasing so it fits comfortably within `duration_sec` for lip/time synchronization.\n"
        "- Paraphrase concisely if a literal translation would take too long to speak, while keeping the full meaning, humor, and emotion.\n"
        "- Return ONLY valid JSON with this exact structure: "
        '{"translations": [{"id": <int>, "khmer_text": "<string>"}]}'
    )

    user_prompt = (
        f"Source language: {detected_language}\n"
        f"Previous context: {context_hint or 'Start of video'}\n"
        f"Segments JSON:\n{json.dumps(payload_items, ensure_ascii=False)}"
    )

    response = client.models.generate_content(
        model="gemini-3.5-flash-lite",
        contents=user_prompt,
        config=types.GenerateContentConfig(
            system_instruction=system_instruction,
            response_mime_type="application/json",
            temperature=0.3,
        ),
    )

    data = _extract_json_payload(response.text or "{}")
    mapping: dict[int, str] = {}
    for item in data.get("translations", []):
        seg_id = int(item["id"])
        kh_text = str(item.get("khmer_text", "")).strip()
        if kh_text:
            mapping[seg_id] = kh_text
    return mapping


async def translate_segments_to_khmer(
    segments: list[Segment],
    detected_language: str,
    gemini_api_key: str,
) -> list[Segment]:
    if not gemini_api_key:
        raise RuntimeError("GEMINI_API_KEY is not configured.")

    batch_size = 40
    context_hint = ""

    for start_idx in range(0, len(segments), batch_size):
        batch = segments[start_idx : start_idx + batch_size]
        last_err: Optional[Exception] = None
        for attempt in range(3):
            try:
                translated_map = await asyncio.to_thread(
                    _translate_batch_gemini_sync,
                    batch,
                    detected_language,
                    gemini_api_key,
                    context_hint,
                )
                break
            except Exception as exc:
                last_err = exc
                if attempt < 2:
                    await asyncio.sleep(1.5 * (attempt + 1))
        else:
            raise RuntimeError(f"Gemini translation failed: {last_err}") from last_err
        for seg in batch:
            seg.khmer_text = translated_map.get(seg.id, seg.text)

        tail_snippets = [s.khmer_text for s in batch[-2:] if s.khmer_text]
        context_hint = " | ".join(tail_snippets)

    return segments


def _build_atempo_filter(speed_ratio: float) -> str:
    """Build an FFmpeg atempo filter chain supporting any positive speed ratio."""
    filters: list[str] = []
    remaining = speed_ratio
    while remaining > 2.0:
        filters.append("atempo=2.0")
        remaining /= 2.0
    while remaining < 0.5:
        filters.append("atempo=0.5")
        remaining /= 0.5
    filters.append(f"atempo={remaining:.4f}")
    return ",".join(filters)


def _clean_tts_text(text: str) -> str:
    """Strip unpronounceable symbols/emojis; return empty string if nothing speakable remains."""
    cleaned = re.sub(r"[\U00010000-\U0010ffff\u2600-\u27bf\ufe0f♪♫]+", " ", text)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    if not cleaned or not any(ch.isalnum() for ch in cleaned):
        return ""
    return cleaned


def _get_wav_duration(wav_path: Path) -> float:
    """Read WAV duration directly without spawning ffprobe."""
    with wave.open(str(wav_path), "rb") as wf:
        rate = wf.getframerate()
        return wf.getnframes() / rate if rate > 0 else 0.0


async def synthesize_and_time_segment(
    seg: Segment,
    next_start: float,
    voice_name: str,
    work_dir: Path,
    tts_semaphore: asyncio.Semaphore,
    ffmpeg_semaphore: asyncio.Semaphore,
) -> Optional[tuple[Segment, Path, float]]:
    """Generate Khmer TTS via Edge TTS and time-stretch to fit its slot cleanly."""
    tts_text = _clean_tts_text(seg.khmer_text)
    if not tts_text:
        return None

    raw_mp3 = work_dir / f"tts_raw_{seg.id:04d}.mp3"
    final_wav = work_dir / f"tts_fit_{seg.id:04d}.wav"

    async with tts_semaphore:
        last_err: Optional[Exception] = None
        for attempt in range(5):
            try:
                raw_mp3.unlink(missing_ok=True)
                communicate = edge_tts.Communicate(tts_text, voice_name)
                await communicate.save(str(raw_mp3))
                if raw_mp3.exists() and raw_mp3.stat().st_size > 0:
                    await asyncio.sleep(0.05)
                    break
            except Exception as exc:
                last_err = exc
                if attempt < 4:
                    await asyncio.sleep(min(8.0, 1.0 * (2**attempt)))
        else:
            logger.warning(
                "Skipping segment %s after edge-tts failed (%s): %r",
                seg.id,
                last_err,
                tts_text,
            )
            return None

    async with ffmpeg_semaphore:
        tts_info = await probe_media(raw_mp3)
        tts_dur = tts_info["duration"]
        if tts_dur <= 0.05:
            return None

        # Allow a tiny natural overflow into silence gaps without colliding with next segment
        max_window = max(0.35, (next_start - seg.start) - 0.04)
        orig_dur = max(0.35, seg.end - seg.start)
        comfortable_window = min(max_window, orig_dur + 0.35)

        if tts_dur > comfortable_window:
            speed_ratio = tts_dur / max_window
        elif tts_dur < orig_dur * 0.65:
            # Gently slow down very short utterances without sounding sluggish
            speed_ratio = max(0.92, tts_dur / orig_dur)
        else:
            speed_ratio = 1.0

        speed_ratio = min(max(speed_ratio, 0.90), 1.75)

        filter_parts = []
        if abs(speed_ratio - 1.0) > 0.03:
            filter_parts.append(_build_atempo_filter(speed_ratio))

        # Trim & gently fade out if still slightly over max_window at 1.75x
        expected_dur = tts_dur / speed_ratio
        if expected_dur > max_window:
            fade_start = max(0.05, max_window - 0.03)
            filter_parts.append(f"atrim=0:{max_window:.4f}")
            filter_parts.append(f"afade=t=out:st={fade_start:.4f}:d=0.03")

        cmd = ["ffmpeg", "-y", "-i", str(raw_mp3)]
        if filter_parts:
            cmd.extend(["-af", ",".join(filter_parts)])
        cmd.extend(
            [
                "-ar",
                str(AUDIO_SAMPLE_RATE),
                "-ac",
                str(AUDIO_CHANNELS),
                "-c:a",
                "pcm_s16le",
                str(final_wav),
            ]
        )
        await run_subprocess(cmd, f"Failed to time-stretch segment {seg.id}")

        return seg, final_wav, _get_wav_duration(final_wav)


def _write_silence_wav(path: Path, duration_sec: float) -> float:
    """Create a sample-accurate silent WAV file without spawning ffmpeg."""
    num_frames = max(1, int(round(duration_sec * AUDIO_SAMPLE_RATE)))
    actual_dur = num_frames / AUDIO_SAMPLE_RATE
    with wave.open(str(path), "wb") as wf:
        wf.setnchannels(AUDIO_CHANNELS)
        wf.setsampwidth(AUDIO_SAMPLE_WIDTH)
        wf.setframerate(AUDIO_SAMPLE_RATE)
        chunk = struct.pack("<h", 0) * 4096
        remaining = num_frames
        while remaining > 0:
            batch = min(remaining, 4096)
            wf.writeframesraw(chunk[: batch * AUDIO_SAMPLE_WIDTH])
            remaining -= batch
    return actual_dur


async def build_dub_track_wav(
    timed_clips: list[tuple[Segment, Path, float]],
    video_duration: float,
    work_dir: Path,
) -> Path:
    """Assemble all timed Khmer clips onto a single WAV track matching video length."""
    concat_entries: list[str] = []
    cursor = 0.0
    silence_idx = 0

    for seg, clip_path, clip_dur in timed_clips:
        gap = seg.start - cursor
        if gap > 0.01:
            silence_path = work_dir / f"silence_{silence_idx:04d}.wav"
            silence_idx += 1
            actual_gap = _write_silence_wav(silence_path, gap)
            concat_entries.append(f"file '{silence_path.resolve().as_posix()}'")
            cursor += actual_gap

        concat_entries.append(f"file '{clip_path.resolve().as_posix()}'")
        cursor += clip_dur

    if cursor < video_duration:
        tail_silence = work_dir / f"silence_{silence_idx:04d}.wav"
        _write_silence_wav(tail_silence, video_duration - cursor)
        concat_entries.append(f"file '{tail_silence.resolve().as_posix()}'")

    concat_list_path = work_dir / "concat_dub.txt"
    concat_list_path.write_text("\n".join(concat_entries), encoding="utf-8")

    dub_track = work_dir / "dub_track.wav"
    await run_subprocess(
        [
            "ffmpeg",
            "-y",
            "-f",
            "concat",
            "-safe",
            "0",
            "-i",
            str(concat_list_path),
            "-t",
            f"{video_duration:.4f}",
            "-ar",
            str(AUDIO_SAMPLE_RATE),
            "-ac",
            str(AUDIO_CHANNELS),
            "-c:a",
            "pcm_s16le",
            str(dub_track),
        ],
        "Failed to assemble Khmer dub audio track",
    )
    return dub_track


def _format_srt_timestamp(seconds: float) -> str:
    ms_total = max(0, int(round(seconds * 1000)))
    hours, rem = divmod(ms_total, 3600000)
    minutes, rem = divmod(rem, 60000)
    secs, ms = divmod(rem, 1000)
    return f"{hours:02d}:{minutes:02d}:{secs:02d},{ms:03d}"


def write_khmer_srt(segments: list[Segment], srt_path: Path) -> Path:
    lines: list[str] = []
    idx = 1
    for seg in segments:
        text = seg.khmer_text.strip()
        if not text:
            continue
        lines.append(str(idx))
        lines.append(
            f"{_format_srt_timestamp(seg.start)} --> {_format_srt_timestamp(seg.end)}"
        )
        lines.append(text)
        lines.append("")
        idx += 1
    srt_path.write_text("\n".join(lines), encoding="utf-8")
    return srt_path


def _escape_ffmpeg_filter_path(path: Path) -> str:
    """Escape file path for FFmpeg libass subtitles filter across Windows and Linux."""
    posix = path.resolve().as_posix()
    posix = posix.replace("\\", "/").replace(":", "\\:").replace("'", "\\'")
    return posix


async def merge_and_encode_final_video(
    input_video: Path,
    dub_track_wav: Path,
    output_mp4: Path,
    has_original_audio: bool,
    audio_mode: str,
    srt_path: Optional[Path],
    bgm_volume: float = 1.0,
    dub_volume: float = 1.15,
    ducking_level: str = "medium",
    logo_path: Optional[Path] = None,
    logo_x: float = 0.85,
    logo_y: float = 0.15,
    blur_original_subtitles: bool = False,
    fast_mode: bool = False,
    video_duration: float = 0,
    on_progress: ProgressCallback = _noop_progress,
) -> Path:
    """Mix audio (ducking or mute) and encode iOS/Android Safari-compatible MP4."""
    filter_parts: list[str] = []
    bgm_vol = min(max(bgm_volume, 0.1), 1.0)
    dub_vol = min(max(dub_volume, 0.5), 1.6)
    threshold, ratio = DUCKING_PRESETS.get(ducking_level, DUCKING_PRESETS["medium"])

    if audio_mode == "ducking" and has_original_audio:
        filter_parts.append(
            f"[0:a]aformat=sample_fmts=fltp:sample_rates=44100:channel_layouts=stereo,volume={bgm_vol:.2f}[orig];"
            f"[1:a]aformat=sample_fmts=fltp:sample_rates=44100:channel_layouts=stereo,volume={dub_vol:.2f},asplit=2[dub_sc][dub_mix];"
            f"[orig][dub_sc]sidechaincompress=threshold={threshold:.3f}:ratio={ratio:.1f}:attack=60:release=420:makeup=1:level_sc=1[ducked];"
            "[ducked][dub_mix]amix=inputs=2:duration=first:dropout_transition=2:normalize=0[aout]"
        )
    else:
        filter_parts.append(
            f"[1:a]aformat=sample_fmts=fltp:sample_rates=44100:channel_layouts=stereo,volume={dub_vol:.2f}[aout]"
        )

    video_chain = "[0:v]scale=trunc(iw/2)*2:trunc(ih/2)*2[video_base]"
    video_label = "[video_base]"
    if blur_original_subtitles:
        video_chain += (
            ";[video_base]split[video_sharp][video_for_blur]"
            ";[video_for_blur]crop=iw:ih/5:0:ih*4/5,boxblur=6:2[blurred_bottom]"
            ";[video_sharp][blurred_bottom]"
            "overlay=0:main_h-overlay_h[video_blurred]"
        )
        video_label = "[video_blurred]"

    if logo_path and logo_path.exists():
        logo_x = min(max(logo_x, 0.0), 1.0)
        logo_y = min(max(logo_y, 0.0), 1.0)
        video_chain += (
            ";[2:v]format=rgba[logo_src]"
            f";[logo_src]{video_label}scale2ref=w=main_w*0.18:h=-1[logo_scaled][video_ref]"
            ";[video_ref][logo_scaled]overlay="
            f"x='max(0,min(main_w-overlay_w,main_w*{logo_x:.4f}-overlay_w/2))':"
            f"y='max(0,min(main_h-overlay_h,main_h*{logo_y:.4f}-overlay_h/2))':"
            "eof_action=repeat:shortest=1[video_logo]"
        )
        video_label = "[video_logo]"

    if srt_path and srt_path.exists():
        escaped_srt = _escape_ffmpeg_filter_path(srt_path)
        style = (
            "FontName=Noto Sans Khmer,"
            "FontSize=20,"
            "PrimaryColour=&H00FFFFFF,"
            "OutlineColour=&H00000000,"
            "BackColour=&H88000000,"
            "BorderStyle=3,"
            "Outline=3,"
            "Shadow=0,"
            "Alignment=2,"
            "MarginV=56"
        )
        video_chain += (
            f";{video_label}subtitles='{escaped_srt}':force_style='{style}'[vout]"
        )
    else:
        video_chain += f";{video_label}null[vout]"

    filter_parts.append(video_chain)
    filter_complex = ";".join(filter_parts)

    cmd = [
        "ffmpeg",
        "-y",
        "-i",
        str(input_video),
        "-i",
        str(dub_track_wav),
    ]
    if logo_path and logo_path.exists():
        cmd.extend(["-loop", "1", "-i", str(logo_path)])
    cmd.extend([
        "-progress",
        "pipe:1",
        "-nostats",
        "-filter_complex",
        filter_complex,
        "-map",
        "[vout]",
        "-map",
        "[aout]",
        "-c:v",
        "libx264",
        "-profile:v",
        "high",
        "-level",
        "4.0",
        "-pix_fmt",
        "yuv420p",
        "-preset",
        "ultrafast" if fast_mode else "veryfast",
        "-crf",
        "23",
        "-c:a",
        "aac",
        "-b:a",
        "128k",
        "-movflags",
        "+faststart",
        "-shortest",
        str(output_mp4),
    ])
    await _run_ffmpeg_with_progress(cmd, video_duration, on_progress)
    return output_mp4


async def process_dubbing_job(
    job_id: str,
    input_video_path: Optional[Path],
    video_url: Optional[str],
    options: DubbingOptions,
    work_dir: Path,
    output_dir: Path,
    groq_api_key: str,
    gemini_api_key: str,
    max_upload_mb: int = 500,
    on_progress: ProgressCallback = _noop_progress,
    logo_path: Optional[Path] = None,
) -> PipelineResult:
    """Execute the full end-to-end AI Khmer video dubbing pipeline."""
    work_dir.mkdir(parents=True, exist_ok=True)
    output_dir.mkdir(parents=True, exist_ok=True)

    voice_name = VOICE_MAP.get(options.voice_gender, VOICE_MAP["female"])

    # Step 0: Resolve video source
    if video_url and not input_video_path:
        on_progress(5, "Downloading Video")
        input_video_path = await download_video_from_url(
            video_url, work_dir, max_mb=max_upload_mb
        )

    if not input_video_path or not input_video_path.exists():
        raise FileNotFoundError("No input video file found.")

    media_info = await probe_media(input_video_path)
    if not media_info["has_video"]:
        raise ValueError("Uploaded file does not contain a valid video stream.")
    if not media_info["has_audio"]:
        raise ValueError("Input video has no audio stream to transcribe and dub.")
    video_duration = media_info["duration"]
    if video_duration <= 0.1:
        raise ValueError("Could not determine video duration.")

    # Step 1: Extract 16kHz mono MP3
    on_progress(15, "Extracting Audio")
    extracted_mp3 = work_dir / "extracted_16k.mp3"
    await extract_audio_for_stt(input_video_path, extracted_mp3)

    # Step 2: Transcribe with Groq Whisper-large-v3
    on_progress(32, "Transcribing")
    segments, detected_lang = await transcribe_audio_groq(
        extracted_mp3, options.source_lang, groq_api_key
    )
    if not segments:
        raise ValueError("No spoken dialogue could be detected in this video.")

    # Step 3: Context-aware spoken Khmer translation with Gemini 2.5 Flash
    on_progress(52, "Translating to Khmer")
    segments = await translate_segments_to_khmer(
        segments, detected_lang, gemini_api_key
    )

    # Step 4: Generate Khmer TTS and time-stretch to fit original segments
    on_progress(70, "Generating Khmer Voice")
    tts_semaphore = asyncio.Semaphore(3)
    ffmpeg_semaphore = asyncio.Semaphore(4)
    total_segs = len(segments)
    completed_segs = 0

    async def _run_tts_item(idx: int, seg: Segment) -> Optional[tuple[Segment, Path, float]]:
        nonlocal completed_segs
        next_start = (
            segments[idx + 1].start if idx + 1 < total_segs else video_duration
        )
        try:
            return await synthesize_and_time_segment(
                seg, next_start, voice_name, work_dir, tts_semaphore, ffmpeg_semaphore
            )
        finally:
            completed_segs += 1
            pct = 70 + int((completed_segs / max(1, total_segs)) * 15)
            on_progress(min(85, pct), "Generating Khmer Voice")

    raw_results = await asyncio.gather(
        *(_run_tts_item(idx, seg) for idx, seg in enumerate(segments))
    )
    timed_clips = [item for item in raw_results if item is not None]
    if not timed_clips:
        raise RuntimeError("Failed to synthesize Khmer voiceover clips.")

    # Step 5 & 6: Assemble dub track, apply audio ducking/mute, burn subs, encode mobile MP4
    on_progress(86, "Merging Video")
    dub_track_wav = await build_dub_track_wav(timed_clips, video_duration, work_dir)

    srt_path: Optional[Path] = None
    if options.burn_subtitles:
        srt_path = write_khmer_srt(segments, work_dir / "khmer_subs.srt")

    output_mp4 = output_dir / f"{job_id}_khmer.mp4"
    await merge_and_encode_final_video(
        input_video=input_video_path,
        dub_track_wav=dub_track_wav,
        output_mp4=output_mp4,
        has_original_audio=media_info["has_audio"],
        audio_mode=options.audio_mode,
        srt_path=srt_path,
        bgm_volume=options.bgm_volume,
        dub_volume=options.dub_volume,
        ducking_level=options.ducking_level,
        logo_path=logo_path,
        logo_x=options.logo_x,
        logo_y=options.logo_y,
        blur_original_subtitles=options.blur_original_subtitles,
        fast_mode=options.fast_mode,
        video_duration=video_duration,
        on_progress=on_progress,
    )

    on_progress(100, "Completed")
    return PipelineResult(
        output_path=output_mp4,
        duration=round(video_duration, 2),
        segment_count=len(segments),
        detected_language=detected_lang,
        voice_name=voice_name,
        segments=[asdict(s) for s in segments],
    )


async def generate_voice_preview(voice_gender: str, cache_dir: Path) -> Path:
    """Generate and cache a Khmer TTS sample MP3 for voice selection preview."""
    gender = "male" if voice_gender == "male" else "female"
    cache_dir.mkdir(parents=True, exist_ok=True)
    preview_path = cache_dir / f"preview_{gender}.mp3"

    if preview_path.exists() and preview_path.stat().st_size > 1024:
        return preview_path

    communicate = edge_tts.Communicate(
        VOICE_PREVIEW_TEXT[gender],
        VOICE_MAP[gender],
    )
    await communicate.save(str(preview_path))
    return preview_path


def cleanup_expired_files(storage_dir: Path, max_age_hours: int = 24) -> int:
    """Remove temporary job directories, uploads, and outputs older than max_age_hours."""
    cutoff = time.time() - (max_age_hours * 3600)
    removed = 0

    for sub in ("uploads", "temp", "outputs"):
        target = storage_dir / sub
        if not target.exists():
            continue
        for entry in target.iterdir():
            try:
                mtime = entry.stat().st_mtime
                if mtime < cutoff:
                    if entry.is_dir():
                        shutil.rmtree(entry, ignore_errors=True)
                    else:
                        entry.unlink(missing_ok=True)
                    removed += 1
            except OSError as exc:
                logger.warning("Cleanup skipped %s: %s", entry, exc)

    return removed
