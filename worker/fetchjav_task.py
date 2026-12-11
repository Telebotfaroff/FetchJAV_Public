#!/usr/bin/env python3
"""One-job adapter around FetchJAV's existing downloader."""
import contextlib
import json
import os
import signal
import subprocess
import sys
from pathlib import Path

# The worker is launched by file path, so Python puts worker/ (not the
# repository root) at sys.path[0]. Add the project root so root modules such
# as config.py and the M3U8Sites package resolve consistently in Colab/Docker.
PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

EVENT_OUT = sys.stdout
CURRENT_SITE = None


def emit(event, **data):
    EVENT_OUT.write(json.dumps({"event": event, **data}, ensure_ascii=False) + "\n")
    EVENT_OUT.flush()


def log_to_stderr():
    return contextlib.redirect_stdout(sys.stderr)


def probe(path):
    """Read accurate MP4 metadata with ffprobe, falling back to FFmpeg parsing."""
    import json
    import re
    import shutil

    ffprobe = shutil.which("ffprobe")
    if ffprobe:
        try:
            result = subprocess.run(
                [
                    ffprobe, "-v", "error", "-show_entries",
                    "format=duration:stream=codec_type,width,height",
                    "-of", "json", str(path),
                ],
                capture_output=True, text=True, timeout=60, check=True,
            )
            payload = json.loads(result.stdout or "{}")
            streams = payload.get("streams") or []
            video = next((item for item in streams if item.get("codec_type") == "video"), {})
            duration = float((payload.get("format") or {}).get("duration") or 0)
            width = int(video.get("width") or 0)
            height = int(video.get("height") or 0)
            if duration > 0 and width > 0 and height > 0:
                return {
                    "duration": max(1, int(round(duration))),
                    "width": width,
                    "height": height,
                }
        except Exception as exc:
            print(f"[FetchJAV] ffprobe metadata read failed; using FFmpeg fallback: {exc}",
                  file=sys.stderr, flush=True)

    try:
        try:
            import imageio_ffmpeg
            ffmpeg = imageio_ffmpeg.get_ffmpeg_exe()
        except Exception:
            ffmpeg = "ffmpeg"
        result = subprocess.run(
            [ffmpeg, "-hide_banner", "-i", str(path), "-f", "null", "-"],
            capture_output=True, text=True, timeout=90
        )
        report = (result.stderr or "") + "\\n" + (result.stdout or "")
        duration_match = re.search(r"Duration:\\s*(\\d+):(\\d+):(\\d+(?:\\.\\d+)?)", report)
        video_match = re.search(
            r"Video:\\s*([^,\\s]+).*?(\\d{2,5})x(\\d{2,5})", report,
            re.IGNORECASE | re.DOTALL
        )
        duration = 0
        if duration_match:
            hours, minutes, seconds = duration_match.groups()
            duration = max(1, int(round(int(hours) * 3600 + int(minutes) * 60 + float(seconds))))
        return {
            "duration": duration,
            "width": int(video_match.group(2)) if video_match else 0,
            "height": int(video_match.group(3)) if video_match else 0,
            "codec": video_match.group(1) if video_match else "",
            **({"probe_error": "FFmpeg could not detect duration or video dimensions"}
               if not duration or not video_match else {})
        }
    except Exception as exc:
        return {"duration": 0, "width": 0, "height": 0, "probe_error": str(exc)}


def build_site(url, output_dir):
    import M3U8Sites
    site = M3U8Sites.CreateSite(url, output_dir, silence=True)
    if site is None or not site.is_url_vaildate():
        raise RuntimeError("Unsupported URL or video page could not be resolved")
    return site


def on_signal(_signum, _frame):
    if CURRENT_SITE is not None:
        try:
            CURRENT_SITE.cancel_download(cleanup=False)
        except Exception:
            pass


signal.signal(signal.SIGTERM, on_signal)
signal.signal(signal.SIGINT, on_signal)


def main():
    global CURRENT_SITE
    if len(sys.argv) < 4:
        raise SystemExit("Usage: fetchjav_task.py inspect|download URL OUTPUT_DIR")
    mode, url, output_dir = sys.argv[1:4]
    os.makedirs(output_dir, exist_ok=True)

    if mode == "list_page":
        from M3U8Sites.SiteMissAV import MissAVBrowser
        videos = MissAVBrowser.fetch_page(url, timeout=12)
        emit("result", source=url, count=len(videos), pages_scanned=1,
             max_pages_reached=False, videos=videos)
        return

    if mode == "list":
        from M3U8Sites.SiteMissAV import MissAVBrowser
        def listing_progress(stage, page, max_pages, found, page_videos=None):
            emit("listing_progress", stage=stage, page=page,
                 max_pages=max_pages, found=found)
            if stage == "page_done":
                emit("listing_page", page=page, max_pages=max_pages,
                     found=found, videos=page_videos or [])
        result = MissAVBrowser.fetch_all_pages(
            url, max_pages=300, progress_callback=listing_progress,
            request_timeout=12)
        emit("result", source=url, count=len(result["videos"]),
             pages_scanned=result["pages_scanned"],
             max_pages_reached=result["max_pages_reached"],
             videos=result["videos"])
        return

    import config
    workers = config.normalize_max_workers_per_video(
        os.environ.get("MAX_WORKERS_PER_VIDEO", "4"))
    resolution = os.environ.get("RESOLUTION", "highest")
    try:
        from M3U8Sites import M3U8Crawler
        M3U8Crawler.set_resolution_pref(resolution)
    except Exception:
        pass

    with log_to_stderr():
        site = build_site(url, output_dir)
        CURRENT_SITE = site
        title = site.target_name() or "FetchJAV video"
        thumbnail = site.download_image()
        if mode == "inspect":
            # Playlist probing is lightweight compared with downloading media.
            # Estimation failure must not break ordinary link inspection.
            quality_options = site.get_available_qualities()
            try:
                site._create_m3u8()
            except Exception as exc:
                print(f"[FetchJAV] Size estimate unavailable: {exc}", file=sys.stderr, flush=True)
            emit("result", title=title, thumbnail=thumbnail or "",
                 source=url, site=site.__class__.__name__,
                 estimated_size=site._estimated_size_bytes,
                 size_confidence=site._size_confidence,
                 size_method=site._size_method,
                 quality_options=quality_options)
            return
        if mode not in ("download", "assemble"):
            raise RuntimeError("Unknown task mode")

        site._progress_callback = lambda current, total, speed: emit(
            "progress", current=current, total=total, speed=int(speed or 0))
        site._phase_callback = lambda phase, current, total: emit(
            "phase", phase=phase, current=current, total=total)
        site._size_callback = lambda size, confidence, method: emit(
            "size", estimated_size=size, confidence=confidence, method=method)
        site._max_workers = workers
        if mode == "download":
            ok = site.download_segments_only()
            if not ok:
                raise RuntimeError("Segment download was cancelled")
            emit("result", stage="segments", title=title,
                 segment_dir=site._temp_folder,
                 expected_segments=len(site._tsList),
                 thumbnail=thumbnail or "",
                 estimated_size=site._estimated_size_bytes,
                 size_confidence=site._size_confidence,
                 size_method=site._size_method)
            return

        emit("phase", phase="merging", current=0, total=1)
        ok = site.assemble_existing_segments()
        if not ok:
            raise RuntimeError("Assembly was cancelled")
        video_path = site._get_video_savename()
        if not os.path.isfile(video_path) or os.path.getsize(video_path) == 0:
            raise RuntimeError("Assembly finished without producing an MP4")
        metadata = probe(video_path)
        emit("result", stage="assembled", title=title, path=video_path,
             thumbnail=thumbnail or "", size=os.path.getsize(video_path),
             estimated_size=site._estimated_size_bytes,
             size_confidence=site._size_confidence,
             size_method=site._size_method, **metadata)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        emit("error", message=str(exc))
        raise
