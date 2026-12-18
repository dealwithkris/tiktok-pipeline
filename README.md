# tiktok-pipeline
google-api-python-client==2.154.0
google-auth==2.36.0
requests==2.32.3
yt-dlp==2026.1.0
ultralytics==8.3.50
opencv-python-headless==4.10.0.84
python-dateutil==2.9.0.post0
pytest==8.3.4

from __future__ import annotations

import json
import logging
import os
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any
from zoneinfo import ZoneInfo

from google.oauth2 import service_account
from googleapiclient.discovery import build

logger = logging.getLogger(__name__)

SCOPES = ["https://www.googleapis.com/auth/spreadsheets"]
DEFAULT_TIMEZONE = "Asia/Shanghai"

# Exact column letters matching Sheet1!A:M
COL_MAP = {
    "video_url": "A",
    "scheduled_time": "B",
    "scheduled_date": "C",
    "timezone": "D",
    "status": "E",
    "caption": "F",
    "background_music": "G",
    "detected_persons": "H",
    "resize_decision": "I",
    "rights_confirmed": "J",
    "processed_at": "K",
    "error": "L",
    "publish_id": "M",
}


@dataclass
class QueueRow:
    row_number: int
    video_url: str
    scheduled_time: str
    scheduled_date: str
    timezone_raw: str
    status: str
    caption: str
    background_music: str
    rights_confirmed: bool
    scheduled_utc: datetime | None


def parse_timezone(raw: str) -> ZoneInfo:
    if not raw or not raw.strip():
        return ZoneInfo(DEFAULT_TIMEZONE)
    # Extract IANA name from strings like "Asia/Manila (PHT, UTC+8)"
    match = re.search(r"([A-Za-z]+/[A-Za-z0-9_+-]+)", raw)
    tz_name = match.group(1) if match else raw.strip()
    try:
        return ZoneInfo(tz_name)
    except Exception:
        logger.warning("Invalid timezone '%s', falling back to %s", raw, DEFAULT_TIMEZONE)
        return ZoneInfo(DEFAULT_TIMEZONE)


def parse_scheduled_datetime(date_str: str, time_str: str, tz_raw: str) -> datetime | None:
    if not date_str or not time_str:
        return None
    tz = parse_timezone(tz_raw)
    combined = f"{date_str.strip()} {time_str.strip()}"
    for fmt in ("%Y-%m-%d %I:%M %p", "%Y-%m-%d %H:%M", "%Y-%m-%d %H:%M:%S"):
        try:
            local_dt = datetime.strptime(combined, fmt).replace(tzinfo=tz)
            return local_dt.astimezone(timezone.utc)
        except ValueError:
            continue
    logger.warning("Could not parse schedule '%s' (row timezone '%s')", combined, tz_raw)
    return None


def _get_service():
    creds_json = os.environ["GOOGLE_SERVICE_ACCOUNT_JSON"]
    info = json.loads(creds_json)
    creds = service_account.Credentials.from_service_account_info(info, scopes=SCOPES)
    return build("sheets", "v4", credentials=creds, cache_discovery=False)


class SheetsClient:
    def __init__(self, spreadsheet_id: str, sheet_name: str = "Sheet1"):
        self.spreadsheet_id = spreadsheet_id
        self.sheet_name = sheet_name
        self.service = _get_service()

    def fetch_pending_rows(self) -> list[QueueRow]:
        rng = f"{self.sheet_name}!A2:M"
        resp = (
            self.service.spreadsheets()
            .values()
            .get(spreadsheetId=self.spreadsheet_id, range=rng)
            .execute()
        )
        rows = resp.get("values", [])
        pending: list[QueueRow] = []

        for idx, values in enumerate(rows, start=2):
            def cell(col_idx: int) -> str:
                return str(values[col_idx]).strip() if col_idx < len(values) else ""

            video_url = cell(0)
            scheduled_time = cell(1)
            scheduled_date = cell(2)
            tz_raw = cell(3)
            status = cell(4).lower()
            caption = cell(5)
            bg_music = cell(6)
            rights_str = cell(9).upper()
            publish_id = cell(12)

            if not video_url:
                continue
            # Idempotency: never re-process rows that already have a publish_id or final status
            if publish_id or status in {"posted", "processing"}:
                continue
            if status not in {"", "pending", "scheduled"}:
                continue
            if rights_str != "TRUE":
                logger.info("Row %d skipped: rights_confirmed is '%s' (must be TRUE).", idx, rights_str)
                continue

            scheduled_utc = parse_scheduled_datetime(scheduled_date, scheduled_time, tz_raw)
            pending.append(
                QueueRow(
                    row_number=idx,
                    video_url=video_url,
                    scheduled_time=scheduled_time,
                    scheduled_date=scheduled_date,
                    timezone_raw=tz_raw,
                    status=status,
                    caption=caption,
                    background_music=bg_music,
                    rights_confirmed=True,
                    scheduled_utc=scheduled_utc,
                )
            )
        return pending

    def update_row(self, row_number: int, updates: dict[str, Any]) -> None:
        data = []
        for field, value in updates.items():
            col = COL_MAP[field]
            data.append(
                {
                    "range": f"{self.sheet_name}!{col}{row_number}",
                    "values": [[str(value) if value is not None else ""]],
                }
            )
        if not data:
            return
        self.service.spreadsheets().values().batchUpdate(
            spreadsheetId=self.spreadsheet_id,
            body={"valueInputOption": "USER_ENTERED", "data": data},
        ).execute()

        from __future__ import annotations

import logging
import os
import shutil
import time
from pathlib import Path

import yt_dlp

logger = logging.getLogger(__name__)


def acquire_video(source: str, work_dir: Path, rate_limit_sec: float = 2.0) -> Path:
    """
    Acquire a video from either:
      - A local file path (e.g., from TikTok official data export), OR
      - A rights-confirmed URL downloaded politely with yt-dlp.
    """
    work_dir.mkdir(parents=True, exist_ok=True)
    local_candidate = Path(source)

    if local_candidate.exists() and local_candidate.is_file():
        dest = work_dir / f"input{local_candidate.suffix or '.mp4'}"
        shutil.copy2(local_candidate, dest)
        logger.info("Loaded local video file for attribution: %s", source)
        return dest

    if not source.startswith(("http://", "https://")):
        raise FileNotFoundError(f"Video source is neither an existing file nor a valid URL: {source}")

    # Polite rate limiting before hitting external host
    if rate_limit_sec > 0:
        time.sleep(rate_limit_sec)

    logger.info("Downloading rights-confirmed source for attribution: %s", source)
    out_template = str(work_dir / "input.%(ext)s")
    ydl_opts = {
        "outtmpl": out_template,
        "format": "mp4/bestvideo[ext=mp4]+bestaudio[ext=m4a]/best",
        "merge_output_format": "mp4",
        "noplaylist": True,
        "quiet": True,
        "no_warnings": True,
        "ratelimit": 2_000_000,  # ~2 MB/s polite throttle
        "sleep_interval": 1,
        "max_sleep_interval": 3,
        "retries": 3,
    }

    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(source, download=True)
        filename = ydl.prepare_filename(info)

    result_path = Path(filename)
    if not result_path.exists():
        # Handle merged .mp4 extension
        mp4_fallback = work_dir / "input.mp4"
        if mp4_fallback.exists():
            return mp4_fallback
        raise RuntimeError(f"Download completed but output file not found for {source}")

    return result_path

    from __future__ import annotations

import logging
import statistics
from dataclasses import dataclass
from pathlib import Path

import cv2
from ultralytics import YOLO

logger = logging.getLogger(__name__)

# Singleton model loaded lazily to keep memory low
_MODEL: YOLO | None = None


def _get_model() -> YOLO:
    global _MODEL
    if _MODEL is None:
        _MODEL = YOLO("yolov8n.pt")  # Lightweight nano model (~6 MB)
    return _MODEL


@dataclass
class DetectionSummary:
    median_person_count: int
    frame_width: int
    frame_height: int
    # Normalized union bounding box (0..1) across detected people frames
    union_box: tuple[float, float, float, float] | None


def detect_people(video_path: Path, sample_fps: float = 1.0, conf_threshold: float = 0.35) -> DetectionSummary:
    cap = cv2.VideoCapture(str(video_path))
    if not cap.isOpened():
        raise RuntimeError(f"Failed to open video for detection: {video_path}")

    fps = cap.get(cv2.CAP_PROP_FPS) or 30.0
    width = int(cap.get(cv2.CAP_PROP_FRAME_WIDTH))
    height = int(cap.get(cv2.CAP_PROP_FRAME_HEIGHT))
    step = max(1, int(round(fps / sample_fps)))

    model = _get_model()
    counts: list[int] = []
    min_x, min_y, max_x, max_y = 1.0, 1.0, 0.0, 0.0
    found_any_box = False

    frame_idx = 0
    try:
        while True:
            ret, frame = cap.read()
            if not ret:
                break
            if frame_idx % step == 0:
                results = model.predict(
                    source=frame,
                    classes=[0],  # COCO class 0 = person
                    conf=conf_threshold,
                    verbose=False,
                    device="cpu",
                )
                boxes = results[0].boxes if results else []
                counts.append(len(boxes))
                for box in boxes:
                    x1, y1, x2, y2 = box.xyxyn[0].tolist()
                    min_x = min(min_x, x1)
                    min_y = min(min_y, y1)
                    max_x = max(max_x, x2)
                    max_y = max(max_y, y2)
                    found_any_box = True
            frame_idx += 1
    finally:
        cap.release()

    median_count = int(round(statistics.median(counts))) if counts else 0
    union_box = (min_x, min_y, max_x, max_y) if found_any_box else None
    logger.info(
        "Detected median %d person(s) across %d sampled frames (%dx%d).",
        median_count,
        len(counts),
        width,
        height,
    )
    return DetectionSummary(
        median_person_count=median_count,
        frame_width=width,
        frame_height=height,
        union_box=union_box,
    )
    from __future__ import annotations

import logging
import subprocess
from dataclasses import dataclass
from pathlib import Path

from detect import DetectionSummary

logger = logging.getLogger(__name__)


@dataclass
class ResizePlan:
    target_w: int
    target_h: int
    ratio_label: str
    mode: str  # "smart_crop" | "blur_pad"
    crop_x: int = 0
    crop_y: int = 0
    crop_w: int = 0
    crop_h: int = 0


def choose_target_dimensions(median_person_count: int) -> tuple[int, int, str]:
    """
    1-2 people -> 9:16 (1080x1920)
    3+ people  -> 3:4  (1080x1440)
    0 people   -> default 9:16 (1080x1920)
    """
    if median_person_count >= 3:
        return 1080, 1440, "3:4"
    return 1080, 1920, "9:16"


def build_resize_plan(det: DetectionSummary) -> ResizePlan:
    target_w, target_h, ratio_label = choose_target_dimensions(det.median_person_count)
    target_aspect = target_w / target_h
    src_w, src_h = det.frame_width, det.frame_height
    src_aspect = src_w / src_h

    # Determine largest crop window inside source matching target_aspect
    if src_aspect > target_aspect:
        crop_h = src_h
        crop_w = int(round(src_h * target_aspect))
    else:
        crop_w = src_w
        crop_h = int(round(src_w / target_aspect))

    # Ensure even dimensions for H.264
    crop_w -= crop_w % 2
    crop_h -= crop_h % 2

    if det.union_box is None:
        cx = (src_w - crop_w) // 2
        cy = (src_h - crop_h) // 2
        return ResizePlan(target_w, target_h, ratio_label, "smart_crop", cx, cy, crop_w, crop_h)

    ux1, uy1, ux2, uy2 = det.union_box
    px1, py1 = ux1 * src_w, uy1 * src_h
    px2, py2 = ux2 * src_w, uy2 * src_h
    person_w = px2 - px1
    person_h = py2 - py1

    # If detected people exceed the crop window, use blurred-background padding
    if person_w > crop_w * 0.98 or person_h > crop_h * 0.98:
        return ResizePlan(target_w, target_h, ratio_label, "blur_pad")

    center_x = (px1 + px2) / 2
    center_y = (py1 + py2) / 2
    crop_x = int(max(0, min(src_w - crop_w, round(center_x - crop_w / 2))))
    crop_y = int(max(0, min(src_h - crop_h, round(center_y - crop_h / 2))))
    crop_x -= crop_x % 2
    crop_y -= crop_y % 2

    return ResizePlan(target_w, target_h, ratio_label, "smart_crop", crop_x, crop_y, crop_w, crop_h)


def render_video(input_path: Path, output_path: Path, plan: ResizePlan) -> Path:
    output_path.parent.mkdir(parents=True, exist_ok=True)

    if plan.mode == "smart_crop":
        vf = (
            f"crop={plan.crop_w}:{plan.crop_h}:{plan.crop_x}:{plan.crop_y},"
            f"scale={plan.target_w}:{plan.target_h}:flags=lanczos,"
            f"setsar=1"
        )
        cmd = [
            "ffmpeg", "-y", "-i", str(input_path),
            "-vf", vf,
            "-c:v", "libx264", "-preset", "veryfast", "-crf", "23",
            "-c:a", "aac", "-b:a", "128k",
            "-movflags", "+faststart",
            str(output_path),
        ]
    else:
        fc = (
            f"[0:v]scale={plan.target_w}:{plan.target_h}:force_original_aspect_ratio=increase,"
            f"crop={plan.target_w}:{plan.target_h},boxblur=20:10[bg];"
            f"[0:v]scale={plan.target_w}:{plan.target_h}:force_original_aspect_ratio=decrease[fg];"
            f"[bg][fg]overlay=(W-w)/2:(H-h)/2,setsar=1[out]"
        )
        cmd = [
            "ffmpeg", "-y", "-i", str(input_path),
            "-filter_complex", fc,
            "-map", "[out]", "-map", "0:a?",
            "-c:v", "libx264", "-preset", "veryfast", "-crf", "23",
            "-c:a", "aac", "-b:a", "128k",
            "-movflags", "+faststart",
            str(output_path),
        ]

    logger.info("Running ffmpeg (%s, %s) -> %s", plan.ratio_label, plan.mode, output_path.name)
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode != 0:
        raise RuntimeError(f"ffmpeg failed ({proc.returncode}): {proc.stderr[-500:]}")
    return output_path

    from __future__ import annotations

import logging
import os
import time
from pathlib import Path

import requests

logger = logging.getLogger(__name__)

TOKEN_URL = "https://open.tiktokapis.com/v2/oauth/token/"
INIT_URL = "https://open.tiktokapis.com/v2/post/publish/video/init/"
STATUS_URL = "https://open.tiktokapis.com/v2/post/publish/status/fetch/"

CHUNK_SIZE = 10 * 1024 * 1024  # 10 MB


def _retry(fn, attempts: int = 3, base_delay: float = 2.0):
    last_exc = None
    for i in range(attempts):
        try:
            return fn()
        except Exception as exc:
            last_exc = exc
            sleep_s = base_delay * (2 ** i)
            logger.warning("Attempt %d/%d failed (%s). Retrying in %.1fs...", i + 1, attempts, exc, sleep_s)
            time.sleep(sleep_s)
    raise last_exc  # type: ignore[misc]


class TikTokClient:
    def __init__(self):
        self.client_key = os.environ["TIKTOK_CLIENT_KEY"]
        self.client_secret = os.environ["TIKTOK_CLIENT_SECRET"]
        self.refresh_token = os.environ["TIKTOK_REFRESH_TOKEN"]
        # Unaudited apps MUST use SELF_ONLY; audited apps can set PUBLIC_TO_EVERYONE
        self.privacy_level = os.environ.get("TIKTOK_PRIVACY_LEVEL", "SELF_ONLY")
        self.access_token: str | None = None

    def refresh_access_token(self) -> str:
        def _call():
            resp = requests.post(
                TOKEN_URL,
                headers={"Content-Type": "application/x-www-form-urlencoded"},
                data={
                    "client_key": self.client_key,
                    "client_secret": self.client_secret,
                    "grant_type": "refresh_token",
                    "refresh_token": self.refresh_token,
                },
                timeout=30,
            )
            resp.raise_for_status()
            payload = resp.json()
            if "access_token" not in payload:
                raise RuntimeError(f"TikTok token refresh error: {payload}")
            self.access_token = payload["access_token"]
            return self.access_token

        return _retry(_call)

    def _headers(self) -> dict[str, str]:
        if not self.access_token:
            self.refresh_access_token()
        return {
            "Authorization": f"Bearer {self.access_token}",
            "Content-Type": "application/json; charset=UTF-8",
        }

    def upload_video(self, video_path: Path, caption: str) -> str:
        file_size = video_path.stat().st_size
        total_chunks = max(1, (file_size + CHUNK_SIZE - 1) // CHUNK_SIZE)

        init_body = {
            "post_info": {
                "title": caption[:2200],
                "privacy_level": self.privacy_level,
                "disable_duet": False,
                "disable_comment": False,
                "disable_stitch": False,
            },
            "source_info": {
                "source": "FILE_UPLOAD",
                "video_size": file_size,
                "chunk_size": min(CHUNK_SIZE, file_size),
                "total_chunk_count": total_chunks,
            },
        }

        def _init():
            r = requests.post(INIT_URL, headers=self._headers(), json=init_body, timeout=30)
            r.raise_for_status()
            data = r.json()
            if data.get("error", {}).get("code") != "ok":
                raise RuntimeError(f"TikTok init failed: {data}")
            return data["data"]["publish_id"], data["data"]["upload_url"]

        publish_id, upload_url = _retry(_init)

        with video_path.open("rb") as f:
            for chunk_idx in range(total_chunks):
                chunk = f.read(CHUNK_SIZE)
                start = chunk_idx * CHUNK_SIZE
                end = start + len(chunk) - 1

                def _put_chunk():
                    r = requests.put(
                        upload_url,
                        headers={
                            "Content-Type": "video/mp4",
                            "Content-Length": str(len(chunk)),
                            "Content-Range": f"bytes {start}-{end}/{file_size}",
                        },
                        data=chunk,
                        timeout=120,
                    )
                    r.raise_for_status()

                _retry(_put_chunk)

        logger.info("Uploaded video to TikTok. publish_id=%s", publish_id)
        return publish_id

        from __future__ import annotations

import argparse
import logging
import os
import shutil
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from detect import detect_people
from download import acquire_video
from resize import build_resize_plan, render_video
from sheets import SheetsClient
from tiktok import TikTokClient

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("pipeline")


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def run_pipeline(dry_run: bool = False, max_videos: int = 1) -> None:
    spreadsheet_id = os.environ["GOOGLE_SHEET_ID"]
    sheets = SheetsClient(spreadsheet_id)
    tiktok = None if dry_run else TikTokClient()

    rows = sheets.fetch_pending_rows()
    logger.info("Found %d rights-confirmed pending/scheduled row(s).", len(rows))

    now_utc = datetime.now(timezone.utc)
    processed = 0

    for row in rows:
        if processed >= max_videos:
            break

        # If scheduled in the future, mark as "scheduled" and wait for the due cron run
        if row.scheduled_utc and row.scheduled_utc > now_utc:
            if row.status != "scheduled":
                logger.info(
                    "Row %d is scheduled for %s UTC (not yet due). Marking 'scheduled'.",
                    row.row_number,
                    row.scheduled_utc.isoformat(),
                )
                if not dry_run:
                    sheets.update_row(row.row_number, {"status": "scheduled"})
            continue

        work_dir = Path(tempfile.mkdtemp(prefix=f"tt_row{row.row_number}_"))
        try:
            logger.info("Processing row %d | source=%s", row.row_number, row.video_url)
            input_path = acquire_video(row.video_url, work_dir)
            det = detect_people(input_path)
            plan = build_resize_plan(det)
            output_path = work_dir / "output.mp4"
            render_video(input_path, output_path, plan)

            decision_label = f"{plan.ratio_label} ({plan.mode})"
            if dry_run:
                logger.info(
                    "[DRY-RUN] Row %d ready: persons=%d, decision=%s, caption_len=%d",
                    row.row_number,
                    det.median_person_count,
                    decision_label,
                    len(row.caption),
                )
                processed += 1
                continue

            publish_id = tiktok.upload_video(output_path, row.caption)  # type: ignore[union-attr]
            sheets.update_row(
                row.row_number,
                {
                    "status": "posted",
                    "detected_persons": det.median_person_count,
                    "resize_decision": decision_label,
                    "processed_at": now_iso(),
                    "publish_id": publish_id,
                    "error": "",
                },
            )
            processed += 1
        except Exception as exc:
            logger.exception("Row %d failed: %s", row.row_number, exc)
            if not dry_run:
                sheets.update_row(
                    row.row_number,
                    {
                        "status": "failed",
                        "processed_at": now_iso(),
                        "error": str(exc)[:500],
                    },
                )
        finally:
            shutil.rmtree(work_dir, ignore_errors=True)
            logger.info("Cleaned temp directory for row %d.", row.row_number)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Official TikTok Automation Pipeline")
    parser.add_argument("--dry-run", action="store_true", help="Run everything except the TikTok upload")
    parser.add_argument("--max-videos", type=int, default=1, help="Max videos to process per run")
    args = parser.parse_args()
    run_pipeline(dry_run=args.dry_run, max_videos=args.max_videos)

    import subprocess
from pathlib import Path

from detect import DetectionSummary
from resize import build_resize_plan, render_video


def _make_sample_video(path: Path, width: int = 1920, height: int = 1080) -> Path:
    cmd = [
        "ffmpeg", "-y",
        "-f", "lavfi", "-i", f"testsrc=duration=1:size={width}x{height}:rate=10",
        "-f", "lavfi", "-i", "anullsrc=r=44100:cl=stereo",
        "-shortest",
        "-c:v", "libx264", "-preset", "veryfast", "-c:a", "aac",
        str(path),
    ]
    subprocess.run(cmd, check=True, capture_output=True)
    return path


def _probe_dimensions(path: Path) -> tuple[int, int]:
    cmd = [
        "ffprobe", "-v", "error", "-select_streams", "v:0",
        "-show_entries", "stream=width,height",
        "-of", "csv=s=x:p=0", str(path),
    ]
    out = subprocess.check_output(cmd, text=True).strip()
    w, h = out.split("x")
    return int(w), int(h)


def test_zero_people_defaults_to_9_16(tmp_path: Path):
    src = _make_sample_video(tmp_path / "sample_0.mp4")
    det = DetectionSummary(median_person_count=0, frame_width=1920, frame_height=1080, union_box=None)
    plan = build_resize_plan(det)
    out = render_video(src, tmp_path / "out_0.mp4", plan)
    assert plan.ratio_label == "9:16"
    assert _probe_dimensions(out) == (1080, 1920)


def test_two_people_uses_9_16_smart_crop(tmp_path: Path):
    src = _make_sample_video(tmp_path / "sample_2.mp4")
    det = DetectionSummary(
        median_person_count=2,
        frame_width=1920,
        frame_height=1080,
        union_box=(0.40, 0.20, 0.60, 0.85),
    )
    plan = build_resize_plan(det)
    out = render_video(src, tmp_path / "out_2.mp4", plan)
    assert plan.ratio_label == "9:16"
    assert plan.mode == "smart_crop"
    assert _probe_dimensions(out) == (1080, 1920)


def test_three_plus_people_uses_3_4_blur_pad_when_wide(tmp_path: Path):
    src = _make_sample_video(tmp_path / "sample_4.mp4")
    det = DetectionSummary(
        median_person_count=4,
        frame_width=1920,
        frame_height=1080,
        union_box=(0.05, 0.10, 0.95, 0.90),
    )
    plan = build_resize_plan(det)
    out = render_video(src, tmp_path / "out_4.mp4", plan)
    assert plan.ratio_label == "3:4"
    assert plan.mode == "blur_pad"
    assert _probe_dimensions(out) == (1080, 1440)

    import subprocess
from pathlib import Path

from detect import DetectionSummary
from resize import build_resize_plan, render_video


def _make_sample_video(path: Path, width: int = 1920, height: int = 1080) -> Path:
    cmd = [
        "ffmpeg", "-y",
        "-f", "lavfi", "-i", f"testsrc=duration=1:size={width}x{height}:rate=10",
        "-f", "lavfi", "-i", "anullsrc=r=44100:cl=stereo",
        "-shortest",
        "-c:v", "libx264", "-preset", "veryfast", "-c:a", "aac",
        str(path),
    ]
    subprocess.run(cmd, check=True, capture_output=True)
    return path


def _probe_dimensions(path: Path) -> tuple[int, int]:
    cmd = [
        "ffprobe", "-v", "error", "-select_streams", "v:0",
        "-show_entries", "stream=width,height",
        "-of", "csv=s=x:p=0", str(path),
    ]
    out = subprocess.check_output(cmd, text=True).strip()
    w, h = out.split("x")
    return int(w), int(h)


def test_zero_people_defaults_to_9_16(tmp_path: Path):
    src = _make_sample_video(tmp_path / "sample_0.mp4")
    det = DetectionSummary(median_person_count=0, frame_width=1920, frame_height=1080, union_box=None)
    plan = build_resize_plan(det)
    out = render_video(src, tmp_path / "out_0.mp4", plan)
    assert plan.ratio_label == "9:16"
    assert _probe_dimensions(out) == (1080, 1920)


def test_two_people_uses_9_16_smart_crop(tmp_path: Path):
    src = _make_sample_video(tmp_path / "sample_2.mp4")
    det = DetectionSummary(
        median_person_count=2,
        frame_width=1920,
        frame_height=1080,
        union_box=(0.40, 0.20, 0.60, 0.85),
    )
    plan = build_resize_plan(det)
    out = render_video(src, tmp_path / "out_2.mp4", plan)
    assert plan.ratio_label == "9:16"
    assert plan.mode == "smart_crop"
    assert _probe_dimensions(out) == (1080, 1920)


def test_three_plus_people_uses_3_4_blur_pad_when_wide(tmp_path: Path):
    src = _make_sample_video(tmp_path / "sample_4.mp4")
    det = DetectionSummary(
        median_person_count=4,
        frame_width=1920,
        frame_height=1080,
        union_box=(0.05, 0.10, 0.95, 0.90),
    )
    plan = build_resize_plan(det)
    out = render_video(src, tmp_path / "out_4.mp4", plan)
    assert plan.ratio_label == "3:4"
    assert plan.mode == "blur_pad"
    assert _probe_dimensions(out) == (1080, 1440)

    name: TikTok Automation Pipeline

on:
  schedule:
    - cron: "*/30 * * * *"  # Every 30 minutes
  workflow_dispatch:
    inputs:
      dry_run:
        description: "Run without uploading to TikTok"
        required: false
        default: "true"

concurrency:
  group: tiktok-pipeline
  cancel-in-progress: false

jobs:
  run:
    runs-on: ubuntu-latest
    timeout-minutes: 15
    steps:
      - uses: actions/checkout@v4

      - uses: actions/setup-python@v5
        with:
          python-version: "3.11"
          cache: "pip"

      - name: Install ffmpeg
        run: sudo apt-get update && sudo apt-get install -y --no-install-recommends ffmpeg

      - name: Install Python dependencies
        run: pip install --no-cache-dir -r requirements.txt

      - name: Run pipeline
        env:
          GOOGLE_SHEET_ID: ${{ secrets.GOOGLE_SHEET_ID }}
          GOOGLE_SERVICE_ACCOUNT_JSON: ${{ secrets.GOOGLE_SERVICE_ACCOUNT_JSON }}
          TIKTOK_CLIENT_KEY: ${{ secrets.TIKTOK_CLIENT_KEY }}
          TIKTOK_CLIENT_SECRET: ${{ secrets.TIKTOK_CLIENT_SECRET }}
          TIKTOK_REFRESH_TOKEN: ${{ secrets.TIKTOK_REFRESH_TOKEN }}
          TIKTOK_PRIVACY_LEVEL: ${{ vars.TIKTOK_PRIVACY_LEVEL || 'SELF_ONLY' }}
        run: |
          if [ "${{ github.event.inputs.dry_run }}" = "true" ]; then
            python main.py --dry-run --max-videos 1
          else
            python main.py --max-videos 1
          fi
