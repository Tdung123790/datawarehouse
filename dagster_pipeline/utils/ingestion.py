import os
import json
import hashlib
import logging
import time
import requests
from typing import Optional, Dict, Any
from pathlib import Path
from datetime import datetime, date

from filelock import FileLock

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

RAW_DIR = Path("data/raw")
MANIFEST_FILE = RAW_DIR / "manifest.json"
MANIFEST_LOCK = RAW_DIR / "manifest.json.lock"


def _ensure_dir(path: Path) -> None:
    """Đảm bảo thư mục cha của file tồn tại trước khi I/O."""
    path.parent.mkdir(parents=True, exist_ok=True)


def _tmp_path(final_path: Path) -> Path:
    """Tên tệp tạm: <tên tệp>.part, cùng thư mục để os.replace là thao tác nguyên tử."""
    return final_path.with_name(final_path.name + ".part")


def _cleanup(path: Path) -> None:
    """Xóa tệp nếu tồn tại (chỉ dùng cho tệp tạm)."""
    if path.exists():
        path.unlink()


def _update_manifest(
    file_path: Path,
    source_type: str,
    duration_s: Optional[float] = None,
    expected_size_bytes: Optional[int] = None,
    size_verified: Optional[bool] = None,
    extra: Optional[Dict[str, Any]] = None,
) -> None:
    """
    Tính size + MD5 và cập nhật manifest.json (idempotent: ghi đè key cũ).
    Dùng file lock vì backfill chạy nhiều partition song song.
    """
    _ensure_dir(MANIFEST_FILE)

    file_size = file_path.stat().st_size

    md5_hash = hashlib.md5()
    with open(file_path, "rb") as f:
        for chunk in iter(lambda: f.read(8192), b""):
            md5_hash.update(chunk)

    entry: Dict[str, Any] = {
        "source_type": source_type,
        "path": str(file_path.as_posix()),
        "size_bytes": file_size,
        "md5_hash": md5_hash.hexdigest(),
        "downloaded_at": datetime.now().astimezone().isoformat(),
    }
    if duration_s is not None:
        entry["duration_s"] = duration_s
        if duration_s > 0:
            entry["throughput_mb_s"] = round(file_size / (1024 * 1024) / duration_s, 2)
    if expected_size_bytes is not None:
        entry["expected_size_bytes"] = expected_size_bytes
    if size_verified is not None:
        entry["size_verified"] = size_verified
    if extra:
        entry.update(extra)

    with FileLock(str(MANIFEST_LOCK), timeout=30):
        manifest_data: Dict[str, Any] = {}
        if MANIFEST_FILE.exists():
            try:
                with open(MANIFEST_FILE, "r", encoding="utf-8") as f:
                    manifest_data = json.load(f)
            except json.JSONDecodeError:
                logger.warning("Manifest hiện tại bị hỏng định dạng, khởi tạo lại từ đầu.")

        manifest_data[file_path.name] = entry

        tmp_manifest = MANIFEST_FILE.with_suffix(".tmp")
        with open(tmp_manifest, "w", encoding="utf-8") as f:
            json.dump(manifest_data, f, indent=4)
        os.replace(tmp_manifest, MANIFEST_FILE)

    logger.info(
        f"[Manifest] {file_path.name} | {file_size} bytes | MD5: {entry['md5_hash']}"
        + (f" | {duration_s}s" if duration_s is not None else "")
    )


def download_tlc_data(year: int, month: int) -> Optional[str]:
    """
    Tải Yellow Taxi Parquet theo streaming (8 KB/khối) vào tệp tạm *.part.
    - Lệch Content-Length: xóa tệp tạm, raise ValueError. Tệp chính thức (nếu có) giữ nguyên.
    - Lỗi mạng/HTTP: xóa tệp tạm, trả None (asset báo đỏ). Tệp chính thức giữ nguyên.
    - Chỉ khi qua kiểm tra mới os.replace tệp tạm thành tệp chính thức và cập nhật manifest.
    """
    month_str = f"{month:02d}"
    file_name = f"yellow_tripdata_{year}-{month_str}.parquet"
    url = f"https://d37ci6vzurychx.cloudfront.net/trip-data/{file_name}x"

    save_path = RAW_DIR / "taxi" / file_name
    tmp_path = _tmp_path(save_path)
    _ensure_dir(save_path)
    _cleanup(tmp_path)  # dọn tệp tạm còn sót lại từ lần chạy bị ngắt

    logger.info(f"[TLC] Bắt đầu streaming: {year}-{month_str} từ {url}")

    try:
        start = time.perf_counter()

        with requests.get(
            url, stream=True, timeout=30, headers={"Accept-Encoding": "identity"}
        ) as response:
            response.raise_for_status()

            content_length = response.headers.get("Content-Length")
            expected_size = int(content_length) if content_length and content_length.isdigit() else None

            with open(tmp_path, "wb") as f:
                for chunk in response.iter_content(chunk_size=8192):
                    if chunk:
                        f.write(chunk)

        duration_s = round(time.perf_counter() - start, 2)
        actual_size = tmp_path.stat().st_size

        if expected_size is not None:
            if actual_size != expected_size:
                raise ValueError(
                    f"File size mismatch: expected {expected_size} bytes, "
                    f"got {actual_size} bytes ({file_name})"
                )
            size_verified = True
        else:
            logger.warning(f"[TLC] {file_name}: server không trả Content-Length, bỏ qua kiểm tra kích thước.")
            size_verified = False

        os.replace(tmp_path, save_path)  # nguyên tử: tệp cũ chỉ bị thay khi tệp mới đã hợp lệ

        logger.info(f"[TLC] Tải hoàn tất: {save_path} ({actual_size} bytes, {duration_s}s)")
        _update_manifest(
            save_path,
            source_type="tlc_yellow_taxi",
            duration_s=duration_s,
            expected_size_bytes=expected_size,
            size_verified=size_verified,
        )
        return str(save_path)

    except ValueError as val_err:
        logger.error(f"[TLC] {val_err}")
        _cleanup(tmp_path)
        raise
    except requests.exceptions.Timeout:
        logger.error(f"[TLC] Timeout khi tải tháng {month_str}/{year}.")
    except requests.exceptions.HTTPError as http_err:
        logger.error(f"[TLC] Lỗi HTTP {http_err.response.status_code}: tháng {month_str}/{year}.")
    except requests.exceptions.RequestException as req_err:
        logger.error(f"[TLC] Lỗi mạng: {req_err}")
    except Exception as e:
        logger.error(f"[TLC] Lỗi không xác định: {e}")

    _cleanup(tmp_path)  # chỉ xóa tệp tạm, không đụng tệp chính thức
    return None


def download_weather_data(start_date: str, end_date: str) -> Optional[str]:
    """
    Gọi Open-Meteo Historical API cho NYC. Kiểm tra số dòng và số giá trị null trước khi lưu.
    Ghi vào tệp tạm rồi os.replace, cùng cơ chế với tải TLC.
    """
    file_name = f"nyc_weather_{start_date}_to_{end_date}.json"
    save_path = RAW_DIR / "weather" / file_name
    tmp_path = _tmp_path(save_path)
    _ensure_dir(save_path)
    _cleanup(tmp_path)

    url = "https://archive-api.open-meteo.com/v1/archive"
    params = {
        "latitude": 40.7128,
        "longitude": -74.0060,
        "start_date": start_date,
        "end_date": end_date,
        "hourly": "temperature_2m,precipitation,wind_speed_10m,weather_code",
        "timezone": "America/New_York",
    }

    logger.info(f"[Weather] Gọi Open-Meteo: {start_date} -> {end_date}")

    try:
        start = time.perf_counter()
        response = requests.get(url, params=params, timeout=60)
        response.raise_for_status()
        weather_data = response.json()
        duration_s = round(time.perf_counter() - start, 2)

        hourly = weather_data.get("hourly", {})
        times = hourly.get("time", [])
        n_days = (date.fromisoformat(end_date) - date.fromisoformat(start_date)).days + 1
        expected_rows = n_days * 24

        if len(times) != expected_rows:
            raise ValueError(
                f"Weather row count mismatch: expected {expected_rows}, got {len(times)}"
            )

        null_count = sum(
            1
            for key, values in hourly.items()
            if key != "time"
            for v in values
            if v is None
        )

        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(weather_data, f, indent=4)
        os.replace(tmp_path, save_path)

        _update_manifest(
            save_path,
            source_type="open_meteo_hourly",
            duration_s=duration_s,
            extra={"row_count": len(times), "null_value_count": null_count},
        )
        return str(save_path)

    except ValueError as val_err:
        logger.error(f"[Weather] {val_err}")
        _cleanup(tmp_path)
        raise
    except requests.exceptions.Timeout:
        logger.error(f"[Weather] Timeout giai đoạn {start_date} - {end_date}.")
    except requests.exceptions.HTTPError as http_err:
        logger.error(f"[Weather] Lỗi HTTP {http_err.response.status_code} từ Open-Meteo.")
    except requests.exceptions.RequestException as req_err:
        logger.error(f"[Weather] Lỗi mạng: {req_err}")
    except Exception as e:
        logger.error(f"[Weather] Lỗi không xác định: {e}")

    _cleanup(tmp_path)
    return None