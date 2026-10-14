import os
import json
import hashlib
import logging
import requests
from typing import Optional, Dict, Any
from pathlib import Path
from datetime import datetime

# Cấu hình logging theo chuẩn output pipeline
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

# Cấu hình đường dẫn thư mục lưu trữ Zero-Copy (Local)
RAW_DIR = Path("data/raw")
MANIFEST_FILE = RAW_DIR / "manifest.json"

def _ensure_dir(path: Path) -> None:
    """Hàm bổ trợ: Đảm bảo thư mục cha của file tồn tại trước khi I/O."""
    path.parent.mkdir(parents=True, exist_ok=True)

def _update_manifest(file_path: Path, source_type: str) -> None:
    """
    Tính toán tính toàn vẹn (MD5 Hash, Byte size) và cập nhật manifest.json.
    Cơ chế Idempotent: Ghi đè key nếu file đã từng được tải xuống trước đó.
    """
    _ensure_dir(MANIFEST_FILE)
    
    # Tính kích thước vật lý
    file_size = file_path.stat().st_size
    
    # Tính MD5 Hash theo luồng chunk để tiết kiệm RAM
    md5_hash = hashlib.md5()
    with open(file_path, "rb") as f:
        for chunk in iter(lambda: f.read(8192), b""):
            md5_hash.update(chunk)
            
    # Load manifest hiện tại (nếu có) để không làm mất lịch sử cũ
    manifest_data = {}
    if MANIFEST_FILE.exists():
        try:
            with open(MANIFEST_FILE, "r", encoding="utf-8") as f:
                manifest_data = json.load(f)
        except json.JSONDecodeError:
            logger.warning("Manifest hiện tại bị hỏng định dạng, khởi tạo lại từ đầu.")
            
    # Cập nhật audit log cho file vừa tải
    manifest_data[file_path.name] = {
        "source_type": source_type,
        "path": str(file_path.as_posix()),
        "size_bytes": file_size,
        "md5_hash": md5_hash.hexdigest(),
        "downloaded_at": datetime.now().isoformat()
    }
    
    # Ghi vật lý xuống đĩa
    with open(MANIFEST_FILE, "w", encoding="utf-8") as f:
        json.dump(manifest_data, f, indent=4)
        
    logger.info(f"[Manifest Audit] Ghi nhận: {file_path.name} | Size: {file_size} bytes | MD5: {md5_hash.hexdigest()}")

def download_tlc_data(year: int, month: int) -> Optional[str]:
    """
    Ingestion: Tải dữ liệu Yellow Taxi định dạng Parquet.
    Sử dụng chunk stream để không tải toàn bộ file vào RAM 8GB.
    """
    month_str = f"{month:02d}"
    file_name = f"yellow_tripdata_{year}-{month_str}.parquet"
    url = f"https://d37ci6vzurychx.cloudfront.net/trip-data/{file_name}"
    
    save_path = RAW_DIR / "taxi" / file_name
    _ensure_dir(save_path)
    
    logger.info(f"[TLC] Bắt đầu streaming dữ liệu: {year}-{month_str} từ {url}")
    
    try:
        # stream=True chặn việc nạp trước (preload) dữ liệu file lớn vào RAM
        response = requests.get(url, stream=True, timeout=30)
        response.raise_for_status() 
        
        with open(save_path, "wb") as f:
            for chunk in response.iter_content(chunk_size=8192):
                if chunk:
                    f.write(chunk)
                    
        logger.info(f"[TLC] Tải hoàn tất: {save_path}")
        _update_manifest(save_path, source_type="tlc_yellow_taxi")
        return str(save_path)
        
    except requests.exceptions.Timeout:
        logger.error(f"[TLC] Mất kết nối (Timeout) khi tải tháng {month_str}/{year}.")
    except requests.exceptions.HTTPError as http_err:
        logger.error(f"[TLC] Lỗi HTTP {http_err.response.status_code}: Không tìm thấy dữ liệu tháng {month_str}/{year}.")
    except requests.exceptions.RequestException as req_err:
        logger.error(f"[TLC] Lỗi mạng nội bộ: {req_err}")
    except Exception as e:
        logger.error(f"[TLC] Biến cố ngoại lệ hệ thống: {e}")
        
    # Cơ chế dọn dẹp (Rollback): Xóa file rác nếu quá trình ghi bị ngắt quãng do lỗi mạng
    if save_path.exists():
        save_path.unlink()
        
    return None

def download_weather_data(start_date: str, end_date: str) -> Optional[str]:
    """
    Ingestion: Gọi REST API Open-Meteo Historical cho tọa độ NYC.
    """
    file_name = f"nyc_weather_{start_date}_to_{end_date}.json"
    save_path = RAW_DIR / "weather" / file_name
    _ensure_dir(save_path)
    
    # Tọa độ khu vực New York City (CBD)
    url = "https://archive-api.open-meteo.com/v1/archive"
    params = {
        "latitude": 40.7128,
        "longitude": -74.0060,
        "start_date": start_date,
        "end_date": end_date,
        "hourly": "temperature_2m,precipitation,wind_speed_10m,weather_code",
        "timezone": "America/New_York"
    }
    
    logger.info(f"[Weather] Gọi API Open-Meteo chu kỳ: {start_date} tới {end_date}")
    
    try:
        response = requests.get(url, params=params, timeout=15)
        response.raise_for_status()
        
        # Dữ liệu API thời tiết trả về dạng JSON gọn nhẹ, nạp trực tiếp qua bộ nhớ
        weather_data = response.json()
        
        with open(save_path, "w", encoding="utf-8") as f:
            json.dump(weather_data, f, indent=4)
            
        logger.info(f"[Weather] Lưu cấu trúc JSON hoàn tất: {save_path}")
        _update_manifest(save_path, source_type="open_meteo_hourly")
        return str(save_path)
        
    except requests.exceptions.Timeout:
        logger.error(f"[Weather] Hệ thống Open-Meteo phản hồi chậm (Timeout) giai đoạn {start_date} - {end_date}.")
    except requests.exceptions.HTTPError as http_err:
        logger.error(f"[Weather] Lỗi HTTP {http_err.response.status_code} từ máy chủ Open-Meteo.")
    except requests.exceptions.RequestException as req_err:
        logger.error(f"[Weather] Mạng gặp sự cố khi tải API: {req_err}")
        
    if save_path.exists():
        save_path.unlink()
        
    return None