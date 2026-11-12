import json
from datetime import datetime
from pathlib import Path
from typing import Dict, Optional

from dagster import (
    asset,
    MonthlyPartitionsDefinition,
    AssetExecutionContext,
    MetadataValue,
    Output,
)

from dagster_pipeline.utils.ingestion import download_tlc_data, download_weather_data

taxi_partitions = MonthlyPartitionsDefinition(
    start_date="2025-01-01",
    end_date="2026-09-01",  # mốc loại trừ: partition cuối là 2026-08
)

MANIFEST_FILE = Path("data/raw/manifest.json")

WEATHER_START = "2025-01-01"
WEATHER_END = "2026-08-31"


def _manifest_metadata(context: AssetExecutionContext, saved_file_path: str) -> Dict:
    """Lấy audit metadata của file từ manifest.json để hiển thị trên Dagster UI."""
    metadata: Dict = {"file_path": MetadataValue.path(saved_file_path)}

    if not MANIFEST_FILE.exists():
        context.log.warning("Không tìm thấy manifest.json, bỏ qua Audit Metadata.")
        return metadata

    try:
        with open(MANIFEST_FILE, "r", encoding="utf-8") as f:
            manifest_data = json.load(f)
    except json.JSONDecodeError:
        context.log.warning("Không đọc được manifest.json, bỏ qua Audit Metadata.")
        return metadata

    info: Optional[Dict] = manifest_data.get(Path(saved_file_path).name)
    if not info:
        context.log.warning("File chưa có trong manifest, bỏ qua Audit Metadata.")
        return metadata

    metadata["size_mb"] = MetadataValue.float(round(info.get("size_bytes", 0) / (1024 * 1024), 3))
    metadata["md5_hash"] = MetadataValue.text(info.get("md5_hash", "N/A"))
    metadata["source"] = MetadataValue.text(info.get("source_type", ""))
    metadata["download_timestamp"] = MetadataValue.text(info.get("downloaded_at", ""))

    if "duration_s" in info:
        metadata["duration_s"] = MetadataValue.float(info["duration_s"])
    if "throughput_mb_s" in info:
        metadata["throughput_mb_s"] = MetadataValue.float(info["throughput_mb_s"])
    if "size_verified" in info:
        metadata["size_verified"] = MetadataValue.bool(info["size_verified"])
    if "row_count" in info:
        metadata["row_count"] = MetadataValue.int(info["row_count"])
    if "null_value_count" in info:
        metadata["null_value_count"] = MetadataValue.int(info["null_value_count"])

    return metadata


@asset(
    partitions_def=taxi_partitions,
    group_name="bronze",
    description="Tải dữ liệu Yellow Taxi (Parquet) theo tháng từ TLC, lưu file thô cục bộ.",
)
def bronze_yellow_trips(context: AssetExecutionContext) -> Output[str]:
    partition_date_str = context.partition_key
    target_date = datetime.strptime(partition_date_str, "%Y-%m-%d")

    context.log.info(f"Kích hoạt tải partition: {target_date.year}-{target_date.month:02d}")

    # download_tlc_data có thể raise ValueError (lệch kích thước) -> asset tự báo đỏ
    saved_file_path = download_tlc_data(target_date.year, target_date.month)

    if not saved_file_path:
        raise RuntimeError(
            f"Ingestion thất bại cho partition {partition_date_str}. "
            "Có thể Replay từ Dagster UI sau khi mạng ổn định."
        )

    metadata = {"partition_key": MetadataValue.text(partition_date_str)}
    metadata.update(_manifest_metadata(context, saved_file_path))
    return Output(value=saved_file_path, metadata=metadata)


@asset(
    group_name="bronze",
    description="Tải dữ liệu thời tiết theo giờ (Open-Meteo Historical API) cho NYC, toàn bộ giai đoạn 01/2025-08/2026.",
)
def bronze_weather(context: AssetExecutionContext) -> Output[str]:
    context.log.info(f"Gọi Open-Meteo: {WEATHER_START} -> {WEATHER_END}")

    saved_file_path = download_weather_data(WEATHER_START, WEATHER_END)

    if not saved_file_path:
        raise RuntimeError(
            "Ingestion thời tiết thất bại. Có thể Materialize lại từ Dagster UI."
        )

    metadata = {
        "date_range": MetadataValue.text(f"{WEATHER_START} -> {WEATHER_END}"),
    }
    metadata.update(_manifest_metadata(context, saved_file_path))
    return Output(value=saved_file_path, metadata=metadata)