import json
from datetime import datetime
from pathlib import Path
from dagster import (
    asset, 
    MonthlyPartitionsDefinition, 
    AssetExecutionContext, 
    MetadataValue, 
    Output
)

# Import module ingestion từ thư mục utils theo cấu trúc dự án
from dagster_pipeline.utils.ingestion import download_tlc_data

# Định nghĩa vách ngăn (Partition) theo tháng như đã phân tích cho đồ án
taxi_partitions = MonthlyPartitionsDefinition(
    start_date="2025-01-01", 
    end_date="2026-09-01"
)

MANIFEST_FILE = Path("data/raw/manifest.json")

@asset(
    partitions_def=taxi_partitions, 
    group_name="bronze",
    description="Tải dữ liệu Yellow Taxi định dạng Parquet theo tháng từ máy chủ TLC. Lưu trữ Zero-Copy tại bộ nhớ cục bộ."
)
def bronze_yellow_trips(context: AssetExecutionContext) -> Output[str]:
    """
    Asset điều phối quá trình Ingestion dữ liệu Yellow Taxi.
    Sử dụng Monthly Partition để cô lập tài nguyên tải theo từng tháng.
    """
    # 1. Trích xuất thời gian từ partition key hiện hành (Ví dụ: "2025-01-01")
    partition_date_str = context.partition_key
    target_date = datetime.strptime(partition_date_str, "%Y-%m-%d")
    year = target_date.year
    month = target_date.month
    
    context.log.info(f"Kích hoạt tải Partition: {year}-{month:02d}")
    
    # 2. Gọi hàm tải dữ liệu (hàm này đã xử lý ghi đè tệp vật lý để đảm bảo idempotent)
    saved_file_path = download_tlc_data(year, month)
    
    # 3. Exception Handling: Ngắt lỗi chủ động nếu quá trình tải thất bại
    if not saved_file_path:
        raise RuntimeError(
            f"Ingestion thất bại cho partition {partition_date_str}. "
            "Asset sẽ báo đỏ. Bạn có thể Replay lại từ Dagster UI sau khi mạng ổn định."
        )
        
    # 4. Trích xuất Audit Metadata từ manifest.json để hiển thị trên Dagster UI
    file_name = Path(saved_file_path).name
    metadata_output = {
        "partition_key": MetadataValue.text(partition_date_str),
        "file_path": MetadataValue.path(saved_file_path)
    }
    
    if MANIFEST_FILE.exists():
        try:
            with open(MANIFEST_FILE, "r", encoding="utf-8") as f:
                manifest_data = json.load(f)
                
            if file_name in manifest_data:
                file_info = manifest_data[file_name]
                metadata_output.update({
                    "size_mb": MetadataValue.float(file_info.get("size_bytes", 0) / (1024 * 1024)),
                    "md5_hash": MetadataValue.text(file_info.get("md5_hash", "N/A")),
                    "source": MetadataValue.text(file_info.get("source_type", "tlc_yellow_taxi")),
                    "download_timestamp": MetadataValue.text(file_info.get("downloaded_at", ""))
                })
        except json.JSONDecodeError:
            context.log.warning("Không thể đọc định dạng manifest.json, bỏ qua Audit Metadata.")
            
    # 5. Trả kết quả kèm Metadata lên Dagster UI
    return Output(
        value=saved_file_path, 
        metadata=metadata_output
    )