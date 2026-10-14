import os
from dotenv import load_dotenv
from dagster import Definitions, load_assets_from_modules
from dagster_duckdb import DuckDBResource
from dagster_pipeline.assets import bronze_assets

# 1. Đọc biến môi trường từ file .env vào os.environ
load_dotenv()

# 2. Load các asset tải file Parquet
all_bronze_assets = load_assets_from_modules([bronze_assets])

# 3. Lấy token trực tiếp từ biến môi trường để cấu hình kết nối
motherduck_token = os.getenv("MOTHERDUCK_TOKEN", "")

motherduck_resource = DuckDBResource(
    database=f"md:?motherduck_token={motherduck_token}"
)

# 4. Đóng gói Definitions cho Dagster
defs = Definitions(
    assets=all_bronze_assets,
    resources={
        "duckdb": motherduck_resource,
    }
)