"""Sinh dữ liệu nguồn A và chuẩn bị dữ liệu nguồn B để phát lại.

Kết quả của mỗi nguồn: mỗi ngày mô phỏng một file Parquet nén zstd tại
`<thư mục nguồn>/day=YYYY-MM-DD/data.parquet`, xếp theo thời điểm giao dịch, gồm các trường
của bản tin cùng cột nhãn (bộ phát lại tách nhãn ra luồng phản hồi).
"""

from datetime import timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from fraud_lambda.config import SIM_START


def day_file(out_dir: Path, day: int) -> Path:
    """File của ngày mô phỏng thứ `day` (tính từ 0)."""
    return out_dir / f"day={(SIM_START + timedelta(days=day)).date()}" / "data.parquet"


def write_day(table: pa.Table, path: Path) -> None:
    """Ghi file tạm rồi đổi tên, nên file đã tồn tại luôn là file đã ghi xong."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    pq.write_table(table, tmp, compression="zstd")
    tmp.replace(path)
