"""Shared helpers used by both the ingestion and evaluation DAGs.

ตัวช่วยขนาดเล็กที่ใช้ร่วมกัน เช่น ค่า default_args, การสร้างข้อมูลปลอม
และค่าคงที่ connection id ของฐานข้อมูลปลายทาง

หมายเหตุ: โมดูลนี้ตั้งใจให้ไม่มี dependency ภายนอก (ใช้แค่ stdlib)
เพื่อให้ import ได้เสมอแม้ในสภาพแวดล้อมที่ยังไม่ได้ติดตั้ง Airflow providers
"""

from __future__ import annotations

import random
from datetime import datetime, timedelta, timezone

# Connection id ของฐานข้อมูลปลายทาง (ตั้งค่าผ่าน env var AIRFLOW_CONN_APP_DB)
APP_DB_CONN_ID = "app_db"

# ค่า default ของทุก task ใน DAG (เจ้าของงาน + นโยบาย retry)
DEFAULT_ARGS = {
    "owner": "data-platform",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

# แหล่งข้อมูลจำลองที่ใช้สุ่มในข้อมูลปลอม
_FAKE_SOURCES = ["web", "mobile", "api", "batch"]


def generate_fake_records(n: int = 10) -> list[dict]:
    """สร้างเรคคอร์ดข้อมูล ingestion ปลอมจำนวน n รายการ

    แต่ละเรคคอร์ดประกอบด้วย:
      - id: เลขลำดับ (int)
      - source: แหล่งที่มาของข้อมูล (str)
      - value: ค่าตัวเลขแบบ float
      - ingested_at: เวลาที่รับข้อมูลในรูปแบบ ISO string

    ใช้เฉพาะ random + datetime เท่านั้น ไม่มี dependency ภายนอก
    """
    now = datetime.now(timezone.utc)
    records: list[dict] = []
    for i in range(1, n + 1):
        records.append(
            {
                "id": i,
                "source": random.choice(_FAKE_SOURCES),
                "value": round(random.uniform(0.0, 100.0), 2),
                "ingested_at": now.isoformat(),
            }
        )
    return records
