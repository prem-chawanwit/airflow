"""Simulated Ingestion Pipeline DAG.

DAG นี้เป็นตัวอย่าง "ท่อข้อมูล ingestion" แบบจำลอง อ่านง่าย ใช้ TaskFlow API
เล่าเรื่องเป็น 3 ขั้นตอนชัดเจน:

    extract  -> สร้างข้อมูลดิบปลอม
    validate -> ตรวจสอบ/กรองข้อมูลที่ไม่สมบูรณ์
    load     -> เขียนลงฐานข้อมูล Postgres ผ่าน connection id "app_db"

สิทธิ์การเข้าถึงถูกจำกัดด้วย tags + access_control ให้เฉพาะทีม IngestionTeam
(ส่วน Admin จะเห็นทุก DAG โดยอัตโนมัติ จึงไม่ต้องใส่ใน access_control)

การ import PostgresHook ถูกทำไว้ "ภายใน" task เท่านั้น เพื่อให้ DAG ยังคง parse ได้
แม้ในสภาพแวดล้อมที่ยังไม่ได้ติดตั้ง provider ของ Postgres
"""

from __future__ import annotations

import logging
from datetime import datetime

from airflow.decorators import dag, task

from common.helpers import APP_DB_CONN_ID, DEFAULT_ARGS, generate_fake_records

log = logging.getLogger(__name__)


@dag(
    dag_id="ingestion_pipeline",
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["ingestion", "pipeline"],
    # จำกัดสิทธิ์ให้เฉพาะทีม Ingestion (Admin เห็นเองอยู่แล้ว)
    access_control={"IngestionTeam": {"can_read", "can_edit"}},
)
def ingestion_pipeline():
    """ท่อข้อมูล ingestion จำลอง: extract -> validate -> load"""

    @task
    def extract() -> list[dict]:
        """ดึง/สร้างข้อมูลดิบปลอมสำหรับนำเข้า"""
        records = generate_fake_records(n=10)
        log.info("Extracted %d raw records", len(records))
        return records

    @task
    def validate(records: list[dict]) -> list[dict]:
        """ตรวจสอบความถูกต้อง: คัดเฉพาะเรคคอร์ดที่มี value ไม่เป็น None"""
        cleaned = [r for r in records if r.get("value") is not None]
        dropped = len(records) - len(cleaned)
        log.info(
            "Validated records: %d kept, %d dropped (missing value)",
            len(cleaned),
            dropped,
        )
        return cleaned

    @task
    def load(records: list[dict]) -> int:
        """เขียนข้อมูลลง Postgres ผ่าน connection id "app_db"

        import ของ PostgresHook อยู่ภายในฟังก์ชัน และห่อด้วย try/except
        เพื่อให้ DAG ยัง parse ได้แม้ provider ไม่ถูกติดตั้ง
        """
        try:
            from airflow.providers.postgres.hooks.postgres import PostgresHook
        except ImportError as exc:  # provider ยังไม่ถูกติดตั้ง
            log.warning(
                "PostgresHook ไม่พร้อมใช้งาน (%s) - ข้ามขั้นตอน load แบบจำลอง", exc
            )
            return 0

        try:
            hook = PostgresHook(postgres_conn_id=APP_DB_CONN_ID)
            hook.run(
                """
                CREATE TABLE IF NOT EXISTS ingestion_records (
                    id INT,
                    source TEXT,
                    value DOUBLE PRECISION,
                    ingested_at TIMESTAMP
                )
                """
            )
            rows = [
                (r["id"], r["source"], r["value"], r["ingested_at"])
                for r in records
            ]
            hook.insert_rows(
                table="ingestion_records",
                rows=rows,
                target_fields=["id", "source", "value", "ingested_at"],
            )
            log.info("Loaded %d records into ingestion_records", len(rows))
            return len(rows)
        except Exception as exc:  # noqa: BLE001 - log แล้วไม่ให้ DAG พังตอน parse
            log.error("เกิดข้อผิดพลาดระหว่างเขียนข้อมูลลงฐานข้อมูล: %s", exc)
            return 0

    # ผูกลำดับงานผ่านการส่งค่าคืนแบบ TaskFlow: extract -> validate -> load
    load(validate(extract()))


dag = ingestion_pipeline()
