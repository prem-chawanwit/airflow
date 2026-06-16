"""Simulated Evaluation Pipeline DAG.

DAG นี้เป็นตัวอย่าง "ท่อประเมินผล" แบบจำลอง ซึ่งในเชิงแนวคิดจะทำงาน
ต่อจากผลลัพธ์ของ ingestion_pipeline (อ่านข้อมูลจากตาราง ingestion_records)

เล่าเรื่องเป็น 3 ขั้นตอน:

    fetch_ingested_data -> อ่านจำนวน/ตัวอย่างข้อมูลจาก Postgres (conn id "app_db")
    compute_metrics     -> คำนวณเมตริกอย่างง่าย (จำนวน, ความครบถ้วน, ค่าเฉลี่ย, quality gate)
    report              -> สรุปผลการประเมินออกมาเป็นรายงานใน log

สิทธิ์การเข้าถึงถูกจำกัดด้วย tags + access_control ให้เฉพาะทีม EvaluationTeam
(ส่วน Admin จะเห็นทุก DAG โดยอัตโนมัติ จึงไม่ต้องใส่ใน access_control)

หากยังไม่มีตาราง/provider จะ fallback ไปใช้ตัวเลขจำลองพร้อมเขียน warning
"""

from __future__ import annotations

import logging
import random
from datetime import datetime

from airflow.decorators import dag, task

from common.helpers import APP_DB_CONN_ID, DEFAULT_ARGS

log = logging.getLogger(__name__)


@dag(
    dag_id="evaluation_pipeline",
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["evaluation", "pipeline"],
    # จำกัดสิทธิ์ให้เฉพาะทีม Evaluation (Admin เห็นเองอยู่แล้ว)
    access_control={"EvaluationTeam": {"can_read", "can_edit"}},
)
def evaluation_pipeline():
    """ท่อประเมินผลจำลอง: fetch_ingested_data -> compute_metrics -> report"""

    @task
    def fetch_ingested_data() -> dict:
        """อ่านสถิติจากตาราง ingestion_records ผ่าน connection id "app_db"

        import ของ PostgresHook อยู่ภายในฟังก์ชัน และห่อด้วย try/except
        ถ้าตาราง/provider ไม่พร้อมใช้งาน จะ fallback เป็นตัวเลขจำลอง
        """
        try:
            from airflow.providers.postgres.hooks.postgres import PostgresHook

            hook = PostgresHook(postgres_conn_id=APP_DB_CONN_ID)
            count = hook.get_first("SELECT COUNT(*) FROM ingestion_records")[0]
            non_null = hook.get_first(
                "SELECT COUNT(*) FROM ingestion_records WHERE value IS NOT NULL"
            )[0]
            mean_value = hook.get_first(
                "SELECT AVG(value) FROM ingestion_records"
            )[0]
            log.info("Fetched real stats from ingestion_records: count=%s", count)
            return {
                "record_count": int(count),
                "non_null_count": int(non_null),
                "mean_value": float(mean_value) if mean_value is not None else 0.0,
                "simulated": False,
            }
        except Exception as exc:  # noqa: BLE001 - fallback เป็นตัวเลขจำลอง
            log.warning(
                "ไม่สามารถอ่านข้อมูลจริงจากฐานข้อมูล (%s) - ใช้ตัวเลขจำลองแทน",
                exc,
            )
            record_count = random.randint(50, 100)
            non_null_count = record_count - random.randint(0, 5)
            return {
                "record_count": record_count,
                "non_null_count": non_null_count,
                "mean_value": round(random.uniform(0.0, 100.0), 2),
                "simulated": True,
            }

    @task
    def compute_metrics(stats: dict) -> dict:
        """คำนวณเมตริกอย่างง่ายจากสถิติที่ได้มา

        หมายเหตุ: ในเส้นทาง REAL ขั้นตอน validate() ของ ingestion ได้กรอง value=None
        ออกไปแล้ว ดังนั้น completeness_ratio ของข้อมูลจริงมักจะเป็น 1.0 เสมอ
        (ตัวเลข < 1.0 จะเห็นได้จากเส้นทาง SIMULATED ที่จงใจสุ่มให้มี null) —
        เก็บไว้เพื่อสาธิตรูปแบบ quality gate ให้เข้าใจง่าย
        """
        record_count = stats.get("record_count", 0)
        non_null_count = stats.get("non_null_count", 0)
        completeness_ratio = (
            round(non_null_count / record_count, 4) if record_count else 0.0
        )
        # ประตูคุณภาพ: ต้องมีข้อมูลและความครบถ้วน >= 0.9
        quality_gate = record_count > 0 and completeness_ratio >= 0.9
        metrics = {
            "record_count": record_count,
            "completeness_ratio": completeness_ratio,
            "mean_value": round(float(stats.get("mean_value", 0.0)), 2),
            "quality_gate": quality_gate,
            "simulated": stats.get("simulated", False),
        }
        log.info("Computed metrics: %s", metrics)
        return metrics

    @task
    def report(metrics: dict) -> dict:
        """สรุปผลการประเมินออกมาเป็นรายงานใน log (และ push ขึ้น XCom ผ่าน return)"""
        gate = "PASS" if metrics.get("quality_gate") else "FAIL"
        source = "SIMULATED" if metrics.get("simulated") else "REAL"
        log.info(
            "\n"
            "===== Evaluation Report (%s data) =====\n"
            "  record_count       : %s\n"
            "  completeness_ratio : %s\n"
            "  mean_value         : %s\n"
            "  quality_gate       : %s\n"
            "========================================",
            source,
            metrics.get("record_count"),
            metrics.get("completeness_ratio"),
            metrics.get("mean_value"),
            gate,
        )
        return metrics

    # ผูกลำดับงานผ่านการส่งค่าคืนแบบ TaskFlow
    report(compute_metrics(fetch_ingested_data()))


evaluation_pipeline_dag = evaluation_pipeline()
