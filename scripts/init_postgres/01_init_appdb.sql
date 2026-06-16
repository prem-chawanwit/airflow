-- ============================================================================
-- สร้าง application/target database "appdb"
-- ไฟล์นี้ถูกรันโดย postgres container ครั้งแรกที่เริ่มทำงาน
-- (ผ่าน /docker-entrypoint-initdb.d) โดยรันในบริบทของ database "airflow"
-- ----------------------------------------------------------------------------
-- หมายเหตุ: CREATE DATABASE ไม่สามารถรันใน DO/transaction block ได้
-- จึงใช้รูปแบบ SELECT ... WHERE NOT EXISTS แล้วตามด้วย \gexec
-- เพื่อให้สร้างเฉพาะเมื่อยังไม่มี (idempotent)
-- ============================================================================

SELECT 'CREATE DATABASE appdb'
WHERE NOT EXISTS (
    SELECT FROM pg_database WHERE datname = 'appdb'
)\gexec

-- หมายเหตุ: ที่นี่สร้างเฉพาะ "ตัว database appdb" เท่านั้น
-- ส่วน schema/table ภายใน appdb ปล่อยให้ ingestion DAG เป็นผู้สร้างเอง
-- (DAG จะเชื่อมต่อผ่าน Airflow connection APP_DB / env AIRFLOW_CONN_APP_DB)
