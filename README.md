# Airflow Ingestion Pipeline

โปรเจกต์ Apache Airflow สำหรับ **Ingestion Pipeline** ที่รันด้วย Docker โดยมี
**Postgres เป็น container แยกต่างหาก** อยู่ใน repository เดียวกัน ออกแบบให้
**พร้อมสลับไปต่อ Azure SQL ภายนอกในอนาคต** และรองรับ **Azure AD SSO** พร้อม
การจำกัดสิทธิ์ (RBAC) แบบแยกตาม use case ด้วย **tags + per-DAG access control**

---

## คุณสมบัติหลัก (Goals)

- **Docker + Database แยก container**: Airflow (`LocalExecutor`) + Postgres 16 อยู่คนละ container แต่ repo เดียวกัน
- **พร้อมต่อ Azure SQL**: connection ของ metadata DB อ่านจาก env ทั้งหมด สลับได้ด้วย `docker-compose.azuresql.yml` โดยไม่ต้องแก้ไฟล์หลัก
- **Azure AD SSO**: login ผ่าน Azure AD (OAuth2/OIDC) เลือกเปิดผ่าน `AUTH_BACKEND=oauth`
- **สิทธิ์แยกตาม use case**: `IngestionTeam` / `EvaluationTeam` เห็นได้เฉพาะ DAG ของทีมตัวเอง (เช่น `user1` เข้าถึงได้เฉพาะ `ingestion_pipeline` เท่านั้น ไม่เห็น `evaluation_pipeline`) — บังคับใช้จริงด้วย `access_control` รายตัว DAG ส่วน tag ใช้เพื่อจัดกลุ่ม/มองเห็นง่าย
- **DAG จำลองเข้าใจง่าย**: `ingestion_pipeline` และ `evaluation_pipeline`

---

## โครงสร้างโปรเจกต์

```
.
├── docker-compose.yml             # สแตก local: postgres + airflow (init/web/scheduler)
├── docker-compose.azuresql.yml    # override: สลับไปใช้ Azure SQL ภายนอก (อนาคต)
├── Dockerfile                     # image จาก apache/airflow:2.10.5 (+ ODBC Driver 18 แบบ optional)
├── requirements.txt               # providers: fab, postgres, azure, odbc + authlib
├── .env.example                   # ตัวอย่าง environment variables
├── config/
│   └── webserver_config.py        # Azure AD SSO + การ map Azure App Roles -> Airflow roles
├── scripts/
│   ├── bootstrap_rbac.py          # สร้าง custom roles + demo users (idempotent)
│   └── init_postgres/
│       └── 01_init_appdb.sql      # สร้าง database "appdb" ตอน postgres เริ่มครั้งแรก
├── dags/
│   ├── common/__init__.py         # ทำให้ common เป็น importable package
│   ├── common/helpers.py          # helper ร่วม (default_args, fake data, conn id)
│   ├── ingestion_pipeline.py      # DAG จำลอง: extract -> validate -> load
│   └── evaluation_pipeline.py     # DAG จำลอง: fetch -> compute_metrics -> report
└── plugins/                       # (ว่าง) สำหรับ custom plugins
```

---

## เริ่มต้นใช้งาน (Local / โหมด DB)

> ต้องมี Docker + Docker Compose

```bash
# 1) เตรียมไฟล์ env
cp .env.example .env

# 2) แนะนำให้ตั้ง AIRFLOW_UID ให้ตรงกับเครื่อง (Linux/macOS)
echo "AIRFLOW_UID=$(id -u)" >> .env

# 3) (แนะนำ) สร้างคีย์ความปลอดภัยแล้วใส่ลงใน .env
python -c "from cryptography.fernet import Fernet; print('AIRFLOW__CORE__FERNET_KEY='+Fernet.generate_key().decode())"
python -c "import secrets; print('AIRFLOW__WEBSERVER__SECRET_KEY='+secrets.token_hex(32))"

# 4) build + run
docker compose build
docker compose up -d
```

เปิด UI ที่ <http://localhost:8080>

### ผู้ใช้ตัวอย่าง (สร้างอัตโนมัติในโหมด `db` โดย `scripts/bootstrap_rbac.py`)

| Username | Password | Role            | เห็น DAG อะไรได้บ้าง                          |
| -------- | -------- | --------------- | --------------------------------------------- |
| `admin`  | `admin`  | `Admin`         | ทุก DAG                                        |
| `user1`  | `user1`  | `IngestionTeam` | เฉพาะ DAG tag `ingestion` (เช่น `ingestion_pipeline`) |
| `user2`  | `user2`  | `EvaluationTeam`| เฉพาะ DAG tag `evaluation` (เช่น `evaluation_pipeline`) |

> ลอง login เป็น `user1` จะเห็นเฉพาะ `ingestion_pipeline` และ **ไม่เห็น** `evaluation_pipeline`
> ซึ่งตรงตามโจทย์ "user1 เข้าถึงไม่ได้ทุก DAG"

---

## DAG จำลอง

### `ingestion_pipeline` (tags: `ingestion`, `pipeline`)
```
extract  ->  validate  ->  load
```
- `extract`: สร้างข้อมูลดิบปลอม
- `validate`: กรองเรคคอร์ดที่ไม่สมบูรณ์
- `load`: เขียนลงตาราง `ingestion_records` ใน `appdb` ผ่าน connection `app_db`

### `evaluation_pipeline` (tags: `evaluation`, `pipeline`)
```
fetch_ingested_data  ->  compute_metrics  ->  report
```
- อ่านสถิติจาก `ingestion_records` (ถ้าไม่มีจะ fallback เป็นตัวเลขจำลอง)
- คำนวณเมตริก (จำนวน, ความครบถ้วน, ค่าเฉลี่ย, quality gate) แล้วสรุปเป็นรายงานใน log

---

## โมเดลสิทธิ์ (RBAC by Use Case)

แนวคิด: ทีมแต่ละ use case ได้รับ role ที่มีสิทธิ์ UI พื้นฐาน **แต่ไม่มีสิทธิ์ "เห็นทุก DAG"**
จากนั้นแต่ละ DAG จึง "เปิดสิทธิ์เฉพาะทีมของตัวเอง" ผ่าน `access_control`

| Airflow Role     | ได้สิทธิ์ DAG          | Azure App Role        |
| ---------------- | --------------------- | --------------------- |
| `Admin`          | ทุก DAG (อัตโนมัติ)    | `airflow_admin`       |
| `IngestionTeam`  | DAG ที่ `access_control` เปิดให้ (tag `ingestion`) | `airflow_ingestion` |
| `EvaluationTeam` | DAG ที่ `access_control` เปิดให้ (tag `evaluation`) | `airflow_evaluation` |

กลไก:
1. `scripts/bootstrap_rbac.py` สร้าง role ทีมโดย **โคลนสิทธิ์ของ `Viewer` แต่ตัดสิทธิ์ระดับ DAG (`DAGs`, `DAG:*`) ออก** → ทีมใช้งาน UI ได้ แต่ไม่เห็นทุก DAG
2. แต่ละ DAG ระบุ `access_control={"IngestionTeam": {"can_read","can_edit"}}` (หรือ `EvaluationTeam`) → ผู้ใช้เห็นเฉพาะ DAG ของทีมตน

---

## Azure AD SSO (โหมด `oauth`)

1. ใน Azure Portal → **Microsoft Entra ID → App registrations → New registration**
2. ตั้ง **Redirect URI (Web)**: `http://localhost:8080/oauth-authorized/azure` (production เปลี่ยนเป็นโดเมนจริง)
3. เก็บ **Application (client) ID**, **Directory (tenant) ID**, และสร้าง **client secret**
4. ไปที่ **App roles** สร้าง 3 roles (ค่า `Value` ต้องตรงเป๊ะ):
   - `airflow_admin`
   - `airflow_ingestion`
   - `airflow_evaluation`
5. **Enterprise applications → Users and groups** → assign role ให้ผู้ใช้/กลุ่ม (เช่น `user1` → `airflow_ingestion`)
6. ตั้งค่าใน `.env`:
   ```env
   AUTH_BACKEND=oauth
   AZURE_OAUTH_CLIENT_ID=...
   AZURE_OAUTH_CLIENT_SECRET=...
   AZURE_OAUTH_TENANT_ID=...
   ```
7. `docker compose up -d` แล้ว login ผ่านปุ่ม Azure

เมื่อ login สำเร็จ Azure จะส่ง claim `roles` มาใน id_token และ `config/webserver_config.py`
จะ map ไปเป็น Airflow role ตาม `AUTH_ROLES_MAPPING` โดยอัตโนมัติ (sync ทุกครั้งที่ login)

---

## ต่อฐานข้อมูลภายนอกบน Azure (อนาคต)

> **ข้อจำกัดสำคัญของ Airflow**: ตั้งแต่ v2.9 เป็นต้นไป Airflow **ไม่รองรับ Microsoft
> SQL Server เป็น metadata database** อีกต่อไป (รองรับเฉพาะ PostgreSQL / MySQL)
> ดังนั้นการต่อ Azure จึงแยกเป็น 2 ส่วน:
>
> 1. **Metadata DB ของ Airflow** → ใช้ **Azure Database for PostgreSQL (Flexible Server)** (ยังใช้ driver `postgresql+psycopg2` เปลี่ยนแค่ host/credentials)
> 2. **Application/Target DB** (ที่ DAG เขียนข้อมูลลง) → ใช้ **Azure SQL Database** ผ่าน `mssql+pyodbc` + ODBC Driver 18 (Airflow connection id = `app_db`)

ออกแบบให้เปลี่ยนปลายทางได้โดย **ไม่ต้องแก้ไฟล์หลัก** (ผ่าน `docker-compose.azuresql.yml`):

```bash
# 0) build image ให้มี Microsoft ODBC Driver 18 (จำเป็นสำหรับ Azure SQL app DB)
#    และ uncomment บรรทัด pyodbc ใน requirements.txt
INSTALL_MSSQL=true docker compose build

# 1) ตั้งค่าใน .env (ดูตัวอย่างใน .env.example)
#    AZURE_PG_CONN=postgresql+psycopg2://<user>:<pwd>@<server>.postgres.database.azure.com:5432/airflow?sslmode=require
#    AZURE_SQL_APP_CONN=mssql+pyodbc://<user>:<pwd>@<server>.database.windows.net:1433/<db>?driver=ODBC+Driver+18+for+SQL+Server&Encrypt=yes&TrustServerCertificate=no

# 2) รัน init โดย "ข้าม" postgres ในเครื่อง (ใช้ --no-deps)
docker compose -f docker-compose.yml -f docker-compose.azuresql.yml \
  run --no-deps --rm airflow-init

# 3) สตาร์ท web/scheduler แบบ --no-deps เช่นกัน
docker compose -f docker-compose.yml -f docker-compose.azuresql.yml \
  up --no-deps -d airflow-webserver airflow-scheduler
```

> ใช้ `--no-deps` เพราะ `depends_on` ของไฟล์ฐานลบผ่าน override ไม่ได้ (compose merge แบบเพิ่ม)
> การย้าย metadata จึงเป็นแค่การชี้ `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN` ไปที่ Azure PostgreSQL
> ส่วนข้อมูลปลายทางย้ายไป Azure SQL ผ่าน connection `app_db`

---

## หมายเหตุการพัฒนา

- รัน DAG เดี่ยว ๆ เพื่อทดสอบ: `docker compose run --rm airflow-webserver airflow dags test ingestion_pipeline 2024-01-01`
- ดู log: `docker compose logs -f airflow-scheduler`
- ปิดและล้างข้อมูล: `docker compose down -v`

> **หมายเหตุเรื่อง `appdb`**: สคริปต์ `scripts/init_postgres/01_init_appdb.sql` จะรัน
> **เฉพาะตอนสร้าง volume ของ postgres ครั้งแรกเท่านั้น** หากเคยรันสแตกมาก่อนแล้วเพิ่งมาเพิ่มสคริปต์นี้
> ให้สร้าง `appdb` เองด้วย `docker compose exec postgres psql -U airflow -c "CREATE DATABASE appdb;"`
> หรือรีเซ็ตด้วย `docker compose down -v` (ลบข้อมูลทั้งหมด)
