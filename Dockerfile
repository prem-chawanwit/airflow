# ==============================================================================
# Airflow Ingestion Pipeline - Custom image
# ฐาน image คือ Airflow ทางการ เพื่อความเข้ากันได้กับ provider ต่าง ๆ
# ==============================================================================
FROM apache/airflow:2.10.5

# --- ติดตั้ง Python dependencies (providers, authlib, ฯลฯ) --------------------
# คัดลอก requirements.txt ก่อนเพื่อใช้ประโยชน์จาก Docker layer cache
COPY requirements.txt /requirements.txt

# ติดตั้งโดยอ้าง "constraints file" ทางการของ Airflow เพื่อ pin เวอร์ชันของ
# providers ให้เข้ากันได้กับ Airflow 2.10.5 พอดี (กัน apache-airflow-providers-fab
# เวอร์ชัน 2.x ที่ต้องใช้ Airflow 3.x และทำให้ build reproducible)
ARG AIRFLOW_VERSION=2.10.5
ARG PYTHON_VERSION=3.12
RUN pip install --no-cache-dir -r /requirements.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

# ==============================================================================
# (อนาคต) Microsoft ODBC Driver 18 สำหรับเชื่อมต่อ Azure SQL ผ่าน mssql+pyodbc
# ------------------------------------------------------------------------------
# ค่าเริ่มต้นคือ false เพื่อให้ build ปกติไม่ต้องเข้าถึง network เพิ่มเติม
# เปิดใช้งานด้วย:  docker build --build-arg INSTALL_MSSQL=true ...
# (docker-compose.yml ส่ง arg นี้ผ่านตัวแปร ${INSTALL_MSSQL})
# ==============================================================================
ARG INSTALL_MSSQL=false

USER root
RUN if [ "${INSTALL_MSSQL}" = "true" ]; then \
        set -eux; \
        apt-get update; \
        apt-get install -y --no-install-recommends curl gnupg apt-transport-https; \
        # เพิ่ม Microsoft package repository (Debian 12 / bookworm ของ image นี้)
        curl -sSL https://packages.microsoft.com/keys/microsoft.asc \
            | gpg --dearmor -o /usr/share/keyrings/microsoft-prod.gpg; \
        curl -sSL https://packages.microsoft.com/config/debian/12/prod.list \
            | tee /etc/apt/sources.list.d/mssql-release.list; \
        apt-get update; \
        # ACCEPT_EULA=Y จำเป็นสำหรับการติดตั้ง msodbcsql18 แบบไม่โต้ตอบ
        ACCEPT_EULA=Y apt-get install -y --no-install-recommends msodbcsql18 unixodbc-dev; \
        apt-get clean; \
        rm -rf /var/lib/apt/lists/*; \
    fi

# กลับมาใช้ user airflow ตามค่ามาตรฐานของ image (ห้ามรันเป็น root)
USER airflow
