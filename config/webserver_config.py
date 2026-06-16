"""
Airflow Flask-AppBuilder (FAB) webserver configuration.

ไฟล์นี้ถูก mount ไปที่ /opt/airflow/webserver_config.py (AIRFLOW_HOME=/opt/airflow)
และ Airflow webserver จะอ่านค่าจากที่นี่เพื่อกำหนดวิธีการ login + RBAC.

โหมดการ login เลือกผ่าน env var `AUTH_BACKEND`:
  - "db"    : (ค่าเริ่มต้น) ใช้ username/password ที่เก็บในฐานข้อมูล Airflow
              เหมาะกับการพัฒนา/ทดสอบบนเครื่อง local. ผู้ใช้ตัวอย่าง (admin/user1/user2)
              ถูกสร้างโดยสคริปต์ scripts/bootstrap_rbac.py
  - "oauth" : ใช้ Azure AD Single Sign-On (SSO) ผ่าน OAuth2/OIDC

แนวคิดเรื่องสิทธิ์ (RBAC) ของทั้งโปรเจกต์:
  - "Admin"          : เห็น/ใช้ได้ทุก DAG (Azure app role "airflow_admin")
  - "IngestionTeam"  : เห็น/ใช้ได้เฉพาะ DAG ที่ติด tag `ingestion`  (Azure app role "airflow_ingestion")
  - "EvaluationTeam" : เห็น/ใช้ได้เฉพาะ DAG ที่ติด tag `evaluation`  (Azure app role "airflow_evaluation")

การจำกัดสิทธิ์ "รายตัว DAG" ทำผ่าน `access_control` ในไฟล์ DAG แต่ละตัว (ดูแลโดย agent อื่น)
ส่วนไฟล์นี้รับผิดชอบเรื่อง: วิธี login + การ map Azure App Roles -> Airflow roles เท่านั้น
"""

import os

# FAB auth constants — ใช้บอกชนิดของการยืนยันตัวตน
from flask_appbuilder.security.manager import AUTH_DB, AUTH_OAUTH

# ---------------------------------------------------------------------------
# ค่าพื้นฐานของ FAB
# ---------------------------------------------------------------------------
# WTF_CSRF_ENABLED ปล่อยให้ Airflow จัดการ default. เราตั้งเฉพาะส่วนที่จำเป็น.
basedir = os.path.abspath(os.path.dirname(__file__))

# เลือก backend การ login จาก env (ค่าเริ่มต้น = "db")
AUTH_BACKEND = os.environ.get("AUTH_BACKEND", "db").strip().lower()


if AUTH_BACKEND == "oauth":
    # =======================================================================
    # โหมด Azure AD SSO (OAuth2 / OpenID Connect)
    # =======================================================================
    #
    # วิธี register แอปใน Azure AD (ทำครั้งเดียวบน Azure Portal):
    #   1) ไปที่ Azure Portal > Microsoft Entra ID (Azure AD) > App registrations > New registration
    #   2) ตั้งชื่อแอป เช่น "airflow-ingestion-pipeline"
    #   3) Redirect URI (Web):  http://localhost:8080/oauth-authorized/azure
    #      (สำหรับ production เปลี่ยนเป็นโดเมนจริง เช่น https://airflow.example.com/oauth-authorized/azure)
    #   4) เก็บค่า Application (client) ID  -> ใส่ใน env AZURE_OAUTH_CLIENT_ID
    #      เก็บค่า Directory (tenant) ID    -> ใส่ใน env AZURE_OAUTH_TENANT_ID
    #   5) Certificates & secrets > New client secret -> เก็บค่า value -> env AZURE_OAUTH_CLIENT_SECRET
    #   6) App roles > Create app role  สร้าง 3 roles (Value ต้องตรงเป๊ะ):
    #         - airflow_admin       (Allowed member types: Users/Groups)
    #         - airflow_ingestion
    #         - airflow_evaluation
    #   7) Enterprise applications > <แอปของคุณ> > Users and groups > Add user/group
    #      แล้วกำหนด (assign) role ให้ผู้ใช้/กลุ่ม เช่น user1 -> airflow_ingestion
    #   8) API permissions: เพิ่ม Microsoft Graph delegated "openid", "email", "profile" (โดยปกติมีให้แล้ว)
    #
    # เมื่อผู้ใช้ login สำเร็จ Azure จะส่ง claim "roles" (list ของ app role values) มาใน id_token
    # โค้ดด้านล่างจะอ่าน claim นั้นมาเป็น role_keys แล้วให้ AUTH_ROLES_MAPPING แปลงเป็น Airflow role.

    AUTH_TYPE = AUTH_OAUTH

    # อนุญาตให้สร้าง user อัตโนมัติเมื่อ login ผ่าน SSO ครั้งแรก
    AUTH_USER_REGISTRATION = True
    # role เริ่มต้นถ้าหา role อื่นไม่เจอ (Public = แทบไม่มีสิทธิ์อะไร — ปลอดภัยไว้ก่อน)
    AUTH_USER_REGISTRATION_ROLE = "Public"

    # sync role จาก Azure ทุกครั้งที่ login (ถ้าแอดมินเปลี่ยน role บน Azure จะ reflect ทันที)
    AUTH_ROLES_SYNC_AT_LOGIN = True

    # map Azure App Role (value) -> Airflow role(s)
    AUTH_ROLES_MAPPING = {
        "airflow_admin": ["Admin"],
        "airflow_ingestion": ["IngestionTeam"],
        "airflow_evaluation": ["EvaluationTeam"],
    }

    # ค่า env สำหรับเชื่อม Azure AD
    AZURE_OAUTH_CLIENT_ID = os.environ.get("AZURE_OAUTH_CLIENT_ID", "")
    AZURE_OAUTH_CLIENT_SECRET = os.environ.get("AZURE_OAUTH_CLIENT_SECRET", "")
    AZURE_OAUTH_TENANT_ID = os.environ.get("AZURE_OAUTH_TENANT_ID", "")

    # endpoint ของ Azure AD v2.0 (ผูกกับ tenant id)
    _AZURE_AUTHORITY = "https://login.microsoftonline.com/{tenant}".format(
        tenant=AZURE_OAUTH_TENANT_ID
    )

    # โครงสร้าง OAUTH_PROVIDERS ตามรูปแบบมาตรฐานของ FAB สำหรับ Azure
    OAUTH_PROVIDERS = [
        {
            "name": "azure",
            "icon": "fa-windows",
            "token_key": "access_token",
            "remote_app": {
                "client_id": AZURE_OAUTH_CLIENT_ID,
                "client_secret": AZURE_OAUTH_CLIENT_SECRET,
                # api_base_url ของ Microsoft Graph (ใช้ดึงข้อมูลผู้ใช้เพิ่มเติมหากต้องการ)
                "api_base_url": "https://graph.microsoft.com/v1.0/",
                "client_kwargs": {
                    # ขอ scope พื้นฐานของ OIDC ("openid" จำเป็นเพื่อให้ได้ id_token
                    # ซึ่งบรรจุ claim "roles"); เพิ่ม "offline_access" ได้หากต้องการ refresh token
                    "scope": "openid email profile",
                    "resource": AZURE_OAUTH_CLIENT_ID,
                },
                "request_token_url": None,
                "access_token_url": "{authority}/oauth2/v2.0/token".format(
                    authority=_AZURE_AUTHORITY
                ),
                "authorize_url": "{authority}/oauth2/v2.0/authorize".format(
                    authority=_AZURE_AUTHORITY
                ),
                # ใช้ตรวจสอบลายเซ็นของ JWT (id_token)
                "jwks_uri": "{authority}/discovery/v2.0/keys".format(
                    authority=_AZURE_AUTHORITY
                ),
            },
        }
    ]

    # -----------------------------------------------------------------------
    # Custom Security Manager
    # -----------------------------------------------------------------------
    # ใน Airflow 2.10 + apache-airflow-providers-fab, base class ของ security manager
    # อยู่ที่ FabAirflowSecurityManagerOverride. เรา override get_oauth_user_info
    # เพื่อให้แน่ใจว่าดึง claim "roles" (Azure App Roles) มาเป็น role_keys ได้ถูกต้อง.
    #
    # ใช้ try/except กันพลาด: ถ้า import path เปลี่ยนไป จะไม่ทำให้ทั้งไฟล์ import ไม่ได้
    # (assume ปกติว่ามี provider fab ติดตั้งอยู่)
    try:
        from airflow.providers.fab.auth_manager.security_manager.override import (
            FabAirflowSecurityManagerOverride,
        )

        class AzureCustomSecurityManager(FabAirflowSecurityManagerOverride):
            """Security manager ที่อ่าน Azure App Roles จาก id_token อย่างมั่นใจ."""

            def get_oauth_user_info(self, provider, resp):
                # ใช้ implementation มาตรฐานของ FAB ก่อน (รองรับ azure อยู่แล้ว)
                user_info = super().get_oauth_user_info(provider, resp)

                if provider == "azure":
                    # FAB เวอร์ชันส่วนใหญ่ใส่ role_keys มาให้แล้วจากการ decode id_token,
                    # แต่เราเสริมความ robust: ถ้ายังไม่มี role_keys ให้ลอง decode เอง
                    role_keys = user_info.get("role_keys") or []
                    if not role_keys:
                        roles = self._extract_azure_roles(resp)
                        if roles:
                            user_info["role_keys"] = roles
                return user_info

            @staticmethod
            def _extract_azure_roles(resp):
                """อ่าน claim 'roles' จาก id_token โดยไม่ verify ลายเซ็น (อ่าน claim อย่างเดียว)."""
                if not resp:
                    return []
                id_token = resp.get("id_token")
                if not id_token:
                    return []
                try:
                    import jwt  # PyJWT — ติดมากับ Airflow

                    claims = jwt.decode(
                        id_token,
                        options={"verify_signature": False},
                    )
                except Exception:
                    return []
                roles = claims.get("roles", [])
                if isinstance(roles, str):
                    roles = [roles]
                return list(roles) if roles else []

        # ชี้ให้ FAB ใช้ security manager ของเรา
        SECURITY_MANAGER_CLASS = AzureCustomSecurityManager

    except ImportError:
        # degrade gracefully: ถ้า import override base ไม่ได้ ให้ใช้ default ของ Airflow
        # (AUTH_ROLES_MAPPING + AUTH_ROLES_SYNC_AT_LOGIN ก็ยังทำงานกับ default ได้ในกรณีทั่วไป)
        pass

else:
    # =======================================================================
    # โหมด DB (ค่าเริ่มต้น) — ง่ายสำหรับ local dev
    # =======================================================================
    # ใช้ username/password ในฐานข้อมูล. ปิดการสมัครเองเพื่อความปลอดภัย —
    # ผู้ใช้ตัวอย่าง (admin/user1/user2) และ custom roles ถูกสร้างโดย
    # scripts/bootstrap_rbac.py (รันตอน init ของ container).
    AUTH_TYPE = AUTH_DB
    AUTH_USER_REGISTRATION = False
