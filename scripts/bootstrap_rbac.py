#!/usr/bin/env python3
"""
Bootstrap RBAC สำหรับโปรเจกต์ Airflow Ingestion Pipeline.

รันภายใน Airflow container ตอน init:
    python /opt/airflow/scripts/bootstrap_rbac.py

สคริปต์นี้ทำงาน idempotent (รันซ้ำกี่ครั้งก็ปลอดภัย) และมีหน้าที่:
  1) สร้าง custom roles "IngestionTeam" และ "EvaluationTeam" ถ้ายังไม่มี
  2) ให้สิทธิ์ UI พื้นฐาน (read-only) แก่ทั้งสอง role โดย "โคลน" permission ของ
     role "Viewer" ที่มีอยู่แล้ว แต่ "ตัด" สิทธิ์ที่ผูกกับ resource (view_menu)
     ชื่อ "DAGs" หรือที่ขึ้นต้นด้วย "DAG:" ออก
        -> ทำให้ทีมเห็นหน้า UI (เว็บ, docs, profile, เมนู browse) ได้ตามปกติ
           แต่ "ไม่ได้สิทธิ์ดูทุก DAG แบบ global"
        -> นี่คือกลไกสำคัญที่ทำให้ access_control รายตัว DAG ของแต่ละทีมมีผลจริง
  3) เฉพาะเมื่อ AUTH_BACKEND == "db": สร้าง demo users สำหรับทดสอบ local
        admin / admin -> Admin
        user1 / user1 -> IngestionTeam  (เห็นเฉพาะ DAG tag ingestion เท่านั้น)
        user2 / user2 -> EvaluationTeam (เห็นเฉพาะ DAG tag evaluation เท่านั้น)

หมายเหตุเรื่อง API: ใช้ Flask-AppBuilder Security Manager (sm) ของ Airflow 2.10
และเขียนแบบ defensive เพราะชื่อ method อาจต่างกันเล็กน้อยระหว่างเวอร์ชัน.
"""

import os
import sys
import logging

logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
log = logging.getLogger("bootstrap_rbac")

# ชื่อ custom roles ของทีม
TEAM_ROLES = ["IngestionTeam", "EvaluationTeam"]

# demo users (ใช้เฉพาะโหมด db) -> (username, first, last, role_name, password)
DEMO_USERS = [
    ("admin", "Admin", "User", "Admin", "admin"),
    ("user1", "Ingestion", "User", "IngestionTeam", "user1"),
    ("user2", "Evaluation", "User", "EvaluationTeam", "user2"),
]


# resource (view_menu) ระดับ "ภาพรวมทุก DAG" ที่ต้องตัดออกจาก base perms ของทีม
# เพื่อไม่ให้ทีมเห็น/แจกแจง DAG ของทีมอื่นผ่านหน้า aggregate เหล่านี้
# (DAG Dependencies / Datasets / Cluster Activity ใน Airflow 2.10 ไม่ได้กรองราย DAG)
_GLOBAL_DAG_VIEWS = {
    "DAGs",
    "DAG Dependencies",
    "Datasets",
    "Dataset",
    "Cluster Activity",
}


def _is_dag_resource(resource_name):
    """True ถ้า resource (view_menu) เป็นสิทธิ์ระดับ DAG/aggregate ที่เราต้องการตัดออก."""
    if not resource_name:
        return False
    return resource_name in _GLOBAL_DAG_VIEWS or resource_name.startswith("DAG:")


def _permission_resource_name(perm):
    """ดึงชื่อ resource (view_menu) จาก permission_view object แบบ defensive."""
    view_menu = getattr(perm, "view_menu", None)
    if view_menu is not None and getattr(view_menu, "name", None):
        return view_menu.name
    # fallback สำหรับชื่อ attribute ที่ต่างกันในบางเวอร์ชัน
    resource = getattr(perm, "resource", None)
    if resource is not None and getattr(resource, "name", None):
        return resource.name
    return None


def _add_permission_to_role(sm, role, perm):
    """เพิ่ม permission ให้ role แบบ defensive (รองรับหลาย API)."""
    # 1) API ที่เสถียรใน Airflow 2.10 FAB
    if hasattr(sm, "add_permission_to_role"):
        sm.add_permission_to_role(role, perm)
        return
    # 2) ชื่อเก่า
    if hasattr(sm, "add_permission_role"):
        sm.add_permission_role(role, perm)
        return
    # 3) fallback: แก้ list permissions ของ role ตรง ๆ แล้ว commit เอง
    if perm not in role.permissions:
        role.permissions.append(perm)
        sm.get_session.commit()


def _get_role_permissions(role):
    """คืน list ของ permission objects ของ role แบบ defensive."""
    return list(getattr(role, "permissions", []) or [])


def ensure_team_roles(sm):
    """สร้าง/อัปเดต custom roles ของทีม พร้อมให้สิทธิ์ UI พื้นฐาน (ตัด DAG ออก)."""
    # บังคับ sync default roles/permissions ก่อน เพื่อให้แน่ใจว่า "Viewer" ถูก
    # populate สิทธิ์ครบแล้ว ไม่ว่าจะรันหลัง db migrate ในจังหวะใด (กันกรณี clone
    # ได้สิทธิ์ไม่ครบเพราะ timing)
    try:
        sm.sync_roles()
    except Exception as exc:  # pragma: no cover - defensive
        log.warning("sm.sync_roles() ล้มเหลว/ข้าม: %s", exc)

    # หา role "Viewer" ที่เป็น baseline ของสิทธิ์ read-only UI
    viewer = sm.find_role("Viewer")
    if viewer is None:
        log.warning(
            "ไม่พบ role 'Viewer' — ทีมจะถูกสร้างแต่ยังไม่มี base UI permissions "
            "(Airflow อาจยังไม่ sync roles เริ่มต้น; ลองรัน 'airflow db init/migrate' ก่อน)"
        )
        viewer_perms = []
    else:
        viewer_perms = _get_role_permissions(viewer)

    # กรองเฉพาะ permission ที่ไม่ใช่ระดับ DAG
    base_perms = [
        p for p in viewer_perms if not _is_dag_resource(_permission_resource_name(p))
    ]

    for role_name in TEAM_ROLES:
        role = sm.find_role(role_name)
        if role is None:
            role = sm.add_role(role_name)
            log.info("created role: %s", role_name)
        else:
            log.info("role already exists: %s", role_name)

        existing = set(_get_role_permissions(role))
        added = 0
        for perm in base_perms:
            if perm not in existing:
                _add_permission_to_role(sm, role, perm)
                added += 1
        log.info(
            "role %s: base UI permissions = %d (added %d, DAG-level perms excluded)",
            role_name,
            len(base_perms),
            added,
        )

    # commit เผื่อ backend บางตัวไม่ auto-commit ใน add_permission_to_role
    try:
        sm.get_session.commit()
    except Exception as exc:  # pragma: no cover - defensive
        log.debug("commit after role perms skipped/failed: %s", exc)


def ensure_demo_users(sm):
    """สร้าง demo users (idempotent) — เฉพาะโหมด db เท่านั้น."""
    for username, first, last, role_name, password in DEMO_USERS:
        existing = sm.find_user(username=username)
        if existing is not None:
            log.info("user already exists: %s (role=%s)", username, role_name)
            continue

        role = sm.find_role(role_name)
        if role is None:
            log.warning(
                "ข้ามการสร้าง user '%s' เพราะหา role '%s' ไม่เจอ", username, role_name
            )
            continue

        user = sm.add_user(
            username=username,
            first_name=first,
            last_name=last,
            email="%s@example.com" % username,
            role=role,
            password=password,
        )
        if user:
            log.info("created user: %s / %s  (role=%s)", username, password, role_name)
        else:
            log.error("failed to create user: %s", username)


def main():
    auth_backend = os.environ.get("AUTH_BACKEND", "db").strip().lower()
    log.info("AUTH_BACKEND = %s", auth_backend)

    # import แบบ lazy เพื่อให้ py_compile ผ่านแม้ยังไม่มี Airflow context
    from airflow.www.app import cached_app

    app = cached_app()
    sm = app.appbuilder.sm

    with app.app_context():
        # 1) custom roles + base permissions (ทำเสมอ ทั้งโหมด db และ oauth)
        ensure_team_roles(sm)

        # 2) demo users — เฉพาะโหมด db เท่านั้น
        if auth_backend == "db":
            ensure_demo_users(sm)
        else:
            log.info(
                "ข้ามการสร้าง demo users (AUTH_BACKEND=%s) — ผู้ใช้จะถูกสร้างผ่าน Azure SSO",
                auth_backend,
            )

        # สรุปผล (อยู่ภายใน app_context เพื่อให้ query ผ่าน session ได้อย่างปลอดภัย)
        log.info("---------------------------------------------------------")
        log.info("RBAC bootstrap summary:")
        for role_name in ["Admin"] + TEAM_ROLES:
            role = sm.find_role(role_name)
            status = "OK" if role is not None else "MISSING"
            log.info("  role %-15s : %s", role_name, status)
        if auth_backend == "db":
            for username, _, _, role_name, _ in DEMO_USERS:
                user = sm.find_user(username=username)
                status = "OK" if user is not None else "MISSING"
                log.info("  user %-15s : %s (role=%s)", username, status, role_name)
        log.info("---------------------------------------------------------")
        log.info("RBAC bootstrap done.")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        # log ให้ชัด แต่ exit non-zero เพื่อให้ init รู้ว่า fail จริง
        log.error("RBAC bootstrap failed: %s", exc, exc_info=True)
        sys.exit(1)
