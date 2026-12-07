import json
from uuid import uuid4

import pytest
from sqlalchemy import inspect, text

from doc_api.tests.helpers import migrate


@pytest.mark.asyncio
async def test_upgrade_engine_visibility(isolated_database):
    engine = isolated_database.engine
    await migrate(engine, "f73a9c20b514")
    async with engine.begin() as db:
        await db.execute(text("""
            INSERT INTO engines (id, name, version, description, "default", active, created_date)
            VALUES (:first, 'Engine', '1', 'First version', false, false, now()),
                   (:second, 'Engine', '2', 'Second version', true, true, now())
        """), {"first": uuid4(), "second": uuid4()})

    await migrate(engine, "head")
    async with engine.begin() as db:
        rows = (await db.execute(text(
            'SELECT version, active, "default", public FROM engines ORDER BY version'
        ))).all()
        assert rows == [("1", False, False, True), ("2", True, True, True)]
        columns = await db.run_sync(lambda conn: {c["name"]: c for c in inspect(conn).get_columns("engines")})
        assert columns["public"]["default"] is None
        assert not columns["public"]["nullable"]

    await migrate(engine, "f73a9c20b514", downgrade=True)
    async with engine.begin() as db:
        rows = (await db.execute(text('SELECT version, active, "default" FROM engines ORDER BY version'))).all()
        assert rows == [("1", False, False), ("2", True, True)]
        columns = await db.run_sync(lambda conn: {c["name"] for c in inspect(conn).get_columns("engines")})
        assert "public" not in columns


@pytest.mark.asyncio
async def test_upgrade_existing_jobs(isolated_database):
    """Start before cleanup tracking, populate jobs, then upgrade through Alembic."""
    engine = isolated_database.engine
    await migrate(engine, "dea31fd02e5b")
    owner = uuid4()
    definitions = [{"images": [{"name": "a.jpg"}, {"name": "b.jpg"}]},
                   {"images": []}, {}, {"images": None}]
    jobs = [uuid4() for _ in definitions]
    async with engine.begin() as db:
        await db.execute(text("""
            INSERT INTO keys (id, kid, salt, key_hash, label, role, active, created_date)
            VALUES (:id, 'migration-key', 'salt', 'hash', 'owner', 'USER', true, now())
        """), {"id": owner})
        for job_id, definition in zip(jobs, definitions):
            await db.execute(text("""
                INSERT INTO jobs (id, owner_key_id, definition, alto_required, page_required,
                    meta_json_required, meta_json_uploaded, state, progress, created_date, last_change)
                VALUES (:id, :owner, CAST(:definition AS jsonb), false, false, false,
                        false, 'DONE', 1.0, now(), now())
            """), {"id": job_id, "owner": owner, "definition": json.dumps(definition)})
            # Only one row remains; definitions with an image list must take precedence.
            await db.execute(text("""
                INSERT INTO images (id, job_id, name, "order", image_uploaded, alto_uploaded, page_uploaded)
                VALUES (:id, :job, 'a.jpg', 0, true, false, false)
            """), {"id": uuid4(), "job": job_id})

    await migrate(engine, "head")
    async with engine.begin() as db:
        rows = {row.id: row for row in (await db.execute(text("SELECT * FROM jobs"))).all()}
        assert [rows[job].image_count for job in jobs] == [2, 0, 1, 1]
        assert all(rows[job].state == "DONE" for job in jobs)
        assert [rows[job].definition for job in jobs] == definitions
        columns = {"inputs_deleted_at", "results_deleted_at", "artifacts_deleted_at"}
        assert all(getattr(rows[job], column) is None for job in jobs for column in columns)

        def check_schema(connection):
            info = {c["name"]: c for c in inspect(connection).get_columns("jobs")}
            assert all(info[name]["nullable"] and info[name]["type"].timezone for name in columns)
            assert not info["image_count"]["nullable"]

        await db.run_sync(check_schema)

    await migrate(engine, "dea31fd02e5b", downgrade=True)
    async with engine.begin() as db:
        names = await db.run_sync(lambda conn: {c["name"] for c in inspect(conn).get_columns("jobs")})
        assert not (columns | {"image_count"}) & names
        assert (await db.execute(text("SELECT count(*) FROM jobs"))).scalar_one() == len(jobs)
    await migrate(engine, "head")
    async with engine.begin() as db:
        assert (await db.execute(text("SELECT count(*) FROM jobs"))).scalar_one() == len(jobs)


@pytest.mark.asyncio
async def test_upgrade_image_input_url_flags(isolated_database):
    engine = isolated_database.engine
    await migrate(engine, "97c2e01b6a45")
    owner, job_id, image_id = uuid4(), uuid4(), uuid4()
    async with engine.begin() as db:
        await db.execute(text("""
            INSERT INTO keys (id, kid, salt, key_hash, label, role, active, created_date)
            VALUES (:id, 'url-migration', 'salt', 'hash', 'owner', 'USER', true, now())
        """), {"id": owner})
        await db.execute(text("""
            INSERT INTO jobs (id, owner_key_id, definition, image_count, alto_required, page_required,
                meta_json_required, meta_json_uploaded, state, progress, created_date, last_change)
            VALUES (:id, :owner, '{"images": []}', 1, true, true, false, false, 'NEW', 0, now(), now())
        """), {"id": job_id, "owner": owner})
        await db.execute(text("""
            INSERT INTO images (id, job_id, name, "order", image_uploaded, alto_uploaded, page_uploaded)
            VALUES (:id, :job, 'page.jpg', 0, true, false, false)
        """), {"id": image_id, "job": job_id})
    columns = {"image_url_provided", "alto_url_provided", "page_url_provided"}
    await migrate(engine, "head")
    async with engine.begin() as db:
        row = (await db.execute(text("SELECT * FROM images WHERE id = :id"), {"id": image_id})).one()
        assert row.image_uploaded and not row.alto_uploaded and not row.page_uploaded
        assert all(getattr(row, name) is False for name in columns)
        schema = await db.run_sync(lambda conn: {c["name"]: c for c in inspect(conn).get_columns("images")})
        assert all(not schema[name]["nullable"] for name in columns)
        assert not {"image_url", "alto_url", "page_url"} & schema.keys()
        url = "https://source.invalid/page.jpg?token=" + "x" * 5000
        await db.execute(text("UPDATE jobs SET definition = CAST(:definition AS jsonb) WHERE id = :id"),
                         {"id": job_id, "definition": json.dumps({"images": [{"name": "page.jpg", "image_url": url}]})})
        await db.execute(text("UPDATE images SET image_url_provided = true WHERE id = :id"), {"id": image_id})
    await migrate(engine, "97c2e01b6a45", downgrade=True)
    async with engine.begin() as db:
        names = await db.run_sync(lambda conn: {c["name"] for c in inspect(conn).get_columns("images")})
        assert not columns & names
        assert (await db.execute(text("SELECT name, image_uploaded FROM images"))).one() == ("page.jpg", True)
    await migrate(engine, "head")
    async with engine.begin() as db:
        assert (await db.execute(text("SELECT image_url_provided FROM images"))).scalar_one() is True
        assert (await db.execute(text("SELECT alto_url_provided FROM images"))).scalar_one() is False
        assert (await db.execute(text("SELECT definition -> 'images' -> 0 ->> 'image_url' FROM jobs"))).scalar_one() == url


@pytest.mark.asyncio
async def test_upgrade_job_attempt_logs(isolated_database):
    engine = isolated_database.engine
    await migrate(engine, "c42d8f1e6a90")
    owner = uuid4()
    header2 = "ATTEMPT 2 STARTED AT 2026-01-01 12:00:00+00:00 AFTER TIMEOUT/ERROR.\n\n"
    header3 = "ATTEMPT 3 STARTED AT 2026-01-02 12:00:00+00:00 AFTER TIMEOUT/ERROR.\n\n"
    cases = [
        (None, None, None, None),
        ("", "", None, None),
        ("technical", "public", ["technical"], ["public"]),
        ("first\n\n\n\n" + header2 + "second", "public\n\n\n\n" + header2,
         ["first", header2 + "second"], ["public", None]),
        ("\n\n\n\n" + header3 + "third", "\n\n\n\n" + header3 + "third public",
         [None, None, header3 + "third"], [None, None, "third public"]),
        # A reused attempt must keep its latest entry, as future leases do.
        ("first\n\n\n\n" + header2 + "discard\n\n\n\n" + header2 + "replacement", None,
         ["first", header2 + "replacement"], None),
        ("Arbitrary ATTEMPT 2 text stays intact", None, ["Arbitrary ATTEMPT 2 text stays intact"], None),
    ]
    jobs = [uuid4() for _ in cases]
    async with engine.begin() as db:
        await db.execute(text("""
            INSERT INTO keys (id, kid, salt, key_hash, label, role, active, created_date)
            VALUES (:id, 'log-migration', 'salt', 'hash', 'owner', 'USER', true, now())
        """), {"id": owner})
        for job_id, (technical, public, _, _) in zip(jobs, cases):
            await db.execute(text("""
                INSERT INTO jobs (id, owner_key_id, definition, image_count, alto_required, page_required,
                    meta_json_required, meta_json_uploaded, state, progress, created_date, last_change, log, log_user)
                VALUES (:id, :owner, '{"images": []}', 0, false, false, false, false,
                        'DONE', 1, now(), now(), :log, :log_user)
            """), {"id": job_id, "owner": owner, "log": technical, "log_user": public})
    for _ in range(2):
        await migrate(engine, "head")
        async with engine.begin() as db:
            rows = {row.id: row for row in (await db.execute(text("SELECT id, log, log_user FROM jobs"))).all()}
            for job_id, (_, _, technical, public) in zip(jobs, cases):
                assert rows[job_id].log == ({str(i): entry for i, entry in enumerate(technical or []) if entry is not None} or None)
                assert rows[job_id].log_user == ({str(i): entry for i, entry in enumerate(public or []) if entry is not None} or None)
            types = await db.run_sync(lambda conn: {c["name"]: c for c in inspect(conn).get_columns("jobs")})
            assert str(types["log"]["type"]) == "JSONB"
            assert types["log"]["nullable"] and types["log_user"]["nullable"]
        await migrate(engine, "c42d8f1e6a90", downgrade=True)
        async with engine.begin() as db:
            assert (await db.execute(text("SELECT count(*) FROM jobs"))).scalar_one() == len(cases)


@pytest.mark.asyncio
async def test_upgrade_email_and_final_reports(isolated_database):
    engine = isolated_database.engine
    await migrate(engine, 'e51a7b3d902c')
    owner, job_id = uuid4(), uuid4()
    async with engine.begin() as db:
        await db.execute(text("""INSERT INTO keys (id, kid, salt, key_hash, label, role, active, created_date)
            VALUES (:id, 'mail-key', 'salt', 'hash', 'mail-owner', 'USER', true, now())"""), {'id': owner})
        await db.execute(text("""INSERT INTO jobs (id, owner_key_id, definition, alto_required, page_required,
            meta_json_required, meta_json_uploaded, state, progress, created_date, last_change, log, image_count)
            VALUES (:id, :owner, '{}', false, false, false, false, 'DONE', 1, now(), now(), '["process text"]', 0)"""),
            {'id': job_id, 'owner': owner})
    await migrate(engine, 'head')
    async with engine.begin() as db:
        key = (await db.execute(text('SELECT email, email_notifications FROM keys WHERE id=:id'), {'id': owner})).one()
        assert key.email is None and key.email_notifications is False
        job = (await db.execute(text('SELECT log, final_log, final_log_user FROM jobs WHERE id=:id'), {'id': job_id})).one()
        assert job.log == {'0': 'process text'}
        assert job.final_log is None and job.final_log_user is None
    await migrate(engine, 'e51a7b3d902c', downgrade=True)
    async with engine.begin() as db:
        columns = await db.run_sync(lambda conn: {c['name'] for c in inspect(conn).get_columns('keys')})
        assert not {'email', 'email_notifications'} & columns
    await migrate(engine, 'head')


@pytest.mark.asyncio
async def test_upgrade_job_notifications(isolated_database):
    from sqlalchemy import select, delete
    from sqlalchemy.exc import IntegrityError
    from doc_api.db import model
    engine = isolated_database.engine
    await migrate(engine, 'b43f0a82d713')
    owner, job_id = uuid4(), uuid4()
    async with engine.begin() as db:
        await db.execute(text("""INSERT INTO keys
            (id, kid, salt, key_hash, label, role, active, created_date, email_notifications)
            VALUES (:id, 'notification-key', 'salt', 'hash', 'owner', 'USER', true, now(), false)"""), {'id': owner})
        await db.execute(text("""INSERT INTO jobs (id, owner_key_id, definition, image_count, alto_required,
            page_required, meta_json_required, meta_json_uploaded, state, progress, created_date, last_change)
            VALUES (:id, :owner, '{}', 0, false, false, false, false, 'DONE', 1, now(), now())"""),
            {'id': job_id, 'owner': owner})
    await migrate(engine, 'head')
    settings = dict(job_id=job_id, channel='EXTERNAL', recipient='owner@example.com', subject='done', body='report')
    async with isolated_database.sessions.begin() as db:
        db.add(model.JobNotification(**settings))
        await db.flush()
        with pytest.raises(IntegrityError):
            async with db.begin_nested():
                db.add(model.JobNotification(**settings))
                await db.flush()
        row = await db.scalar(select(model.JobNotification))
        assert row.state == 'pending' and row.delivery_attempts == 0
        assert row.next_attempt_at.tzinfo is not None
    await migrate(engine, 'b43f0a82d713', downgrade=True)
    async with engine.begin() as db:
        assert not await db.run_sync(lambda conn: inspect(conn).has_table('job_notifications'))
        assert (await db.execute(text('SELECT count(*) FROM jobs'))).scalar_one() == 1
    await migrate(engine, 'head')
    async with isolated_database.sessions.begin() as db:
        db.add(model.JobNotification(**settings))
        await db.flush()
        await db.execute(delete(model.Job).where(model.Job.id == job_id))
        assert await db.scalar(select(model.JobNotification.id)) is None


@pytest.mark.asyncio
async def test_upgrade_database_metadata(isolated_database, monkeypatch):
    from doc_api.config import config
    from doc_api.db.migration_metadata import get_migration_metadata
    from sqlalchemy.exc import IntegrityError
    engine = isolated_database.engine
    await migrate(engine, "c43a1b93e824")
    async with engine.connect() as db:
        assert await db.run_sync(get_migration_metadata) is None
    monkeypatch.setattr(config, "APP_GIT_COMMIT", None)
    await migrate(engine, "head")
    async with engine.begin() as db:
        unknown = dict(await db.run_sync(get_migration_metadata))
        assert unknown["git_commit"] is None
        assert unknown["migrated_at"].tzinfo is not None
        with pytest.raises(IntegrityError):
            async with db.begin_nested():
                await db.execute(text("INSERT INTO database_metadata (id) VALUES (2)"))
    monkeypatch.setattr(config, "APP_GIT_COMMIT", "a" * 40)
    await migrate(engine, "head")  # A no-op Alembic command does not start a new API build.
    async with engine.connect() as db:
        assert dict(await db.run_sync(get_migration_metadata)) == unknown
    await migrate(engine, "c43a1b93e824", downgrade=True)
    async with engine.connect() as db:
        assert await db.run_sync(get_migration_metadata) is None
    await migrate(engine, "head")
    async with engine.connect() as db:
        metadata = await db.run_sync(get_migration_metadata)
        assert metadata["git_commit"] == "a" * 40
        assert metadata["migrated_at"] >= unknown["migrated_at"]


@pytest.mark.asyncio
async def test_upgrade_manager_role(isolated_database):
    engine = isolated_database.engine
    await migrate(engine, "d56b2c04f935")
    key_id = uuid4()
    async with engine.begin() as db:
        await db.execute(text("""
            INSERT INTO keys (id, kid, salt, key_hash, label, role, active, created_date, email_notifications)
            VALUES (:id, 'manager-migration', 'salt', 'hash', 'manager-migration', 'USER', true, now(), false)
        """), {"id": key_id})
    await migrate(engine, "head")
    async with engine.begin() as db:
        await db.execute(text("UPDATE keys SET role = 'MANAGER' WHERE id = :id"), {"id": key_id})
        assert await db.scalar(text("SELECT role::text FROM keys WHERE id = :id"), {"id": key_id}) == "MANAGER"
    with pytest.raises(RuntimeError, match="Reassign manager keys"):
        await migrate(engine, "d56b2c04f935", downgrade=True)
    async with engine.begin() as db:
        await db.execute(text("UPDATE keys SET role = 'USER' WHERE id = :id"), {"id": key_id})
    await migrate(engine, "d56b2c04f935", downgrade=True)
    async with engine.begin() as db:
        assert await db.scalar(text("SELECT role::text FROM keys WHERE id = :id"), {"id": key_id}) == "USER"
        values = await db.scalar(text("SELECT enum_range(NULL::keyrole)::text"))
        assert "MANAGER" not in values
    await migrate(engine, "head")


@pytest.mark.asyncio
async def test_upgrade_sparse_attempt_logs(isolated_database):
    engine = isolated_database.engine
    await migrate(engine, "e62f8d19a403")
    fields = ("log", "log_user", "final_log", "final_log_user")
    cases = [None, [], [None, None], ["first", None, "third", None],
             [None, None, "late"], ["", "žluťoučký\nreport"], ["early"], [None] * 10 + ["eleventh"]]
    owner = uuid4()
    # Cross the migration's batch boundary, including rows with no logs.
    jobs = [(uuid4(), {field: cases[(index + offset) % len(cases)]
                       for offset, field in enumerate(fields)}) for index in range(505)]
    jobs.append((uuid4(), dict.fromkeys(fields)))
    async with engine.begin() as db:
        await db.execute(text("""INSERT INTO keys
            (id, kid, salt, key_hash, label, role, active, created_date, email_notifications)
            VALUES (:id, 'sparse-migration', 'salt', 'hash', 'owner', 'USER', true, now(), false)
        """), {"id": owner})
        await db.execute(text("""INSERT INTO jobs
            (id, owner_key_id, definition, image_count, alto_required, page_required,
             meta_json_required, meta_json_uploaded, state, progress, previous_attempts,
             created_date, last_change, log, log_user, final_log, final_log_user)
            VALUES (:id, :owner, '{}', 0, false, false, false, false, 'DONE', 1, 3,
                    now(), now(), CAST(:log AS jsonb), CAST(:log_user AS jsonb),
                    CAST(:final_log AS jsonb), CAST(:final_log_user AS jsonb))
        """), [{"id": job_id, "owner": owner,
                 **{field: json.dumps(value) if value is not None else None
                    for field, value in values.items()}} for job_id, values in jobs])
    for _ in range(2):
        await migrate(engine, "head")
        async with engine.begin() as db:
            rows = {row.id: row for row in (await db.execute(text("SELECT * FROM jobs"))).all()}
            for job_id, values in jobs:
                assert rows[job_id].state == "DONE" and rows[job_id].previous_attempts == 3
                for field, entries in values.items():
                    expected = {str(index): entry for index, entry in enumerate(entries or [])
                                if entry is not None} or None
                    assert getattr(rows[job_id], field) == expected
            # Absent logs remain SQL NULL, rather than the JSON literal null.
            assert await db.scalar(text("SELECT count(*) FROM jobs WHERE log = 'null'::jsonb")) == 0
        await migrate(engine, "e62f8d19a403", downgrade=True)
        async with engine.begin() as db:
            rows = {row.id: row for row in (await db.execute(text("SELECT * FROM jobs"))).all()}
            for job_id, values in jobs:
                for field, entries in values.items():
                    expected = (entries + [None] * (4 - len(entries))) if entries and any(
                        entry is not None for entry in entries) else None
                    assert getattr(rows[job_id], field) == expected
