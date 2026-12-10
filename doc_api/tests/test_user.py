from doc_api.api.cruds import general_cruds
from doc_api.api.checkers.job_mail import check_job_notifications
from doc_api.tests.helpers import assert_route_invariant, set_route_visibility, delete_job_after_exists, delete_before_file_install, delete_job_before_crud
import asyncio
import io
import builtins
import tempfile
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock
import subprocess
import sys
from itertools import combinations, product
import os.path
import logging
from datetime import datetime, timedelta, timezone
from functools import partial
from pathlib import Path

from uuid import UUID, uuid4
from sqlalchemy import event, select
from doc_api.config import config
from doc_api.db import model
from doc_api.api import main
from doc_api.api.routes import general_routes, user_routes
from doc_api.api.database import DBError

import pytest

from doc_api.api.checkers import cleanup
from doc_api.tests.helpers import (assert_generated_xml_save, xml_validation_combinations,
                                   assert_multipart_rejected, assert_deletion_timestamps, _ename, _put_file,
                                   OPENAPI_SECTION_OPERATIONS, OPENAPI_VISIBILITY_ROUTES,
                                   interrupted_upload_body, interrupted_upload_headers,
                                   assert_internal_transfer_error, assert_records_unchanged, interrupt_download)
from doc_api.api.schemas.base_objects import ProcessingState
from doc_api.api.schemas import base_objects
from doc_api.api.schemas.responses import AppCode
from doc_api.tests.dummy_data import make_white_image_bytes, VALID_ALTO_XML, VALID_PAGE_XML, JOB_DEFINITION_PAYLOADS, \
    job_definition_payload_id, VALID_ZIP, make_xml_payload



logger = logging.getLogger(__name__)


#
# POST /v1/jobs - 201, 403, 404, 409, 422
#

@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", JOB_DEFINITION_PAYLOADS, ids=partial(job_definition_payload_id, app_code=AppCode.JOB_CREATED.value), indirect=True)
async def test_post_job_201(created_job):
    job = created_job["created_job"]
    payload = created_job["payload"]
    assert job["state"] == base_objects.ProcessingState.NEW.value
    assert job["meta_json_required"] == payload["meta_json_required"]
    assert job["alto_required"] == payload["alto_required"]
    assert job["page_required"] == payload["page_required"]
    assert len(job["images"]) == len(payload["images"])
    assert job["image_count"] == len(payload["images"])
    for img_payload, img_body in zip(payload["images"], job["images"]):
        assert img_payload["name"] == img_body["name"]
        assert img_payload["order"] == img_body["order"]
        assert img_body["image_uploaded"] is False
        assert img_body["alto_uploaded"] is False
        assert img_body["page_uploaded"] is False


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", JOB_DEFINITION_PAYLOADS, ids=partial(job_definition_payload_id, app_code=AppCode.JOB_CREATED.value), indirect=True)
async def test_post_job_201_with_engine(created_job_with_engine):
    job = created_job_with_engine["created_job"]
    engine = created_job_with_engine["engine"]
    payload = created_job_with_engine["payload"]
    assert job["engine_name"] == engine["name"]
    assert job["engine_version"] == engine["version"]
    assert job["state"] == base_objects.ProcessingState.NEW.value
    assert job["meta_json_required"] == payload["meta_json_required"]
    assert job["alto_required"] == payload["alto_required"]
    assert job["page_required"] == payload["page_required"]
    assert len(job["images"]) == len(payload["images"])
    assert job["image_count"] == len(payload["images"])
    for img_payload, img_body in zip(payload["images"], job["images"]):
        assert img_payload["name"] == img_body["name"]
        assert img_payload["order"] == img_body["order"]
        assert img_body["image_uploaded"] is False
        assert img_body["alto_uploaded"] is False
        assert img_body["page_uploaded"] is False


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("dummy", [0], ids=[AppCode.REQUEST_VALIDATION_ERROR.value])
async def test_post_job_422_invalid_key_values(client, user_headers, dummy):
    invalid_payload = {
        "images": [
            {"order": 0}, # name missing
            {"name": "b.png", "order": "one"},  # order wrong type
        ],
        "meta_json_required": False,
        "alto_required": "ffff",   # wrong type
        "page_required": False,
    }
    r = await client.post("/v1/jobs", json=invalid_payload, headers=user_headers)
    assert r.status_code == 422, r.text
    body = r.json()
    assert body["code"] == AppCode.REQUEST_VALIDATION_ERROR.value
    details = body.get("details")
    assert isinstance(details, list)

    paths = [err.get("loc") for err in details if isinstance(err, dict)]
    assert ["body", "images", 0, "name"] in paths
    assert ["body", "images", 1, "order"] in paths
    assert ["body", "alto_required"] in paths


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("dummy", [0], ids=[AppCode.REQUEST_VALIDATION_ERROR.value])
async def test_post_job_422_extra_keys(client, user_headers, dummy):
    invalid_payload = {
        "images": [
            {"name": "a.png", "order": 0, "extra_key": "extra_value"},
        ],
        "meta_json_required": False,
        "alto_required": False,
        "page_required": False,
        "unexpected_key": 123,
    }
    r = await client.post("/v1/jobs", json=invalid_payload, headers=user_headers)
    assert r.status_code == 422, r.text
    body = r.json()
    assert body["code"] == AppCode.REQUEST_VALIDATION_ERROR.value
    details = body.get("details")
    assert isinstance(details, list)

    paths = [err.get("loc") for err in details if isinstance(err, dict)]
    assert ["body", "images", 0, "extra_key"] in paths
    assert ["body", "unexpected_key"] in paths


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("dummy", [0], ids=[AppCode.REQUEST_VALIDATION_ERROR.value])
async def test_post_job_422_duplicate_image_names(client, user_headers, dummy):
    invalid_payload = {
        "images": [
            {"name": "a.png", "order": 0},
            {"name": "a.png", "order": 1},
            {"name": "b.png", "order": 2},
            {"name": "b.png", "order": 3},
            {"name": "c.png", "order": 4},
            {"name": "C.PNG", "order": 5},
            {"name": "d.png", "order": 6},
            {"name": " d.png ", "order": 7},
        ],
        "meta_json_required": False,
        "alto_required": False,
        "page_required": False,
    }
    r = await client.post("/v1/jobs", json=invalid_payload, headers=user_headers)
    assert r.status_code == 422, r.text
    body = r.json()
    assert body["code"] == AppCode.REQUEST_VALIDATION_ERROR.value
    details = body.get("details")
    assert isinstance(details, list)

    duplicate_names = set()
    for item in details:
        if item["loc"] == ["body", "images", "name"]:
            if item["msg"].startswith("Duplicate image names found:"):
                duplicate_names = duplicate_names.union(set([x.strip() for x in item["msg"].split(":")[-1].strip().split(",")]))

    assert duplicate_names == {"a.png", "b.png"}

    paths = [err.get("loc") for err in details if isinstance(err, dict)]
    assert ["body", "images", "name"] in paths


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_post_job_422_invalid_request(client, user_headers):
    response = await client.request('POST', '/v1/jobs', headers=user_headers, json={})
    assert response.status_code == 422, response.text
    assert response.json()["code"] == AppCode.REQUEST_VALIDATION_ERROR.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_post_job_404_engine_not_found(client, user_headers):
    response = await client.post("/v1/jobs", headers=user_headers, json={"images": [], "engine_name": "missing"})
    assert response.status_code == 404, response.text
    assert response.json()["code"] == AppCode.ENGINE_NOT_FOUND.value


@pytest.mark.asyncio
async def test_post_job_409_engine_inactive(client, user_headers, engine_factory):
    await engine_factory(active=False)
    response = await client.post("/v1/jobs", headers=user_headers, json={"images": [], "engine_name": "Engine"})
    assert response.status_code == 409, response.text
    assert response.json()["code"] == AppCode.ENGINE_INACTIVE.value


@pytest.mark.asyncio
async def test_post_job_skips_private_engines(client, user_headers, engine_factory, db_sessions):
    private = await engine_factory(name="Private", public=False, default=True)
    response = await client.post("/v1/jobs", headers=user_headers,
                                 json={"images": [], "engine_name": private.name})
    assert response.status_code == 404, response.text
    assert response.json()["code"] == AppCode.ENGINE_NOT_FOUND.value

    response = await client.post("/v1/jobs", headers=user_headers, json={"images": []})
    assert response.status_code == 201, response.text
    async with db_sessions() as db:
        job = await db.get(model.Job, UUID(response.json()["data"]["id"]))
        assert job.engine_id is None


@pytest.mark.asyncio
async def test_post_job_403_explicit_engine_version(client, user_headers):
    response = await client.post("/v1/jobs", headers=user_headers,
                                 json={"images": [], "engine_name": "Engine", "engine_version": "1"})
    assert response.status_code == 403, response.text
    assert response.json()["code"] == AppCode.API_KEY_FORBIDDEN_FOR_ENGINE_VERSION.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("required,allowed,name", [(True, set(), "page"), (False, {".jpg"}, "page.png")])
async def test_post_job_422_extension_policy(client, user_headers, monkeypatch, required, allowed, name):
    monkeypatch.setattr(config, "REQUIRE_IMAGE_EXTENSION", required)
    monkeypatch.setattr(config, "ALLOWED_IMAGE_EXTENSIONS", allowed)
    response = await client.post("/v1/jobs", headers=user_headers, json={"images": [{"name": name, "order": 0}]})
    assert response.status_code == 422, response.text
    assert response.json()["code"] == AppCode.REQUEST_VALIDATION_ERROR.value
    assert response.json()["details"][0]["loc"] == ["body", "images", 0, "name"]



@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("stage", ["create", "images", "engine"])
@pytest.mark.asyncio
async def test_post_job_500_unexpected_crud_result(client, user_headers, engine_factory, monkeypatch, invariant_errors, stage):
    payload = {"images": []}
    code = AppCode.API_KEY_VALID
    if stage == "create":
        monkeypatch.setattr(user_routes.user_cruds, "create_job", AsyncMock(return_value=(None, code)))
    elif stage == "images":
        monkeypatch.setattr(general_routes.general_cruds, "get_job_images", AsyncMock(return_value=([], code)))
    else:
        engine = await engine_factory(active=True)
        payload["engine_name"] = engine.name
        monkeypatch.setattr(general_routes.general_cruds, "get_engine", AsyncMock(return_value=(None, code)))
    response = await client.post("/v1/jobs", headers=user_headers, json=payload)
    assert_route_invariant(response, invariant_errors, code)



@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("sources", list(product(["url", "upload", "missing"], repeat=3)),
                         ids=lambda values: "-".join(values))
@pytest.mark.asyncio
async def test_post_job_201_mixed_input_links(client, user_headers, worker_headers, db_sessions, sources):
    from doc_api.api.checkers.job_readiness import queue_ready_jobs
    kinds = ["image", "alto", "page"]
    linked = {"name": "linked.jpg", "order": 0,
              **{f"{kind}_url": f"https://source.invalid/linked.{kind}" for kind in kinds}}
    mixed = {"name": "mixed.jpg", "order": 1,
             **{f"{kind}_url": f"https://source.invalid/mixed.{kind}" for kind, source in zip(kinds, sources) if source == "url"}}
    payload = {"images": [linked, mixed], "alto_required": True, "page_required": True}
    response = await client.post("/v1/jobs", headers=user_headers, json=payload)
    assert response.status_code == 201, response.text
    job_id = UUID(response.json()["data"]["id"])
    assert not (Path(config.JOBS_DIR) / str(job_id)).exists()
    async with db_sessions() as db:
        images, _ = await general_routes.general_cruds.get_job_images(db=db, job_id=job_id)
        assert len(images) == 2
        for image in images:
            assert not image.image_uploaded and not image.alto_uploaded and not image.page_uploaded
        assert images[0].image_url_provided and images[0].alto_url_provided and images[0].page_url_provided
        await queue_ready_jobs(db)
        job = await db.get(model.Job, job_id)
        assert job.definition == {**payload, "meta_json_required": False, "engine_name": None,
                                  "engine_version": None, "engine_settings": None,
                                  "images": [dict(linked), {**mixed, **{f"{kind}_url": None for kind, source in zip(kinds, sources) if source != "url"}}]}
    for kind, source in zip(kinds, sources):
        if source == "upload":
            data = {"image": make_white_image_bytes()[0], "alto": VALID_ALTO_XML, "page": VALID_PAGE_XML}[kind]
            uploaded = await client.put(f"/v1/jobs/{job_id}/images/mixed.jpg/files/{kind}", headers=user_headers,
                                         files={"file": (f"input.{kind}", data)})
            assert uploaded.status_code == 201, uploaded.text
    async with db_sessions() as db:
        await queue_ready_jobs(db)
        job = await db.get(model.Job, job_id)
        ready = "missing" not in sources
        assert job.state == (ProcessingState.QUEUED if ready else ProcessingState.NEW)
    if ready:
        lease = await client.post("/v1/jobs/lease", headers=worker_headers)
        assert lease.json()["code"] == AppCode.JOB_LEASED.value
        fetched = await client.get(f"/v1/jobs/{job_id}", headers=worker_headers)
        assert fetched.status_code == 200, fetched.text
        assert fetched.json()["data"]["images"][0]["alto_url"] == linked["alto_url"]
    # Fill every missing slot using normal uploads; URLs never set upload flags.
    for kind, source in zip(kinds, sources):
        if source == "missing":
            data = {"image": make_white_image_bytes()[0], "alto": VALID_ALTO_XML, "page": VALID_PAGE_XML}[kind]
            uploaded = await client.put(f"/v1/jobs/{job_id}/images/mixed.jpg/files/{kind}", headers=user_headers,
                                         files={"file": (f"input.{kind}", data)})
            assert uploaded.status_code == 201, uploaded.text
    async with db_sessions() as db:
        await queue_ready_jobs(db)
        assert (await db.get(model.Job, job_id)).state in {ProcessingState.QUEUED, ProcessingState.PROCESSING}


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("kind", ["image", "alto", "page"])
@pytest.mark.parametrize("url", ["", "/relative/path", "ftp://source.invalid/file", "file:///tmp/input"])
@pytest.mark.asyncio
async def test_post_job_422_invalid_input_link(client, user_headers, kind, url):
    response = await client.post("/v1/jobs", headers=user_headers,
                                  json={"images": [{"name": "page.jpg", "order": 0, f"{kind}_url": url}]})
    assert response.status_code == 422, response.text
    assert response.json()["code"] == AppCode.REQUEST_VALIDATION_ERROR.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("meta_required", [False, True])
@pytest.mark.asyncio
async def test_post_job_201_input_links_metadata_requirement(client, user_headers, db_sessions, meta_required):
    from doc_api.api.checkers.job_readiness import queue_ready_jobs
    payload = {"images": [{"name": "page.jpg", "order": 0, "image_url": "https://source.invalid/page.jpg",
                           "alto_url": "https://source.invalid/unused.xml"}], "meta_json_required": meta_required}
    response = await client.post("/v1/jobs", headers=user_headers, json=payload)
    assert response.status_code == 201, response.text
    job_id = UUID(response.json()["data"]["id"])
    async with db_sessions() as db:
        await queue_ready_jobs(db)
        assert (await db.get(model.Job, job_id)).state == (ProcessingState.NEW if meta_required else ProcessingState.QUEUED)
    if meta_required:
        uploaded = await client.put(f"/v1/jobs/{job_id}/files/metadata", headers=user_headers, json={"source": "linked"})
        assert uploaded.status_code == 201, uploaded.text
        async with db_sessions() as db:
            await queue_ready_jobs(db)
            assert (await db.get(model.Job, job_id)).state == ProcessingState.QUEUED



@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_post_job_201_preserves_input_link(client, user_headers):
    url = "https://files.invalid/a%2Fb.jpg?signature=a%2Fb%3D&token=" + "x" * 5000
    response = await client.post("/v1/jobs", headers=user_headers,
                                  json={"images": [{"name": "page.jpg", "order": 0, "image_url": url}]})
    assert response.status_code == 201, response.text
    assert response.json()["data"]["images"][0]["image_url"] == url


@pytest.mark.parametrize('selection', ['name', 'version', 'default'])
@pytest.mark.asyncio
async def test_post_job_201_admin_inactive_engine(client, admin_headers, engine_factory, db_sessions, selection):
    older = await engine_factory(name='Inactive', version='1', active=False)
    newer = await engine_factory(name='Inactive', version='2', active=False, default=True)
    fields = {} if selection == 'default' else {'engine_name': 'Inactive'}
    if selection == 'version':
        fields['engine_version'] = '1'
    response = await client.post('/v1/jobs', headers=admin_headers, json={'images': [], **fields})
    assert response.status_code == 201, response.text
    async with db_sessions() as db:
        job = await db.get(model.Job, UUID(response.json()['data']['id']))
        assert job.engine_id == (older.id if selection == 'version' else newer.id)


@pytest.mark.parametrize('user_role', ['user', 'admin'])
@pytest.mark.parametrize('order', [0, 2_147_483_647])
@pytest.mark.asyncio
async def test_post_job_201_image_order_bounds(client, user_headers, order):
    response = await client.post('/v1/jobs', headers=user_headers,
                                 json={'images': [{'name': 'page.jpg', 'order': order}]})
    assert response.status_code == 201, response.text
    assert response.json()['data']['images'][0]['order'] == order


@pytest.mark.parametrize('user_role', ['user', 'admin'])
@pytest.mark.parametrize('order', [-1, 2_147_483_648, 1.5, 1.0, True, '1'])
@pytest.mark.asyncio
async def test_post_job_422_image_order_out_of_range_or_type(client, user_headers, db_sessions, order):
    response = await client.post('/v1/jobs', headers=user_headers,
                                 json={'images': [{'name': 'page.jpg', 'order': order}]})
    assert response.status_code == 422, response.text
    assert response.json()['code'] == AppCode.REQUEST_VALIDATION_ERROR.value
    async with db_sessions() as db:
        assert not list(await db.scalars(select(model.Job)))


@pytest.mark.asyncio
async def test_post_job_201_manager_explicit_engine_version(client, manager_headers, engine_factory):
    engine = await engine_factory(active=True, public=False)
    response = await client.post("/v1/jobs", headers=manager_headers,
                                 json={"images": [], "engine_name": engine.name, "engine_version": engine.version})
    assert response.status_code == 201, response.text
    assert response.json()["code"] == AppCode.JOB_CREATED.value


@pytest.mark.asyncio
async def test_post_job_409_manager_inactive_engine_version(client, manager_headers, engine_factory):
    engine = await engine_factory(active=False)
    response = await client.post("/v1/jobs", headers=manager_headers,
                                 json={"images": [], "engine_name": engine.name, "engine_version": engine.version})
    assert response.status_code == 409, response.text
    assert response.json()["code"] == AppCode.ENGINE_INACTIVE.value


#
# GET /v1/jobs - 200, 422
#

@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("dummy", [0], ids=[AppCode.JOBS_RETRIEVED.value])
@pytest.mark.parametrize("has_owned_jobs", [True, False], ids=["owned-jobs", "no-owned-jobs"])
async def test_get_jobs_200(client, user_headers, reader_headers, reader_role, reader_owner,
                            db_sessions, job_factory, worker_key, has_owned_jobs, dummy):
    created_ids = set()
    for p in (JOB_DEFINITION_PAYLOADS if has_owned_jobs else []):
        r = await client.post("/v1/jobs", json=p, headers=user_headers)
        assert r.status_code == 201, r.text
        job_id = r.json()["data"]["id"]
        created_ids.add(job_id)
        async with db_sessions.begin() as db:
            (await db.get(model.Job, UUID(job_id))).owner_key_id = reader_owner.id

    other_id = await job_factory(ProcessingState.NEW, owner_key_id=worker_key.id)
    if reader_role in {"admin", "manager"}:
        created_ids.add(str(other_id))

    r = await client.get("/v1/jobs", headers=reader_headers)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["code"] == AppCode.JOBS_RETRIEVED.value
    data = body["data"]
    assert isinstance(data, list)
    assert {job["id"] for job in data} == created_ids

    for job in data:
        assert not base_objects.JOB_LOG_FIELDS.intersection(job)
        assert "artifacts_deleted_at" not in job or reader_role in {"admin", "manager"}


@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.parametrize("include_logs", [None, False, True], ids=["default", "without-logs", "with-logs"])
@pytest.mark.asyncio
async def test_get_jobs_200_optional_logs(client, reader_headers, reader_role, job_factory,
                                         db_sessions, isolated_database, include_logs):
    job_id = await job_factory(ProcessingState.PROCESSING)
    empty_id = await job_factory(ProcessingState.NEW)
    async with db_sessions.begin() as db:
        job = await db.get(model.Job, job_id)
        job.previous_attempts = 1
        for field in base_objects.JOB_LOG_FIELDS:
            setattr(job, field, {'0': f'{field} earlier', '1': f'{field} current'})
        empty_job = await db.get(model.Job, empty_id)
        for field in base_objects.JOB_LOG_FIELDS:
            setattr(empty_job, field, None)
    queries = []
    def capture(conn, cursor, statement, parameters, context, executemany):
        if statement.startswith('SELECT jobs.'):
            queries.append(statement.split('FROM', 1)[0])
    engine = isolated_database.engine.sync_engine
    event.listen(engine, 'before_cursor_execute', capture)
    try:
        response = await client.get('/v1/jobs', headers=reader_headers,
                                    params={} if include_logs is None else {'include_logs': include_logs})
    finally:
        event.remove(engine, 'before_cursor_execute', capture)
    assert response.status_code == 200, response.text
    assert queries
    for field in base_objects.JOB_LOG_FIELDS:
        assert any(f'jobs.{field}' in query for query in queries) == bool(include_logs)
    jobs = {job['id']: job for job in response.json()['data']}
    assert set(jobs) == {str(job_id), str(empty_id)}
    for field in base_objects.JOB_LOG_FIELDS:
        if include_logs and (reader_role in {'admin', 'manager'} or field.endswith('_user')):
            expected = (f'{field} earlier\n\n{field} current' if reader_role in {'admin', 'manager'}
                        else f'{field} current')
            assert jobs[str(job_id)][field] == expected
            if reader_role in {'admin', 'manager'}:
                assert jobs[str(empty_id)][field] is None
            else:
                assert field not in jobs[str(empty_id)]
        else:
            assert field not in jobs[str(job_id)]
            assert field not in jobs[str(empty_id)]


@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.parametrize("include_settings", [None, False, True], ids=["default", "without-settings", "with-settings"])
@pytest.mark.parametrize("include_logs", [False, True], ids=["without-logs", "with-logs"])
@pytest.mark.asyncio
async def test_get_jobs_200_optional_engine_settings(client, reader_headers, reader_role, job_factory,
                                                     db_sessions, isolated_database, include_settings, include_logs):
    job_id = await job_factory(ProcessingState.PROCESSING)
    empty_id = await job_factory(ProcessingState.NEW)
    settings = {'model': 'test-model', 'password': 'test-secret'}
    async with db_sessions.begin() as db:
        job = await db.get(model.Job, job_id)
        job.definition = {**job.definition, 'engine_settings': settings}
    queries = []
    def capture(conn, cursor, statement, parameters, context, executemany):
        if statement.startswith('SELECT jobs.'):
            queries.append(statement.split('FROM', 1)[0])
    engine = isolated_database.engine.sync_engine
    event.listen(engine, 'before_cursor_execute', capture)
    try:
        params = {'include_logs': include_logs}
        if include_settings is not None:
            params['include_engine_settings'] = include_settings
        response = await client.get('/v1/jobs', headers=reader_headers, params=params)
    finally:
        event.remove(engine, 'before_cursor_execute', capture)
    assert response.status_code == 200, response.text
    assert queries
    assert any('jobs.definition' in query for query in queries) == bool(include_settings)
    jobs = {job['id']: job for job in response.json()['data']}
    assert set(jobs) == {str(job_id), str(empty_id)}
    job = jobs[str(job_id)]
    assert ('log_user' in job) == include_logs
    if include_settings:
        assert job['engine_settings']['model'] == 'test-model'
        assert job['engine_settings']['password'] == ('test-secret' if reader_role in {'admin', 'manager'} else '*****')
        if reader_role in {'admin', 'manager'}:
            assert jobs[str(empty_id)]['engine_settings'] is None
        else:
            assert 'engine_settings' not in jobs[str(empty_id)]
    else:
        assert all('engine_settings' not in job for job in jobs.values())


@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.asyncio
async def test_get_jobs_200_key_labels(client, reader_headers, reader_role, reader_owner,
                                      worker_key, job_factory, db_sessions):
    assigned_id = await job_factory(ProcessingState.PROCESSING)
    unassigned_id = await job_factory(ProcessingState.QUEUED)
    async with db_sessions.begin() as db:
        (await db.get(model.Job, unassigned_id)).worker_key_id = None
    response = await client.get('/v1/jobs', headers=reader_headers)
    assert response.status_code == 200, response.text
    jobs = {job['id']: job for job in response.json()['data']}
    assert set(jobs) == {str(assigned_id), str(unassigned_id)}
    for job in jobs.values():
        if reader_role in {'admin', 'manager'}:
            assert job['owner_label'] == reader_owner.label
            assert job['worker_label'] == (worker_key.label if job['id'] == str(assigned_id) else None)
        else:
            assert 'owner_label' not in job
            assert 'worker_label' not in job
    # Labels belong to the list schema; individual job responses stay unchanged.
    detail = await client.get(f'/v1/jobs/{assigned_id}', headers=reader_headers)
    assert detail.status_code == 200, detail.text
    assert 'owner_label' not in detail.json()['data']
    assert 'worker_label' not in detail.json()['data']


@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.asyncio
async def test_get_jobs_200_pagination_and_principals(client, reader_headers, reader_role, reader_owner,
                                                    worker_key, job_factory, db_sessions):
    ids = [await job_factory(ProcessingState.PROCESSING) for _ in range(5)]
    foreign_id = await job_factory(ProcessingState.PROCESSING, owner_key_id=worker_key.id)
    now = datetime.now(timezone.utc)
    async with db_sessions.begin() as db:
        (await db.get(model.Key, reader_owner.id)).label = 'Owner Žluťoučký %_&+'
        (await db.get(model.Key, worker_key.id)).label = 'Worker Žluťoučký %_&+'
        for index, job_id in enumerate(ids + [foreign_id]):
            job = await db.get(model.Job, job_id)
            job.created_date = now + timedelta(seconds=index)
        (await db.get(model.Job, ids[0])).worker_key_id = None
    params = {'worker_label': 'Worker Žluťoučký %_&+', 'state': 'processing', 'sort_order': 'asc', 'limit': 2}
    if reader_role in {'admin', 'manager'}:
        params['owner_label'] = 'Owner Žluťoučký %_&+'
    for offset, expected, more in [(0, ids[1:3], True), (2, ids[3:5], False), (4, [], False), (20, [], False)]:
        response = await client.get('/v1/jobs', headers=reader_headers, params={**params, 'offset': offset})
        assert response.status_code == 200, response.text
        assert [job['id'] for job in response.json()['data']] == list(map(str, expected))
        assert response.headers['X-Total-Count'] == '4'
        assert response.headers['X-Has-More'] == str(more).lower()
    # No limit preserves unrestricted listing, including an offset without a limit.
    response = await client.get('/v1/jobs', headers=reader_headers, params={'sort_order': 'asc', 'offset': 1})
    expected = ids[1:] + ([foreign_id] if reader_role in {'admin', 'manager'} else [])
    assert [job['id'] for job in response.json()['data']] == list(map(str, expected))
    assert response.headers['X-Has-More'] == 'false'
    response = await client.get('/v1/jobs', headers=reader_headers, params={'worker_label': 'nonexistent-worker'})
    assert response.json()['data'] == []
    assert response.headers['X-Total-Count'] == '0'
    for label in ['Worker', 'worker Žluťoučký %_&+', 'Worker Žluťoučký %_&']:
        response = await client.get('/v1/jobs', headers=reader_headers, params={'worker_label': label})
        assert response.status_code == 200, response.text
        assert response.json()['data'] == []
    if reader_role in {'admin', 'manager'}:
        response = await client.get('/v1/jobs', headers=reader_headers, params={'owner_label': 'nonexistent-owner'})
        assert response.status_code == 200, response.text
        assert response.json()['data'] == []
        assert response.headers['X-Total-Count'] == '0'


@pytest.mark.parametrize("reader_role", ["user", "readonly"])
@pytest.mark.asyncio
async def test_get_jobs_403_owner_filter(client, reader_headers, reader_owner, worker_key, job_factory):
    await job_factory(ProcessingState.NEW)
    for owner_label in [reader_owner.label, worker_key.label]:
        response = await client.get('/v1/jobs', headers=reader_headers, params={'owner_label': owner_label})
        assert response.status_code == 403, response.text
        assert response.json()['code'] == AppCode.API_KEY_FORBIDDEN_FOR_JOB.value


@pytest.mark.parametrize("field", ['created_date', 'started_date', 'finished_date', 'last_change'])
@pytest.mark.parametrize("order", ['asc', 'desc'])
@pytest.mark.asyncio
async def test_get_jobs_200_sorting(client, user_headers, job_factory, db_sessions, field, order):
    ids = [await job_factory(ProcessingState.DONE) for _ in range(5)]
    now = datetime.now(timezone.utc)
    nullable = field in {'started_date', 'finished_date'}
    async with db_sessions.begin() as db:
        for index, job_id in enumerate(ids):
            job = await db.get(model.Job, job_id)
            setattr(job, field, None if nullable and index == 4 else now + timedelta(seconds=index // 2))
    known = ids[:4] if nullable else ids
    expected = sorted(known, key=lambda job_id: (ids.index(job_id) // 2, job_id), reverse=order == 'desc')
    if nullable:
        expected.append(ids[4])
    collected = []
    for offset in range(0, 5, 2):
        response = await client.get('/v1/jobs', headers=user_headers,
                                    params={'sort_by': field, 'sort_order': order, 'limit': 2, 'offset': offset})
        assert response.status_code == 200, response.text
        assert response.headers['X-Total-Count'] == '5'
        collected.extend(UUID(job['id']) for job in response.json()['data'])
    assert collected == expected


@pytest.mark.parametrize("available", [False, True])
@pytest.mark.asyncio
async def test_get_jobs_200_result_filter_before_pagination(client, user_headers, job_factory,
                                                          db_sessions, available):
    ids = [await job_factory(ProcessingState.DONE) for _ in range(6)]
    now = datetime.now(timezone.utc)
    async with db_sessions.begin() as db:
        for index, job_id in enumerate(ids):
            job = await db.get(model.Job, job_id)
            job.created_date = now + timedelta(seconds=index)
            job.results_deleted_at = None if index % 2 == 0 else now
    availability = {job_id: index % 2 == 0 for index, job_id in enumerate(ids)}
    response = await client.get('/v1/jobs', headers=user_headers,
                                params={'result_available': available, 'sort_order': 'asc', 'offset': 1, 'limit': 1})
    assert response.status_code == 200, response.text
    expected = [job_id for job_id in ids if availability[job_id] == available][1]
    assert [job['id'] for job in response.json()['data']] == [str(expected)]
    assert response.headers['X-Total-Count'] == '3'
    assert response.headers['X-Has-More'] == 'true'


@pytest.mark.parametrize("params", [
    {'limit': 0}, {'limit': -1}, {'limit': 'bad'}, {'offset': -1}, {'offset': 'bad'},
    {'sort_by': 'priority'}, {'sort_by': 'invalid'}, {'sort_order': 'invalid'},
])
@pytest.mark.asyncio
async def test_get_jobs_422_listing_options(client, user_headers, params):
    response = await client.get('/v1/jobs', headers=user_headers, params=params)
    assert response.status_code == 422, response.text
    assert response.json()['code'] == AppCode.REQUEST_VALIDATION_ERROR.value


@pytest.mark.parametrize("parameter", ["include_logs", "include_engine_settings"])
@pytest.mark.asyncio
async def test_get_jobs_422_invalid_include_logs(client, user_headers, parameter):
    response = await client.get('/v1/jobs', headers=user_headers, params={parameter: 'invalid'})
    assert response.status_code == 422, response.text
    assert response.json()['code'] == AppCode.REQUEST_VALIDATION_ERROR.value


@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("dummy", [0], ids=[AppCode.JOBS_RETRIEVED.value])
async def test_get_jobs_200_with_engines(client, user_headers, reader_headers, reader_owner, db_sessions, created_engine, dummy):
    now = datetime.now(timezone.utc)
    created_ids = set()
    for p in JOB_DEFINITION_PAYLOADS:
        r = await client.post("/v1/jobs", json={**p, "engine_name": created_engine["name"]} , headers=user_headers)
        assert r.status_code == 201, r.text
        job_id = r.json()["data"]["id"]
        created_ids.add(job_id)
        async with db_sessions.begin() as db:
            (await db.get(model.Job, UUID(job_id))).owner_key_id = reader_owner.id

    r = await client.get("/v1/jobs", params={"from_created_date": now}, headers=reader_headers)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["code"] == AppCode.JOBS_RETRIEVED.value
    data = body["data"]
    assert isinstance(data, list)
    assert {job["id"] for job in data} == created_ids
    for job in data:
        assert job["engine_name"] == created_engine["name"]
        assert job["engine_version"] == created_engine["version"]


@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.asyncio
async def test_get_jobs_200_result_availability(client, reader_headers, reader_role, jobs_with_output_availability):
    jobs = jobs_with_output_availability
    response = await client.get("/v1/jobs", params={"result_available": True}, headers=reader_headers)
    assert response.status_code == 200, response.text
    assert {job["id"] for job in response.json()["data"]} == ({str(jobs.active), str(jobs.other), str(jobs.missing)} if reader_role in {"admin", "manager"} else {str(jobs.active), str(jobs.missing)})
    response = await client.get("/v1/jobs", params={"result_available": False}, headers=reader_headers)
    assert response.status_code == 200, response.text
    data = {job["id"]: job for job in response.json()["data"]}
    assert set(data) == {str(jobs.deleted), str(jobs.processing)}
    deleted = data[str(jobs.deleted)]
    assert deleted["state"] == "done"
    assert deleted["results_deleted_at"] is not None
    assert deleted["inputs_deleted_at"] is not None
    assert ("artifacts_deleted_at" in deleted) == (reader_role in {"admin", "manager"})
    # A DONE job with no removal timestamp is available even without a ZIP.
    response = await client.get(f"/v1/jobs/{jobs.missing}", headers=reader_headers)
    assert response.status_code == 200, response.text
    assert response.json()["data"]["result_available"] is True
    response = await client.get("/v1/jobs", headers=reader_headers)
    missing = next(job for job in response.json()["data"] if job["id"] == str(jobs.missing))
    assert missing["result_available"] is True


@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.asyncio
async def test_get_jobs_422_invalid_request(client, reader_headers):
    response = await client.request('GET', '/v1/jobs', headers=reader_headers, params={'state': 'invalid'})
    assert response.status_code == 422, response.text
    assert response.json()["code"] == AppCode.REQUEST_VALIDATION_ERROR.value


@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("field", ["created_date", "started_date", "last_change", "finished_date"])
@pytest.mark.parametrize("offset", [-1, 0, 1])
@pytest.mark.parametrize("timezone_minutes", [0, 330, -210, None], ids=["UTC-Z", "UTC+05:30", "UTC-03:30", "naive-UTC"])
async def test_get_jobs_200_date_filter_boundaries(client, reader_headers, job_factory, db_sessions, field, offset, timezone_minutes):
    job_id = await job_factory(ProcessingState.DONE)
    when = datetime(2026, 1, 1, tzinfo=timezone.utc)
    async with db_sessions.begin() as db:
        setattr(await db.get(model.Job, job_id), field, when)
    threshold = when + timedelta(seconds=offset)
    if timezone_minutes is None:
        encoded = threshold.replace(tzinfo=None).isoformat()
    else:
        encoded = threshold.astimezone(timezone(timedelta(minutes=timezone_minutes))).isoformat()
        if timezone_minutes == 0:
            encoded = encoded.replace("+00:00", "Z")
    response = await client.get("/v1/jobs", headers=reader_headers, params={f"from_{field}": encoded})
    assert response.status_code == 200, response.text
    assert {job["id"] for job in response.json()["data"]} == ({str(job_id)} if offset <= 0 else set())


@pytest.mark.parametrize('reader_role', ['user', 'readonly', 'admin', 'manager'])
@pytest.mark.parametrize('field', ['created_date', 'started_date', 'last_change', 'finished_date'])
@pytest.mark.parametrize('timestamp', ['9999-12-31T23:59:59-01:00', '0001-01-01T00:00:00+01:00',
                                      '9999-12-31T23:59:59.999999Z', '0001-01-01T00:00:00Z'])
@pytest.mark.asyncio
async def test_get_jobs_422_date_range(client, reader_headers, field, timestamp):
    response = await client.get('/v1/jobs', headers=reader_headers, params={f'from_{field}': timestamp})
    assert response.status_code == 422, response.text
    assert response.json()['code'] == AppCode.REQUEST_VALIDATION_ERROR.value
    assert response.json()['details'][0]['loc'] == ['query', f'from_{field}']


@pytest.mark.parametrize('reader_role', ['user', 'readonly', 'admin', 'manager'])
@pytest.mark.asyncio
async def test_get_jobs_200_date_filter_independent_of_lease(client, reader_headers, monkeypatch):
    monkeypatch.setattr(config, 'JOB_TIMEOUT_SECONDS', 300)
    # Filtering does not calculate a lease, so a valid timestamp near the upper
    # boundary remains usable even if it would overflow as a lease start time.
    response = await client.get('/v1/jobs', headers=reader_headers,
                                params={'from_last_change': '9999-12-31T23:59:59Z'})
    assert response.status_code == 200, response.text
    assert response.json()['data'] == []


@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("field", ["started_date", "finished_date"])
async def test_get_jobs_200_date_filter_null_dates(client, reader_headers, job_factory, db_sessions, field):
    missing = await job_factory(ProcessingState.NEW)
    dated = await job_factory(ProcessingState.DONE)
    when = datetime(2026, 1, 1, tzinfo=timezone.utc)
    async with db_sessions.begin() as db:
        setattr(await db.get(model.Job, missing), field, None)
        setattr(await db.get(model.Job, dated), field, when)
    response = await client.get("/v1/jobs", headers=reader_headers)
    assert response.status_code == 200, response.text
    assert {job["id"] for job in response.json()["data"]} == {str(missing), str(dated)}
    response = await client.get("/v1/jobs", headers=reader_headers, params={f"from_{field}": when.isoformat()})
    assert response.status_code == 200, response.text
    assert response.json()["code"] == AppCode.JOBS_RETRIEVED.value
    assert [job["id"] for job in response.json()["data"]] == [str(dated)]


@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.asyncio
async def test_get_jobs_200_combined_date_filters(client, reader_headers, job_factory, engine_factory, db_sessions):
    when = datetime(2026, 1, 1, tzinfo=timezone.utc)
    fields = ["created_date", "started_date", "last_change", "finished_date"]
    engine = await engine_factory(name="A", version="1")
    other_version = await engine_factory(name="A", version="2")
    other_engine = await engine_factory(name="B", version="1")
    cases = [
        ("boundary", {}),
        ("later", {field: when + timedelta(seconds=1) for field in fields}),
        *[(field, {field: when - timedelta(seconds=1)}) for field in fields],
        ("not_started", {"started_date": None}),
        ("not_finished", {"finished_date": None}),
        ("state", {"state": ProcessingState.QUEUED}),
        ("version", {"engine_id": other_version.id}),
        ("engine", {"engine_id": other_engine.id}),
        ("no_engine", {"engine_id": None}),
        ("no_result", {"results_deleted_at": when}),
    ]
    ids = {}
    for name, changes in cases:
        job_id = await job_factory(ProcessingState.DONE)
        ids[name] = str(job_id)
        async with db_sessions.begin() as db:
            job = await db.get(model.Job, job_id)
            for field, value in {**dict.fromkeys(fields, when), "engine_id": engine.id, **changes}.items():
                setattr(job, field, value)

    response = await client.get("/v1/jobs", headers=reader_headers, params={
        **{f"from_{field}": when.isoformat() for field in fields},
        "engine_name": "A", "engine_version": "1", "state": "done", "result_available": True,
    })
    assert response.status_code == 200, response.text
    assert response.json()["code"] == AppCode.JOBS_RETRIEVED.value
    assert [job["id"] for job in response.json()["data"]] == [ids["later"], ids["boundary"]]


@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("field", [None, "created_date", "started_date", "last_change", "finished_date"],
                         ids=["unfiltered", "created_date", "started_date", "last_change", "finished_date"])
async def test_get_jobs_200_date_filter_ordering(client, reader_headers, job_factory, db_sessions, field):
    when = datetime(2026, 1, 1, tzinfo=timezone.utc)
    ids = {}
    # Insert out of order; other timestamps run in the opposite direction.
    for rank in [1, 4, 2, 0, 3]:
        job_id = await job_factory(ProcessingState.DONE)
        ids[rank] = str(job_id)
        async with db_sessions.begin() as db:
            job = await db.get(model.Job, job_id)
            job.created_date = when + timedelta(seconds=rank)
            for other in ["started_date", "last_change", "finished_date"]:
                setattr(job, other, when + timedelta(seconds=10 - rank))
    threshold = when + timedelta(seconds=2 if field == "created_date" else 8)
    params = {f"from_{field}": threshold.isoformat()} if field else {}
    response = await client.get("/v1/jobs", headers=reader_headers, params=params)
    assert response.status_code == 200, response.text
    assert response.json()["code"] == AppCode.JOBS_RETRIEVED.value
    expected = [4, 3, 2, 1, 0] if field is None else ([4, 3, 2] if field == "created_date" else [2, 1, 0])
    assert [job["id"] for job in response.json()["data"]] == [ids[rank] for rank in expected]


@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("state", list(ProcessingState))
async def test_get_jobs_200_state_filter(client, reader_headers, job_factory, state):
    ids = {current: await job_factory(current) for current in ProcessingState}
    response = await client.get("/v1/jobs", headers=reader_headers, params={"state": state.value})
    assert response.status_code == 200, response.text
    assert {job["id"] for job in response.json()["data"]} == {str(ids[state])}


@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.asyncio
async def test_get_jobs_200_multiple_states(client, reader_headers, job_factory):
    ids = {state: await job_factory(state) for state in ProcessingState}
    response = await client.get('/v1/jobs', headers=reader_headers,
                                params={'state': ['done', 'failed', 'done'], 'limit': 1})
    assert response.status_code == 200, response.text
    assert response.headers['X-Total-Count'] == '2'
    assert response.json()['data'][0]['state'] in {'done', 'failed'}
    response = await client.get('/v1/jobs', headers=reader_headers, params={'state': ['done', 'failed']})
    assert {job['id'] for job in response.json()['data']} == {
        str(ids[ProcessingState.DONE]), str(ids[ProcessingState.FAILED])}
    response = await client.get('/v1/jobs', headers=reader_headers, params={'state': ['done', 'invalid']})
    assert response.status_code == 422


@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.asyncio
async def test_get_jobs_200_engine_filter_combination(client, reader_headers, job_factory, engine_factory, db_sessions):
    first = await engine_factory(name="A", version="1")
    second = await engine_factory(name="A", version="2")
    job_id = await job_factory(ProcessingState.DONE)
    other_id = await job_factory(ProcessingState.DONE)
    await job_factory(ProcessingState.DONE)  # A job without an engine is still listable.
    async with db_sessions.begin() as db:
        (await db.get(model.Job, job_id)).engine_id = first.id
        (await db.get(model.Job, other_id)).engine_id = second.id
    response = await client.get("/v1/jobs", headers=reader_headers,
                                params={"engine_name": "A", "engine_version": "1", "state": "done"})
    assert response.status_code == 200, response.text
    assert {job["id"] for job in response.json()["data"]} == {str(job_id)}



@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.asyncio
async def test_get_jobs_500_unexpected_crud_result(client, reader_headers, monkeypatch, invariant_errors):
    code = AppCode.API_KEY_VALID
    monkeypatch.setattr(user_routes.general_cruds, "get_jobs_with_engines", AsyncMock(return_value=([], 0, code)))
    response = await client.get("/v1/jobs", headers=reader_headers)
    assert_route_invariant(response, invariant_errors, code)


@pytest.mark.asyncio
async def test_get_jobs_200_manager_visibility(client, manager_headers, job_factory, db_sessions):
    job_id = await job_factory(ProcessingState.PROCESSING)
    async with db_sessions.begin() as db:
        job = await db.get(model.Job, job_id)
        job.log = {'0': "first technical attempt", '1': "second technical attempt"}
        job.final_log = {'0': "first report", '1': "second report"}
        job.artifacts_deleted_at = datetime.now(timezone.utc)
        job.definition = {**job.definition, "engine_settings": {"password": "original-value"}}
    for path in (f"/v1/jobs/{job_id}", "/v1/jobs"):
        response = await client.get(path, headers=manager_headers,
                                    params={"include_logs": True} if path == "/v1/jobs" else {})
        assert response.status_code == 200, response.text
        data = response.json()["data"]
        job = data[0] if isinstance(data, list) else data
        assert job["id"] == str(job_id)
        assert "first technical attempt" in job["log"]
        assert "second technical attempt" in job["log"]
        assert "first report" in job["final_log"]
        assert "second report" in job["final_log"]
        assert job["artifacts_deleted_at"] is not None


#
# GET /v1/jobs/{job_id} - 200, 403, 404, 422, 500
#

@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", JOB_DEFINITION_PAYLOADS, ids=partial(job_definition_payload_id, app_code=AppCode.JOB_RETRIEVED.value), indirect=True)
async def test_get_job_200(client, reader_headers, reader_role, created_job):
    job = created_job["created_job"]
    job_id = job["id"]

    r = await client.get(f"/v1/jobs/{job_id}", headers=reader_headers)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["code"] == AppCode.JOB_RETRIEVED.value
    data = body["data"]

    assert ("log" in data) == (reader_role in {"admin", "manager"})
    assert data["id"] == job_id
    assert data["state"] == base_objects.ProcessingState.NEW.value
    assert len(data["images"]) == len(job["images"])
    for img_post, img_get in zip(job["images"], data["images"]):
        if reader_role in {"admin", "manager"}:
            assert img_get["id"] is not None
            assert all(img_get[field] == value for field, value in img_post.items())
        else:
            assert img_post == img_get
            assert "id" not in img_get


@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", JOB_DEFINITION_PAYLOADS, ids=partial(job_definition_payload_id, app_code=AppCode.JOB_RETRIEVED.value), indirect=True)
async def test_get_job_200_with_engine(client, reader_headers, reader_role, created_job_with_engine):
    job = created_job_with_engine["created_job"]
    engine = created_job_with_engine["engine"]
    job_id = job["id"]

    r = await client.get(f"/v1/jobs/{job_id}", headers=reader_headers)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["code"] == AppCode.JOB_RETRIEVED.value
    data = body["data"]

    assert ("log" in data) == (reader_role in {"admin", "manager"})
    assert data["id"] == job_id
    assert data["state"] == base_objects.ProcessingState.NEW.value
    assert len(data["images"]) == len(job["images"])
    for img_post, img_get in zip(job["images"], data["images"]):
        if reader_role in {"admin", "manager"}:
            assert img_get["id"] is not None
            assert all(img_get[field] == value for field, value in img_post.items())
        else:
            assert img_post == img_get
            assert "id" not in img_get

    assert data["engine_name"] == engine["name"]
    assert data["engine_version"] == engine["version"]
    if reader_role in {"admin", "manager"}:
        assert data["engine_definition"] == engine["definition"]
    else:
        assert "engine_definition" not in data


@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.asyncio
async def test_get_job_200_deletion_visibility(client, reader_headers, reader_role, jobs_with_output_availability):
    job_id = jobs_with_output_availability.deleted
    response = await client.get(f"/v1/jobs/{job_id}", headers=reader_headers)
    assert response.status_code == 200, response.text
    job = response.json()["data"]
    assert job["result_available"] is False
    assert job["results_deleted_at"] is not None
    assert job["inputs_deleted_at"] is not None
    assert ("artifacts_deleted_at" in job) == (reader_role in {"admin", "manager"})


@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.asyncio
async def test_get_job_404_job_not_found(client, reader_headers):
    job_id = uuid4()
    response = await client.request('GET', f'/v1/jobs/{job_id}', headers=reader_headers)
    assert response.status_code == 404, response.text
    assert response.json()["code"] == AppCode.JOB_NOT_FOUND.value


@pytest.mark.asyncio
async def test_get_job_403_job_access_forbidden(client, user_headers, job_factory, worker_key):
    job_id = await job_factory(base_objects.ProcessingState.NEW, owner_key_id=worker_key.id)
    response = await client.request('GET', f'/v1/jobs/{job_id}', headers=user_headers)
    assert response.status_code == 403, response.text
    assert response.json()["code"] == AppCode.API_KEY_FORBIDDEN_FOR_JOB.value


@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.asyncio
async def test_get_job_422_invalid_request(client, reader_headers):
    response = await client.request('GET', '/v1/jobs/not-a-uuid', headers=reader_headers)
    assert response.status_code == 422, response.text
    assert response.json()["code"] == AppCode.REQUEST_VALIDATION_ERROR.value


@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.asyncio
async def test_get_job_500_database_failure(client, reader_headers, monkeypatch):
    async def fail(**kwargs):
        raise RuntimeError("injected database failure")
    monkeypatch.setattr(general_routes.general_cruds, "get_job", fail)
    response = await client.get(f"/v1/jobs/{uuid4()}", headers=reader_headers)
    assert response.status_code == 500, response.text
    assert response.json()["code"] == AppCode.INTERNAL_ERROR.value
    assert "injected database failure" not in response.text



@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.parametrize("stage", ["job", "images", "engine"])
@pytest.mark.asyncio
async def test_get_job_500_unexpected_crud_result(client, reader_headers, job_factory, engine_factory,
                                                db_sessions, monkeypatch, invariant_errors, stage):
    job_id = await job_factory(ProcessingState.DONE)
    code = AppCode.API_KEY_VALID
    if stage == "job":
        original = general_routes.general_cruds.get_job
        async def unexpected(**kwargs):
            job, _ = await original(**kwargs)
            return job, code
        monkeypatch.setattr(general_routes.general_cruds, "get_job", unexpected)
    elif stage == "images":
        monkeypatch.setattr(general_routes.general_cruds, "get_job_images", AsyncMock(return_value=([], code)))
    else:
        engine = await engine_factory()
        async with db_sessions.begin() as db:
            (await db.get(model.Job, job_id)).engine_id = engine.id
        monkeypatch.setattr(general_routes.general_cruds, "get_engine", AsyncMock(return_value=(None, code)))
    response = await client.get(f"/v1/jobs/{job_id}", headers=reader_headers)
    assert_route_invariant(response, invariant_errors, code)


@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.asyncio
async def test_get_job_404_disappeared_after_check(client, reader_headers, job_factory, db_sessions, monkeypatch):
    job_id = await job_factory(ProcessingState.DONE)
    delete_job_after_exists(monkeypatch, db_sessions, job_id)
    response = await client.get(f"/v1/jobs/{job_id}", headers=reader_headers)
    assert response.status_code == 404, response.text
    assert response.json()["code"] == AppCode.JOB_NOT_FOUND.value



@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.asyncio
async def test_get_job_404_disappeared_before_images(client, reader_headers, job_factory, db_sessions, monkeypatch):
    job_id = await job_factory(ProcessingState.DONE)
    delete_job_before_crud(monkeypatch, db_sessions, job_id, general_routes.general_cruds, "get_job_images")
    response = await client.get(f"/v1/jobs/{job_id}", headers=reader_headers)
    assert response.status_code == 404, response.text
    assert response.json()["code"] == AppCode.JOB_NOT_FOUND.value



@pytest.mark.parametrize("role", ["user", "readonly", "worker", "admin"])
@pytest.mark.parametrize("provided", list(product([False, True], repeat=3)))
@pytest.mark.asyncio
async def test_get_job_200_symmetric_input_links(client, user_headers, readonly_headers, worker_headers,
                                               admin_headers, db_sessions, role, provided):
    from doc_api.api.checkers.job_readiness import queue_ready_jobs
    fields = [f"{kind}_url" for kind in ["image", "alto", "page"]]
    first = {"name": "first.jpg", "order": 0,
             **{field: f"https://files.invalid/{field}" for field, present in zip(fields, provided) if present}}
    response = await client.post("/v1/jobs", headers=user_headers,
                                  json={"images": [first, {"name": "second.jpg", "order": 1}]})
    assert response.status_code == 201, response.text
    created = response.json()["data"]
    for image in created["images"]:
        for field, present in zip(fields, provided):
            assert (field in image) == present
            if present:
                assert image[field] == (first[field] if image["name"] == "first.jpg" else None)
    job_id = created["id"]
    for name in ["first.jpg", "second.jpg"]:
        result = await client.put(f"/v1/jobs/{job_id}/images/{name}/files/image", headers=user_headers,
                                   files={"file": (name, make_white_image_bytes()[0])})
        assert result.status_code == 201, result.text
    if role == "worker":
        async with db_sessions() as db:
            await queue_ready_jobs(db)
        lease = await client.post("/v1/jobs/lease", headers=worker_headers)
        assert lease.json()["code"] == AppCode.JOB_LEASED.value
    headers = {"user": user_headers, "readonly": readonly_headers, "worker": worker_headers, "admin": admin_headers}[role]
    fetched = await client.get(f"/v1/jobs/{job_id}", headers=headers)
    assert fetched.status_code == 200, fetched.text
    for image in fetched.json()["data"]["images"]:
        for field, present in zip(fields, provided):
            assert (field in image) == present
            assert f"{field}_provided" not in image
            if present:
                assert image[field] == (first[field] if image["name"] == "first.jpg" else None)


#
# PUT /v1/jobs/{job_id}/images/{image_id}/files/image - 201, 200, 403, 404, 409, 415, 422, 400, 500
#

@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[0]], ids=[AppCode.IMAGE_UPLOADED.value], indirect=True)
async def test_put_image_201(client, user_headers, created_job):
    job = created_job["created_job"]
    job_id = job["id"]

    name = created_job["payload"]["images"][0]["name"]
    enc = _ename(name)

    img_bytes, ctype = make_white_image_bytes(os.path.splitext(name)[1])
    r = await _put_file(
        client,
        f"/v1/jobs/{job_id}/images/{enc}/files/image",
        "file",
        name,
        img_bytes,
        ctype,
        user_headers,
    )

    assert r.status_code == 201, r.text

    body = r.json()
    assert body["code"] == AppCode.IMAGE_UPLOADED.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_image_201_preserves_deletion_timestamps(client, user_headers, db_sessions, job_with_deletion_timestamps):
    job_id, before = await job_with_deletion_timestamps(base_objects.ProcessingState.NEW)
    response = await client.put(f"/v1/jobs/{job_id}/images/page.jpg/files/image", headers=user_headers, files={"file": ("upload", make_white_image_bytes()[0])})
    assert response.status_code == 201, response.text
    await assert_deletion_timestamps(db_sessions, job_id, before)


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[0]], ids=[AppCode.IMAGE_REUPLOADED.value], indirect=True)
async def test_put_image_200(client, user_headers, created_job):
    job = created_job["created_job"]
    job_id = job["id"]

    name = created_job["payload"]["images"][0]["name"]
    enc = _ename(name)

    img_bytes, ctype = make_white_image_bytes(os.path.splitext(name)[1])
    r = await _put_file(
        client,
        f"/v1/jobs/{job_id}/images/{enc}/files/image",
        "file",
        name,
        img_bytes,
        ctype,
        user_headers,
    )

    assert r.status_code == 201, r.text

    img_bytes, ctype = make_white_image_bytes(os.path.splitext(name)[1])
    r = await _put_file(
        client,
        f"/v1/jobs/{job_id}/images/{enc}/files/image",
        "file",
        name,
        img_bytes,
        ctype,
        user_headers,
    )

    assert r.status_code == 200, r.text

    body = r.json()
    assert body["code"] == AppCode.IMAGE_REUPLOADED.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[0]], ids=[AppCode.IMAGE_NOT_FOUND_FOR_JOB.value], indirect=True)
async def test_put_image_404(client, user_headers, created_job):
    job = created_job["created_job"]
    job_id = job["id"]

    # Pick the first image name from the payload to make the test deterministic
    invalid_name = 'this_is_invalid_name.jpg'
    enc = _ename(invalid_name)

    img_bytes, ctype = make_white_image_bytes(os.path.splitext(invalid_name)[1])
    r = await _put_file(
        client,
        f"/v1/jobs/{job_id}/images/{enc}/files/image",
        "file",
        invalid_name,
        img_bytes,
        ctype,
        user_headers,
    )

    assert r.status_code == 404, r.text

    body = r.json()
    assert body["code"] == AppCode.IMAGE_NOT_FOUND_FOR_JOB.value


@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[0]], ids=[AppCode.JOB_NOT_IN_NEW.value], indirect=True)
async def test_put_image_409(client, user_headers, job_with_required_uploads_by_payload_name):
    job = job_with_required_uploads_by_payload_name["created_job"]
    payload = job_with_required_uploads_by_payload_name["payload"]
    job_id = job["id"]

    name = payload["images"][0]["name"]
    enc = _ename(name)
    img_bytes, ctype = make_white_image_bytes(os.path.splitext(name)[1])
    r = await _put_file(
        client,
        f"/v1/jobs/{job_id}/images/{enc}/files/image",
        "file",
        name,
        img_bytes,
        ctype,
        user_headers,
    )

    assert r.status_code == 409, r.text

    body = r.json()
    assert body["code"] == AppCode.JOB_NOT_IN_NEW.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[0]], ids=[AppCode.IMAGE_INVALID.value], indirect=True)
async def test_put_image_415(client, user_headers, created_job):
    job = created_job["created_job"]
    job_id = job["id"]

    # Pick the first image name from the payload to make the test deterministic
    bad_name = created_job["payload"]["images"][0]["name"]
    enc = _ename(bad_name)

    # Hardcoded invalid file contents and content type
    invalid_bytes = b"This is not a valid image file at all!"
    invalid_ctype = "application/octet-stream"

    # Upload invalid image to endpoint
    r = await _put_file(
        client,
        f"/v1/jobs/{job_id}/images/{enc}/files/image",
        "file",
        bad_name,
        invalid_bytes,
        invalid_ctype,
        user_headers,
    )

    assert r.status_code == 415, r.text

    body = r.json()
    assert body["code"] == AppCode.IMAGE_INVALID.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_image_404_job_not_found(client, user_headers):
    job_id = uuid4()
    response = await client.request('PUT', f'/v1/jobs/{job_id}/images/page.jpg/files/image', headers=user_headers, files={'file': ('page', b'data')})
    assert response.status_code == 404, response.text
    assert response.json()["code"] == AppCode.JOB_NOT_FOUND.value


@pytest.mark.asyncio
async def test_put_image_403_job_access_forbidden(client, user_headers, job_factory, worker_key):
    job_id = await job_factory(base_objects.ProcessingState.NEW, owner_key_id=worker_key.id)
    response = await client.request('PUT', f'/v1/jobs/{job_id}/images/page.jpg/files/image', headers=user_headers, files={'file': ('page', b'data')})
    assert response.status_code == 403, response.text
    assert response.json()["code"] == AppCode.API_KEY_FORBIDDEN_FOR_JOB.value


@pytest.mark.asyncio
@pytest.mark.parametrize("state", [state for state in base_objects.ProcessingState if state != base_objects.ProcessingState.NEW])
async def test_put_image_409_job_not_new(client, user_headers, job_factory, state):
    job_id = await job_factory(state)
    response = await client.request('PUT', f'/v1/jobs/{job_id}/images/page.jpg/files/image', headers=user_headers, files={'file': ('page', b'data')})
    assert response.status_code == 409, response.text
    assert response.json()["code"] == AppCode.JOB_NOT_IN_NEW.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_image_422_invalid_request(client, user_headers):
    response = await client.request('PUT', '/v1/jobs/00000000-0000-0000-0000-000000000001/images/page.jpg/files/image', headers=user_headers)
    assert response.status_code == 422, response.text
    assert response.json()["code"] == AppCode.REQUEST_VALIDATION_ERROR.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_image_500_write_failure(client, user_headers, input_upload_case, db_sessions, monkeypatch):
    case = await input_upload_case("image")
    with monkeypatch.context() as patch:
        patch.setattr(user_routes.cv2, "imwrite", lambda *args: False)
        response = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert_internal_transfer_error(response)
    assert not case.path.exists()
    async with db_sessions() as db:
        assert not getattr(await db.get(case.entity, case.record_id), case.flag)
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW
    retry = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert retry.status_code == 201, retry.text
    async with db_sessions() as db:
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_image_500_database_failure(client, user_headers, input_upload_case, db_sessions, monkeypatch):
    case = await input_upload_case("image")
    with monkeypatch.context() as patch:
        method = 'update_image'
        patch.setattr(user_routes.general_cruds, method, AsyncMock(side_effect=DBError("injected transfer failure")))
        response = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert_internal_transfer_error(response)
    # The file and upload metadata roll back together.
    assert not case.path.exists()
    async with db_sessions() as db:
        assert not getattr(await db.get(case.entity, case.record_id), case.flag)
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW
    retry = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert retry.status_code == 201, retry.text
    async with db_sessions() as db:
        assert getattr(await db.get(case.entity, case.record_id), case.flag)
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_image_400_interrupted_upload(client, user_headers, input_upload_case, db_sessions):
    case = await input_upload_case("image")
    metadata = False
    response = await client.put(case.url, headers=interrupted_upload_headers(user_headers, metadata=metadata),
                                content=interrupted_upload_body(metadata))
    assert response.status_code == 400, response.text
    assert response.json()["code"] == AppCode.HTTP_ERROR.value
    assert "injected transfer failure" not in response.text
    assert not case.path.exists()
    async with db_sessions() as db:
        assert not getattr(await db.get(case.entity, case.record_id), case.flag)
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW
    retry = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert retry.status_code == 201, retry.text


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("failure", ["write", "replace"])
@pytest.mark.asyncio
async def test_put_image_500_reupload_preserves_file(client, user_headers, input_upload_case, db_sessions, monkeypatch, failure):
    case = await input_upload_case("image")
    case.path.parent.mkdir(exist_ok=True)
    old = b"previous uploaded bytes"
    case.path.write_bytes(old)
    case.path.chmod(0o640)
    async with db_sessions.begin() as db:
        setattr(await db.get(case.entity, case.record_id), case.flag, True)
    async with db_sessions() as db:
        before = model.orm2dict(await db.get(case.entity, case.record_id))
    with monkeypatch.context() as patch:
        if failure == "replace":
            real_replace = user_routes.os.replace
            def broken_replace(source, destination):
                if Path(destination) == case.path and ".docapi-tmp-upload-staging-" in str(source):
                    raise OSError("injected transfer failure")
                return real_replace(source, destination)
            patch.setattr(user_routes.os, "replace", broken_replace)
        else:
            def partial_image(filename, image):
                Path(filename).write_bytes(b"partial")
                return False
            patch.setattr(user_routes.cv2, "imwrite", partial_image)
        response = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert_internal_transfer_error(response)
    assert case.path.read_bytes() == old
    assert set(case.path.parent.iterdir()) == {case.path, case.path.with_name(f".{case.path.name}.docapi-save.lock")}
    async with db_sessions() as db:
        assert model.orm2dict(await db.get(case.entity, case.record_id)) == before
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW
    retry = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert retry.status_code == 200, retry.text
    assert case.path.read_bytes() != old
    assert case.path.stat().st_mode & 0o777 == 0o640
    async with db_sessions() as db:
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_image_500_read_failure(client, user_headers, input_upload_case, db_sessions, monkeypatch):
    case = await input_upload_case("image")
    with monkeypatch.context() as patch:
        def broken_read(*args, **kwargs):
            raise OSError("injected transfer failure")
        patch.setattr(tempfile.SpooledTemporaryFile, "read", broken_read)
        response = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert_internal_transfer_error(response)
    assert not case.path.exists()
    async with db_sessions() as db:
        assert not getattr(await db.get(case.entity, case.record_id), case.flag)
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW
    retry = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert retry.status_code == 201, retry.text


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("existing", [False, True], ids=["first-upload", "replacement"])
@pytest.mark.asyncio
async def test_put_image_500_commit_failure(client, user_headers, input_upload_case, db_sessions, reject_upload_commit, existing):
    case = await input_upload_case("image")
    old = b"original input bytes"
    if existing:
        case.path.parent.mkdir(exist_ok=True)
        case.path.write_bytes(old)
        async with db_sessions.begin() as db:
            setattr(await db.get(case.entity, case.record_id), case.flag, True)
    async with db_sessions() as db:
        before = [(case.entity, case.record_id, model.orm2dict(await db.get(case.entity, case.record_id))),
                  (model.Job, case.job_id, model.orm2dict(await db.get(model.Job, case.job_id)))]
    with reject_upload_commit(case.path, old=old if existing else None) as observed:
        response = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert_internal_transfer_error(response)
    assert observed == [True]
    assert case.path.exists() == existing
    if existing:
        assert case.path.read_bytes() == old
    assert not list(case.path.parent.glob(case.path.name + ".docapi-tmp-*"))
    await assert_records_unchanged(db_sessions, before)
    retry = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert retry.status_code == (200 if existing else 201), retry.text
    async with db_sessions() as db:
        assert getattr(await db.get(case.entity, case.record_id), case.flag)
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW
    assert not list(case.path.parent.glob(case.path.name + ".docapi-tmp-*"))


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_image_201_concurrent_inputs_queue_job(client, user_headers, db_sessions, monkeypatch):
    from doc_api.api.checkers import job_readiness
    from doc_api.api import file_saving as file_helpers

    response = await client.post("/v1/jobs", headers=user_headers,
        json={"images": [{"name": "first.jpg", "order": 0}, {"name": "second.jpg", "order": 1}]})
    assert response.status_code == 201, response.text
    job_id = UUID(response.json()["data"]["id"])
    both_staged = asyncio.Event()
    release = asyncio.Event()
    original = file_helpers.FileSaveTransaction.install
    staged = []

    async def install(save):
        staged.append(Path(save.staged))
        if len(staged) == 2:
            both_staged.set()
        await release.wait()
        await original(save)

    tasks = []
    with monkeypatch.context() as patch:
        patch.setattr(file_helpers.FileSaveTransaction, "install", install)
        try:
            for name in ("first.jpg", "second.jpg"):
                tasks.append(asyncio.create_task(client.put(f"/v1/jobs/{job_id}/images/{name}/files/image",
                    headers=user_headers, files={"file": (name, make_white_image_bytes()[0])})))
            await asyncio.wait_for(both_staged.wait(), timeout=10)
            assert all(path.stat().st_size > 0 for path in staged)
            async with db_sessions() as db:
                await job_readiness.queue_ready_jobs(db)
            async with db_sessions() as db:
                assert (await db.get(model.Job, job_id)).state == ProcessingState.NEW
            release.set()
            responses = await asyncio.wait_for(asyncio.gather(*tasks), timeout=10)
        finally:
            release.set()
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
    assert all(response.status_code == 201 for response in responses)
    async with db_sessions() as db:
        assert (await db.get(model.Job, job_id)).state == ProcessingState.NEW
    async with db_sessions() as db:
        await job_readiness.queue_ready_jobs(db)
    async with db_sessions() as db:
        assert (await db.get(model.Job, job_id)).state == ProcessingState.QUEUED
    assert not list((Path(config.JOBS_DIR) / str(job_id)).glob("*.docapi-tmp-*"))

@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_image_201_parallel_input_formats(client, user_headers, db_sessions, monkeypatch):
    from doc_api.api.checkers import job_readiness
    from doc_api.api import file_saving as file_helpers
    from doc_api.tests.dummy_data import VALID_ALTO_XML, VALID_PAGE_XML

    response = await client.post("/v1/jobs", headers=user_headers, json={
        "images": [{"name": "page.jpg", "order": 0}],
        "alto_required": True, "page_required": True, "meta_json_required": True})
    assert response.status_code == 201, response.text
    job_id = UUID(response.json()["data"]["id"])
    staged = []
    ready = asyncio.Event()
    release = asyncio.Event()
    original = file_helpers.FileSaveTransaction.install

    async def install(save):
        staged.append(Path(save.staged))
        if len(staged) == 4:
            ready.set()
        await release.wait()
        await original(save)

    tasks = []
    with monkeypatch.context() as patch:
        patch.setattr(file_helpers.FileSaveTransaction, "install", install)
        try:
            for kind, data in [("image", make_white_image_bytes()[0]),
                               ("alto", VALID_ALTO_XML), ("page", VALID_PAGE_XML)]:
                tasks.append(asyncio.create_task(client.put(
                    f"/v1/jobs/{job_id}/images/page.jpg/files/{kind}", headers=user_headers,
                    files={"file": ("page", data)})))
            tasks.append(asyncio.create_task(client.put(f"/v1/jobs/{job_id}/files/metadata",
                headers=user_headers, json={"source": "parallel"})))
            await asyncio.wait_for(ready.wait(), timeout=10)
            assert len(set(staged)) == 4
            assert all(path.stat().st_size > 0 for path in staged)
            release.set()
            responses = await asyncio.wait_for(asyncio.gather(*tasks), timeout=10)
        finally:
            release.set()
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
    assert [response.status_code for response in responses] == [201] * 4, [r.text for r in responses]
    async with db_sessions() as db:
        assert (await db.get(model.Job, job_id)).state == ProcessingState.NEW
    async with db_sessions() as db:
        await job_readiness.queue_ready_jobs(db)
    async with db_sessions() as db:
        assert (await db.get(model.Job, job_id)).state == ProcessingState.QUEUED
    assert not list((Path(config.JOBS_DIR) / str(job_id)).glob("*.docapi-tmp-*"))


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("kind", ["image", "alto", "page", "metadata"])
@pytest.mark.asyncio
async def test_put_input_409_file_save_in_progress(client, user_headers, input_upload_case, monkeypatch, db_sessions, kind):
    from doc_api.tests.helpers import assert_file_save_conflict
    case = await input_upload_case(kind)
    await assert_file_save_conflict(client, method="PUT", url=case.url, headers=user_headers,
                                   kwargs=case.kwargs, path=case.path,
                                   monkeypatch=monkeypatch, db_sessions=db_sessions)


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["queue", "cancel"])
async def test_put_image_409_state_changed_during_staging(client, user_headers, input_upload_case, db_sessions, monkeypatch, change):
    from doc_api.api.checkers import job_readiness
    from doc_api.api import file_saving as file_helpers
    case = await input_upload_case("image")
    old = b"original image"
    case.path.parent.mkdir(exist_ok=True)
    case.path.write_bytes(old)
    async with db_sessions.begin() as db:
        (await db.get(case.entity, case.record_id)).image_uploaded = True
    original = file_helpers.FileSaveTransaction.install

    async def install(save):
        if change == "queue":
            async with db_sessions() as db:
                await job_readiness.queue_ready_jobs(db)
        else:
            response = await client.patch(f"/v1/jobs/{case.job_id}", headers=user_headers,
                                          json={"state": ProcessingState.CANCELLED.value})
            assert response.status_code == 200, response.text
        await original(save)

    monkeypatch.setattr(file_helpers.FileSaveTransaction, "install", install)
    response = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert response.status_code == 409, response.text
    assert response.json()["code"] == AppCode.JOB_NOT_IN_NEW.value
    assert case.path.read_bytes() == old
    assert not list(case.path.parent.glob("*.docapi-tmp-*"))

@pytest.mark.asyncio
async def test_put_image_500_restore_before_readiness_unlock(client, user_headers, input_upload_case, db_sessions, monkeypatch):
    from sqlalchemy.ext.asyncio import AsyncSession
    from doc_api.api.checkers import job_readiness
    case = await input_upload_case("image")
    old = b"previous image"
    case.path.parent.mkdir(exist_ok=True)
    case.path.write_bytes(old)
    async with db_sessions.begin() as db:
        (await db.get(case.entity, case.record_id)).image_uploaded = True
    original_rollback = AsyncSession.rollback
    checked = False

    async def rollback(db):
        nonlocal checked
        if db.info.get("file_save_transaction"):
            assert case.path.read_bytes() == old
            # The job remains locked until its file and metadata agree again.
            async with db_sessions() as checker:
                await asyncio.wait_for(job_readiness.queue_ready_jobs(checker), timeout=5)
            async with db_sessions() as reader:
                assert (await reader.get(model.Job, case.job_id)).state == ProcessingState.NEW
            checked = True
        await original_rollback(db)

    monkeypatch.setattr(AsyncSession, "rollback", rollback)
    monkeypatch.setattr(user_routes.general_cruds, "update_image",
                        AsyncMock(side_effect=DBError("injected transfer failure")))
    response = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert_internal_transfer_error(response)
    assert checked
    assert case.path.read_bytes() == old
    async with db_sessions() as db:
        await job_readiness.queue_ready_jobs(db)
    async with db_sessions() as db:
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.QUEUED



@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("variant", ["missing_boundary", "invalid_body"])
@pytest.mark.asyncio
async def test_put_image_400_multipart(client, user_headers, input_upload_case, db_sessions, variant):
    case = await input_upload_case("image")
    await assert_multipart_rejected(client, user_headers, case, db_sessions,
                                    method="PUT", variant=variant)


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("variant", ["wrong_field", "empty_filename", "text_field"])
@pytest.mark.asyncio
async def test_put_image_422_multipart(client, user_headers, input_upload_case, db_sessions, variant):
    case = await input_upload_case("image")
    await assert_multipart_rejected(client, user_headers, case, db_sessions,
                                    method="PUT", variant=variant)



@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_image_500_unexpected_crud_result(client, user_headers, input_upload_case, db_sessions,
                                                    monkeypatch, invariant_errors):
    case = await input_upload_case("image")
    code = AppCode.API_KEY_VALID
    monkeypatch.setattr(user_routes.general_cruds, "update_image", AsyncMock(return_value=code))
    response = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert_route_invariant(response, invariant_errors, code)
    assert not case.path.exists()
    assert not list(case.path.parent.glob("*.docapi-tmp-*"))
    async with db_sessions() as db:
        assert not getattr(await db.get(case.entity, case.record_id), case.flag)



@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("deleted", ["job", "image"])
@pytest.mark.asyncio
async def test_put_image_404_disappeared_before_install(client, user_headers, input_upload_case,
                                                        db_sessions, monkeypatch, deleted):
    case = await input_upload_case("image")
    case.path.parent.mkdir(exist_ok=True)
    case.path.write_bytes(b"previous file")
    entity, record_id = (model.Job, case.job_id) if deleted == "job" else (case.entity, case.record_id)
    delete_before_file_install(monkeypatch, db_sessions, entity, record_id)
    response = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert response.status_code == 404, response.text
    expected = AppCode.JOB_NOT_FOUND if deleted == "job" else AppCode.IMAGE_NOT_FOUND_FOR_JOB
    assert response.json()["code"] == expected.value
    assert case.path.read_bytes() == b"previous file"
    assert not list(case.path.parent.glob("*.docapi-tmp-*"))


@pytest.mark.asyncio
async def test_put_image_201_manager_other_owner(client, manager_headers, input_upload_case):
    case = await input_upload_case("image")
    response = await client.put(case.url, headers=manager_headers, **case.kwargs)
    assert response.status_code == 201, response.text
    assert case.path.exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("state", [state for state in ProcessingState if state != ProcessingState.NEW])
async def test_put_image_409_manager_job_not_new(client, manager_headers, input_upload_case, db_sessions, state):
    case = await input_upload_case("image")
    async with db_sessions.begin() as db:
        (await db.get(model.Job, case.job_id)).state = state
    response = await client.put(case.url, headers=manager_headers, **case.kwargs)
    assert response.status_code == 409, response.text
    assert response.json()["code"] == AppCode.JOB_NOT_IN_NEW.value
    assert not case.path.exists()


#
# PUT /v1/jobs/{job_id}/images/{image_id}/files/alto - 201, 200, 400, 403, 404, 409, 422, 500
#

@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[2]], ids=[AppCode.ALTO_UPLOADED.value], indirect=True)
async def test_put_alto_201(client, user_headers, created_job):
    job = created_job["created_job"]
    job_id = job["id"]

    name = created_job["payload"]["images"][0]["name"]
    enc = _ename(name)

    r = await _put_file(
        client,
        f"/v1/jobs/{job_id}/images/{enc}/files/alto",
        "file",
        f"{name.rsplit('.', 1)[0]}.xml",
        VALID_ALTO_XML,
        "application/xml",
        user_headers,
    )

    assert r.status_code == 201, r.text

    body = r.json()
    assert body["code"] == AppCode.ALTO_UPLOADED.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_alto_201_preserves_deletion_timestamps(client, user_headers, db_sessions, job_with_deletion_timestamps):
    job_id, before = await job_with_deletion_timestamps(base_objects.ProcessingState.NEW)
    response = await client.put(f"/v1/jobs/{job_id}/images/page.jpg/files/alto", headers=user_headers, files={"file": ("upload", VALID_ALTO_XML)})
    assert response.status_code == 201, response.text
    await assert_deletion_timestamps(db_sessions, job_id, before)


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[2]], ids=[AppCode.ALTO_REUPLOADED.value], indirect=True)
async def test_put_alto_200(client, user_headers, created_job):
    job = created_job["created_job"]
    job_id = job["id"]

    name = created_job["payload"]["images"][0]["name"]
    enc = _ename(name)

    r = await _put_file(
        client,
        f"/v1/jobs/{job_id}/images/{enc}/files/alto",
        "file",
        f"{name.rsplit('.', 1)[0]}.xml",
        VALID_ALTO_XML,
        "application/xml",
        user_headers,
    )

    assert r.status_code == 201, r.text

    r = await _put_file(
        client,
        f"/v1/jobs/{job_id}/images/{enc}/files/alto",
        "file",
        f"{name.rsplit('.', 1)[0]}.xml",
        VALID_ALTO_XML,
        "application/xml",
        user_headers,
    )

    assert r.status_code == 200, r.text

    body = r.json()
    assert body["code"] == AppCode.ALTO_REUPLOADED.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[2]], ids=[AppCode.XML_PARSE_ERROR.value], indirect=True)
async def test_put_alto_400(client, user_headers, created_job):
    job = created_job["created_job"]
    job_id = job["id"]

    name = created_job["payload"]["images"][0]["name"]
    enc = _ename(name)

    invalid_xml = b"<this is not valid xml>"

    r = await _put_file(
        client,
        f"/v1/jobs/{job_id}/images/{enc}/files/alto",
        "file",
        f"{name.rsplit('.', 1)[0]}.xml",
        invalid_xml,
        "application/xml",
        user_headers,
    )

    assert r.status_code == 400, r.text

    body = r.json()
    assert body["code"] == AppCode.XML_PARSE_ERROR.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[2]], ids=[AppCode.IMAGE_NOT_FOUND_FOR_JOB.value], indirect=True)
async def test_put_alto_404(client, user_headers, created_job):
    job = created_job["created_job"]
    job_id = job["id"]

    invalid_name = 'this_is_invalid_name.jpg'
    enc = _ename(invalid_name)

    r = await _put_file(
        client,
        f"/v1/jobs/{job_id}/images/{enc}/files/alto",
        "file",
        f"{invalid_name.rsplit('.', 1)[0]}.xml",
        VALID_ALTO_XML,
        "application/xml",
        user_headers,
    )

    assert r.status_code == 404, r.text

    body = r.json()
    assert body["code"] == AppCode.IMAGE_NOT_FOUND_FOR_JOB.value


@pytest.mark.parametrize("user_role", ["user", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[0]], ids=[AppCode.ALTO_NOT_REQUIRED.value], indirect=True)
async def test_put_alto_409_alto_not_required(client, user_headers, created_job):
    job = created_job["created_job"]
    job_id = job["id"]

    name = created_job["payload"]["images"][0]["name"]
    enc = _ename(name)

    r = await _put_file(
        client,
        f"/v1/jobs/{job_id}/images/{enc}/files/alto",
        "file",
        f"{name.rsplit('.', 1)[0]}.xml",
        VALID_ALTO_XML,
        "application/xml",
        user_headers,
    )

    assert r.status_code == 409, r.text

    body = r.json()
    assert body["code"] == AppCode.ALTO_NOT_REQUIRED.value


@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[2]], ids=[AppCode.JOB_NOT_IN_NEW.value], indirect=True)
async def test_put_alto_409_job_not_in_new(client, user_headers, job_with_required_uploads_by_payload_name):
    job = job_with_required_uploads_by_payload_name["created_job"]
    payload = job_with_required_uploads_by_payload_name["payload"]
    job_id = job["id"]

    name = payload["images"][0]["name"]
    enc = _ename(name)

    r = await _put_file(
        client,
        f"/v1/jobs/{job_id}/images/{enc}/files/alto",
        "file",
        f"{name.rsplit('.', 1)[0]}.xml",
        VALID_ALTO_XML,
        "application/xml",
        user_headers,
    )

    assert r.status_code == 409, r.text

    body = r.json()
    assert body["code"] == AppCode.JOB_NOT_IN_NEW.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[2]], ids=[AppCode.ALTO_SCHEMA_INVALID.value], indirect=True)
async def test_put_alto_422(client, user_headers, created_job):
    job = created_job["created_job"]
    job_id = job["id"]

    name = created_job["payload"]["images"][0]["name"]
    enc = _ename(name)

    invalid_alto_xml = b"""<?xml version="1.0" encoding="UTF-8"?>
                            <halto xmlns="http://www.loc.gov/standards/alto/ns-v4#">
                              <Layout></Layout>
                            </halto>"""
    r = await _put_file(
        client,
        f"/v1/jobs/{job_id}/images/{enc}/files/alto",
        "file",
        f"{name.rsplit('.', 1)[0]}.xml",
        invalid_alto_xml,
        "application/xml",
        user_headers,
    )

    assert r.status_code == 422, r.text

    body = r.json()
    assert body["code"] == AppCode.ALTO_SCHEMA_INVALID.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_alto_404_job_not_found(client, user_headers):
    job_id = uuid4()
    response = await client.request('PUT', f'/v1/jobs/{job_id}/images/page.jpg/files/alto', headers=user_headers, files={'file': ('page', b'data')})
    assert response.status_code == 404, response.text
    assert response.json()["code"] == AppCode.JOB_NOT_FOUND.value


@pytest.mark.asyncio
async def test_put_alto_403_job_access_forbidden(client, user_headers, job_factory, worker_key):
    job_id = await job_factory(base_objects.ProcessingState.NEW, owner_key_id=worker_key.id)
    response = await client.request('PUT', f'/v1/jobs/{job_id}/images/page.jpg/files/alto', headers=user_headers, files={'file': ('page', b'data')})
    assert response.status_code == 403, response.text
    assert response.json()["code"] == AppCode.API_KEY_FORBIDDEN_FOR_JOB.value


@pytest.mark.asyncio
@pytest.mark.parametrize("state", [state for state in base_objects.ProcessingState if state != base_objects.ProcessingState.NEW])
async def test_put_alto_409_job_not_new(client, user_headers, job_factory, state):
    job_id = await job_factory(state)
    response = await client.request('PUT', f'/v1/jobs/{job_id}/images/page.jpg/files/alto', headers=user_headers, files={'file': ('page', b'data')})
    assert response.status_code == 409, response.text
    assert response.json()["code"] == AppCode.JOB_NOT_IN_NEW.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_alto_422_invalid_request(client, user_headers):
    response = await client.request('PUT', '/v1/jobs/00000000-0000-0000-0000-000000000001/images/page.jpg/files/alto', headers=user_headers)
    assert response.status_code == 422, response.text
    assert response.json()["code"] == AppCode.REQUEST_VALIDATION_ERROR.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("option", ['namespace', 'has_layout', 'has_page', 'has_text'])
async def test_put_alto_422_optional_validation(client, user_headers, job_with_deletion_timestamps, monkeypatch, option):
    monkeypatch.setattr(config, "ALTO_VALIDATION", {**{key: False for key in config.ALTO_VALIDATION}, "root": True, option: True})
    job_id, _ = await job_with_deletion_timestamps(ProcessingState.NEW)
    response = await client.put(f"/v1/jobs/{job_id}/images/page.jpg/files/alto", headers=user_headers,
                                files={"file": ("input.xml", b"<alto/>")})
    assert response.status_code == 422, response.text
    assert response.json()["code"] == AppCode.ALTO_SCHEMA_INVALID.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_alto_201_root_validation_disabled(client, user_headers, job_with_deletion_timestamps, monkeypatch):
    monkeypatch.setattr(config, "ALTO_VALIDATION", {key: False for key in config.ALTO_VALIDATION})
    job_id, _ = await job_with_deletion_timestamps(ProcessingState.NEW)
    response = await client.put(f"/v1/jobs/{job_id}/images/page.jpg/files/alto", headers=user_headers,
                                files={"file": ("input.xml", b"<other/>")})
    assert response.status_code == 201, response.text


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_alto_500_write_failure(client, user_headers, input_upload_case, db_sessions, monkeypatch):
    case = await input_upload_case("alto")
    with monkeypatch.context() as patch:
        real_open = builtins.open
        def broken_open(filename, *args, **kwargs):
            if Path(filename).parent == case.path.parent:
                raise OSError("injected transfer failure")
            return real_open(filename, *args, **kwargs)
        patch.setattr(user_routes, "open", broken_open, raising=False)
        response = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert_internal_transfer_error(response)
    assert not case.path.exists()
    async with db_sessions() as db:
        assert not getattr(await db.get(case.entity, case.record_id), case.flag)
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW
    retry = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert retry.status_code == 201, retry.text
    async with db_sessions() as db:
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_alto_500_database_failure(client, user_headers, input_upload_case, db_sessions, monkeypatch):
    case = await input_upload_case("alto")
    with monkeypatch.context() as patch:
        method = 'update_image'
        patch.setattr(user_routes.general_cruds, method, AsyncMock(side_effect=DBError("injected transfer failure")))
        response = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert_internal_transfer_error(response)
    # The file and upload metadata roll back together.
    assert not case.path.exists()
    async with db_sessions() as db:
        assert not getattr(await db.get(case.entity, case.record_id), case.flag)
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW
    retry = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert retry.status_code == 201, retry.text
    async with db_sessions() as db:
        assert getattr(await db.get(case.entity, case.record_id), case.flag)
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_alto_400_interrupted_upload(client, user_headers, input_upload_case, db_sessions):
    case = await input_upload_case("alto")
    metadata = False
    response = await client.put(case.url, headers=interrupted_upload_headers(user_headers, metadata=metadata),
                                content=interrupted_upload_body(metadata))
    assert response.status_code == 400, response.text
    assert response.json()["code"] == AppCode.HTTP_ERROR.value
    assert "injected transfer failure" not in response.text
    assert not case.path.exists()
    async with db_sessions() as db:
        assert not getattr(await db.get(case.entity, case.record_id), case.flag)
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW
    retry = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert retry.status_code == 201, retry.text


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("failure", ["write", "replace"])
@pytest.mark.asyncio
async def test_put_alto_500_reupload_preserves_file(client, user_headers, input_upload_case, db_sessions, monkeypatch, failure):
    case = await input_upload_case("alto")
    case.path.parent.mkdir(exist_ok=True)
    old = b"previous uploaded bytes"
    case.path.write_bytes(old)
    case.path.chmod(0o640)
    async with db_sessions.begin() as db:
        setattr(await db.get(case.entity, case.record_id), case.flag, True)
    async with db_sessions() as db:
        before = model.orm2dict(await db.get(case.entity, case.record_id))
    with monkeypatch.context() as patch:
        if failure == "replace":
            real_replace = user_routes.os.replace
            def broken_replace(source, destination):
                if Path(destination) == case.path and ".docapi-tmp-upload-staging-" in str(source):
                    raise OSError("injected transfer failure")
                return real_replace(source, destination)
            patch.setattr(user_routes.os, "replace", broken_replace)
        else:
            real_open = builtins.open
            def broken_open(filename, *args, **kwargs):
                opened = real_open(filename, *args, **kwargs)
                if Path(filename).parent != case.path.parent:
                    return opened
                @contextmanager
                def partial_writer():
                    with opened as file:
                        def write(data):
                            file.write(data[:1])
                            raise OSError("injected transfer failure")
                        yield SimpleNamespace(write=write)
                return partial_writer()
            patch.setattr(user_routes, "open", broken_open, raising=False)
        response = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert_internal_transfer_error(response)
    assert case.path.read_bytes() == old
    assert set(case.path.parent.iterdir()) == {case.path, case.path.with_name(f".{case.path.name}.docapi-save.lock")}
    async with db_sessions() as db:
        assert model.orm2dict(await db.get(case.entity, case.record_id)) == before
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW
    retry = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert retry.status_code == 200, retry.text
    assert case.path.read_bytes() != old
    assert case.path.stat().st_mode & 0o777 == 0o640
    async with db_sessions() as db:
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_alto_500_read_failure(client, user_headers, input_upload_case, db_sessions, monkeypatch):
    case = await input_upload_case("alto")
    with monkeypatch.context() as patch:
        def broken_read(*args, **kwargs):
            raise OSError("injected transfer failure")
        patch.setattr(tempfile.SpooledTemporaryFile, "read", broken_read)
        response = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert_internal_transfer_error(response)
    assert not case.path.exists()
    async with db_sessions() as db:
        assert not getattr(await db.get(case.entity, case.record_id), case.flag)
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW
    retry = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert retry.status_code == 201, retry.text


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("existing", [False, True], ids=["first-upload", "replacement"])
@pytest.mark.asyncio
async def test_put_alto_500_commit_failure(client, user_headers, input_upload_case, db_sessions, reject_upload_commit, existing):
    case = await input_upload_case("alto")
    old = b"original input bytes"
    if existing:
        case.path.parent.mkdir(exist_ok=True)
        case.path.write_bytes(old)
        async with db_sessions.begin() as db:
            setattr(await db.get(case.entity, case.record_id), case.flag, True)
    async with db_sessions() as db:
        before = [(case.entity, case.record_id, model.orm2dict(await db.get(case.entity, case.record_id))),
                  (model.Job, case.job_id, model.orm2dict(await db.get(model.Job, case.job_id)))]
    with reject_upload_commit(case.path, old=old if existing else None) as observed:
        response = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert_internal_transfer_error(response)
    assert observed == [True]
    assert case.path.exists() == existing
    if existing:
        assert case.path.read_bytes() == old
    assert not list(case.path.parent.glob(case.path.name + ".docapi-tmp-*"))
    await assert_records_unchanged(db_sessions, before)
    retry = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert retry.status_code == (200 if existing else 201), retry.text
    async with db_sessions() as db:
        assert getattr(await db.get(case.entity, case.record_id), case.flag)
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW
    assert not list(case.path.parent.glob(case.path.name + ".docapi-tmp-*"))



@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("variant", ["unicode", "utf16", "deep", "large"])
@pytest.mark.asyncio
async def test_put_alto_201_generated_xml(client, user_headers, input_upload_case, db_sessions, monkeypatch, variant):
    case = await input_upload_case("alto")
    monkeypatch.setattr(config, "ALTO_VALIDATION", {key: True for key in config.ALTO_VALIDATION})
    payload = make_xml_payload("alto", variant)
    if variant == "large":
        assert len(payload) > 1024 ** 2  # Exercise multipart's disk-spooling path.
    await assert_generated_xml_save(client, user_headers, case, db_sessions, payload=payload,
                                    status=201, code=AppCode.ALTO_UPLOADED)


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("variant", ["truncated", "invalid_encoding", "entity", "empty"])
@pytest.mark.asyncio
async def test_put_alto_400_generated_xml(client, user_headers, input_upload_case, db_sessions, variant):
    case = await input_upload_case("alto")
    await assert_generated_xml_save(client, user_headers, case, db_sessions,
                                    payload=make_xml_payload("alto", variant),
                                    status=400, code=AppCode.XML_PARSE_ERROR)


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("enabled", xml_validation_combinations("alto", accepted=True),
                         ids=lambda enabled: "+".join(enabled) or "none")
@pytest.mark.asyncio
async def test_put_alto_201_validation_combinations(client, user_headers, input_upload_case,
                                                         db_sessions, monkeypatch, enabled):
    case = await input_upload_case("alto")
    monkeypatch.setattr(config, "ALTO_VALIDATION", {key: key in enabled for key in config.ALTO_VALIDATION})
    await assert_generated_xml_save(client, user_headers, case, db_sessions,
                                    payload=make_xml_payload("alto", "validation_combinations"),
                                    status=201, code=AppCode.ALTO_UPLOADED)


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("enabled", xml_validation_combinations("alto", accepted=False),
                         ids=lambda enabled: "+".join(enabled) or "none")
@pytest.mark.asyncio
async def test_put_alto_422_validation_combinations(client, user_headers, input_upload_case,
                                                         db_sessions, monkeypatch, enabled):
    case = await input_upload_case("alto")
    monkeypatch.setattr(config, "ALTO_VALIDATION", {key: key in enabled for key in config.ALTO_VALIDATION})
    await assert_generated_xml_save(client, user_headers, case, db_sessions,
                                    payload=make_xml_payload("alto", "validation_combinations"),
                                    status=422, code=AppCode.ALTO_SCHEMA_INVALID)



@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("variant", ["missing_boundary", "invalid_body"])
@pytest.mark.asyncio
async def test_put_alto_400_multipart(client, user_headers, input_upload_case, db_sessions, variant):
    case = await input_upload_case("alto")
    await assert_multipart_rejected(client, user_headers, case, db_sessions,
                                    method="PUT", variant=variant)


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("variant", ["wrong_field", "empty_filename", "text_field"])
@pytest.mark.asyncio
async def test_put_alto_422_multipart(client, user_headers, input_upload_case, db_sessions, variant):
    case = await input_upload_case("alto")
    await assert_multipart_rejected(client, user_headers, case, db_sessions,
                                    method="PUT", variant=variant)



@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_alto_500_unexpected_crud_result(client, user_headers, input_upload_case, db_sessions,
                                                    monkeypatch, invariant_errors):
    case = await input_upload_case("alto")
    code = AppCode.API_KEY_VALID
    monkeypatch.setattr(user_routes.general_cruds, "update_image", AsyncMock(return_value=code))
    response = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert_route_invariant(response, invariant_errors, code)
    assert not case.path.exists()
    assert not list(case.path.parent.glob("*.docapi-tmp-*"))
    async with db_sessions() as db:
        assert not getattr(await db.get(case.entity, case.record_id), case.flag)



@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("deleted", ["job", "image"])
@pytest.mark.asyncio
async def test_put_alto_404_disappeared_before_install(client, user_headers, input_upload_case,
                                                        db_sessions, monkeypatch, deleted):
    case = await input_upload_case("alto")
    case.path.parent.mkdir(exist_ok=True)
    case.path.write_bytes(b"previous file")
    entity, record_id = (model.Job, case.job_id) if deleted == "job" else (case.entity, case.record_id)
    delete_before_file_install(monkeypatch, db_sessions, entity, record_id)
    response = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert response.status_code == 404, response.text
    expected = AppCode.JOB_NOT_FOUND if deleted == "job" else AppCode.IMAGE_NOT_FOUND_FOR_JOB
    assert response.json()["code"] == expected.value
    assert case.path.read_bytes() == b"previous file"
    assert not list(case.path.parent.glob("*.docapi-tmp-*"))


#
# PUT /v1/jobs/{job_id}/images/{image_id}/files/page - 201, 200, 400, 403, 404, 409, 422, 500
#

@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[3]], ids=[AppCode.PAGE_UPLOADED.value], indirect=True)
async def test_put_page_201(client, user_headers, created_job):
    job = created_job["created_job"]
    job_id = job["id"]

    name = created_job["payload"]["images"][0]["name"]
    enc = _ename(name)
    r = await _put_file(
        client,
        f"/v1/jobs/{job_id}/images/{enc}/files/page",
        "file",
        f"{name.rsplit('.', 1)[0]}.xml",
        VALID_PAGE_XML,
        "application/xml",
        user_headers,
    )

    assert r.status_code == 201, r.text

    body = r.json()
    assert body["code"] == AppCode.PAGE_UPLOADED.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_page_201_preserves_deletion_timestamps(client, user_headers, db_sessions, job_with_deletion_timestamps):
    job_id, before = await job_with_deletion_timestamps(base_objects.ProcessingState.NEW)
    response = await client.put(f"/v1/jobs/{job_id}/images/page.jpg/files/page", headers=user_headers, files={"file": ("upload", VALID_PAGE_XML)})
    assert response.status_code == 201, response.text
    await assert_deletion_timestamps(db_sessions, job_id, before)


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[3]], ids=[AppCode.PAGE_REUPLOADED.value], indirect=True)
async def test_put_page_200(client, user_headers, created_job):
    job = created_job["created_job"]
    job_id = job["id"]

    name = created_job["payload"]["images"][0]["name"]
    enc = _ename(name)

    r = await _put_file(
        client,
        f"/v1/jobs/{job_id}/images/{enc}/files/page",
        "file",
        f"{name.rsplit('.', 1)[0]}.xml",
        VALID_PAGE_XML,
        "application/xml",
        user_headers,
    )

    assert r.status_code == 201, r.text

    r = await _put_file(
        client,
        f"/v1/jobs/{job_id}/images/{enc}/files/page",
        "file",
        f"{name.rsplit('.', 1)[0]}.xml",
        VALID_PAGE_XML,
        "application/xml",
        user_headers,
    )

    assert r.status_code == 200, r.text

    body = r.json()
    assert body["code"] == AppCode.PAGE_REUPLOADED.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[3]], ids=[AppCode.XML_PARSE_ERROR], indirect=True)
async def test_put_page_400(client, user_headers, created_job):
    job = created_job["created_job"]
    job_id = job["id"]

    name = created_job["payload"]["images"][0]["name"]
    enc = _ename(name)

    invalid_xml = b"<this is not valid xml>"

    r = await _put_file(
        client,
        f"/v1/jobs/{job_id}/images/{enc}/files/page",
        "file",
        f"{name.rsplit('.', 1)[0]}.xml",
        invalid_xml,
        "application/xml",
        user_headers,
    )

    assert r.status_code == 400, r.text

    body = r.json()
    assert body["code"] == AppCode.XML_PARSE_ERROR.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[3]], ids=[AppCode.IMAGE_NOT_FOUND_FOR_JOB.value], indirect=True)
async def test_put_page_404(client, user_headers, created_job):
    job = created_job["created_job"]
    job_id = job["id"]

    invalid_name = 'this_is_invalid_name.jpg'
    enc = _ename(invalid_name)

    r = await _put_file(
        client,
        f"/v1/jobs/{job_id}/images/{enc}/files/page",
        "file",
        f"{invalid_name.rsplit('.', 1)[0]}.xml",
        VALID_PAGE_XML,
        "application/xml",
        user_headers,
    )

    assert r.status_code == 404, r.text

    body = r.json()
    assert body["code"] == AppCode.IMAGE_NOT_FOUND_FOR_JOB.value


@pytest.mark.parametrize("user_role", ["user", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[0]], ids=[AppCode.PAGE_NOT_REQUIRED.value], indirect=True)
async def test_put_page_409_page_not_required(client, user_headers, created_job):
    job = created_job["created_job"]
    job_id = job["id"]

    name = created_job["payload"]["images"][0]["name"]
    enc = _ename(name)

    r = await _put_file(
        client,
        f"/v1/jobs/{job_id}/images/{enc}/files/page",
        "file",
        f"{name.rsplit('.', 1)[0]}.xml",
        VALID_PAGE_XML,
        "application/xml",
        user_headers,
    )

    assert r.status_code == 409, r.text

    body = r.json()
    assert body["code"] == AppCode.PAGE_NOT_REQUIRED.value


@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[3]], ids=[AppCode.JOB_NOT_IN_NEW.value], indirect=True)
async def test_put_page_409_job_not_in_new(client, user_headers, job_with_required_uploads_by_payload_name):
    job = job_with_required_uploads_by_payload_name["created_job"]
    payload = job_with_required_uploads_by_payload_name["payload"]
    job_id = job["id"]

    name = payload["images"][0]["name"]
    enc = _ename(name)

    r = await _put_file(
        client,
        f"/v1/jobs/{job_id}/images/{enc}/files/page",
        "file",
        f"{name.rsplit('.', 1)[0]}.xml",
        VALID_PAGE_XML,
        "application/xml",
        user_headers,
    )

    assert r.status_code == 409, r.text

    body = r.json()
    assert body["code"] == AppCode.JOB_NOT_IN_NEW.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[3]], ids=[AppCode.PAGE_SCHEMA_INVALID.value], indirect=True)
async def test_put_page_422(client, user_headers, created_job):
    job = created_job["created_job"]
    job_id = job["id"]

    name = created_job["payload"]["images"][0]["name"]
    enc = _ename(name)

    invalid_page_xml = b"""<?xml version="1.0" encoding="UTF-8"?>
                            <hpage xmlns="http://schema.primaresearch.org/PAGE/gts/pagecontent/2013-07-15">
                              <Layout></Layout>
                            </hpage>"""
    r = await _put_file(
        client,
        f"/v1/jobs/{job_id}/images/{enc}/files/page",
        "file",
        f"{name.rsplit('.', 1)[0]}.xml",
        invalid_page_xml,
        "application/xml",
        user_headers,
    )

    assert r.status_code == 422, r.text

    body = r.json()
    assert body["code"] == AppCode.PAGE_SCHEMA_INVALID.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_page_404_job_not_found(client, user_headers):
    job_id = uuid4()
    response = await client.request('PUT', f'/v1/jobs/{job_id}/images/page.jpg/files/page', headers=user_headers, files={'file': ('page', b'data')})
    assert response.status_code == 404, response.text
    assert response.json()["code"] == AppCode.JOB_NOT_FOUND.value


@pytest.mark.asyncio
async def test_put_page_403_job_access_forbidden(client, user_headers, job_factory, worker_key):
    job_id = await job_factory(base_objects.ProcessingState.NEW, owner_key_id=worker_key.id)
    response = await client.request('PUT', f'/v1/jobs/{job_id}/images/page.jpg/files/page', headers=user_headers, files={'file': ('page', b'data')})
    assert response.status_code == 403, response.text
    assert response.json()["code"] == AppCode.API_KEY_FORBIDDEN_FOR_JOB.value


@pytest.mark.asyncio
@pytest.mark.parametrize("state", [state for state in base_objects.ProcessingState if state != base_objects.ProcessingState.NEW])
async def test_put_page_409_job_not_new(client, user_headers, job_factory, state):
    job_id = await job_factory(state)
    response = await client.request('PUT', f'/v1/jobs/{job_id}/images/page.jpg/files/page', headers=user_headers, files={'file': ('page', b'data')})
    assert response.status_code == 409, response.text
    assert response.json()["code"] == AppCode.JOB_NOT_IN_NEW.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_page_422_invalid_request(client, user_headers):
    response = await client.request('PUT', '/v1/jobs/00000000-0000-0000-0000-000000000001/images/page.jpg/files/page', headers=user_headers)
    assert response.status_code == 422, response.text
    assert response.json()["code"] == AppCode.REQUEST_VALIDATION_ERROR.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("option", ['namespace', 'has_page', 'has_text'])
async def test_put_page_422_optional_validation(client, user_headers, job_with_deletion_timestamps, monkeypatch, option):
    monkeypatch.setattr(config, "PAGE_VALIDATION", {**{key: False for key in config.PAGE_VALIDATION}, "root": True, option: True})
    job_id, _ = await job_with_deletion_timestamps(ProcessingState.NEW)
    response = await client.put(f"/v1/jobs/{job_id}/images/page.jpg/files/page", headers=user_headers,
                                files={"file": ("input.xml", b'<PcGts xmlns="urn:invalid"/>' if option == "namespace" else b"<PcGts/>")})
    assert response.status_code == 422, response.text
    assert response.json()["code"] == AppCode.PAGE_SCHEMA_INVALID.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_page_201_root_validation_disabled(client, user_headers, job_with_deletion_timestamps, monkeypatch):
    monkeypatch.setattr(config, "PAGE_VALIDATION", {key: False for key in config.PAGE_VALIDATION})
    job_id, _ = await job_with_deletion_timestamps(ProcessingState.NEW)
    response = await client.put(f"/v1/jobs/{job_id}/images/page.jpg/files/page", headers=user_headers,
                                files={"file": ("input.xml", b"<other/>")})
    assert response.status_code == 201, response.text


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_page_500_write_failure(client, user_headers, input_upload_case, db_sessions, monkeypatch):
    case = await input_upload_case("page")
    with monkeypatch.context() as patch:
        real_open = builtins.open
        def broken_open(filename, *args, **kwargs):
            if Path(filename).parent == case.path.parent:
                raise OSError("injected transfer failure")
            return real_open(filename, *args, **kwargs)
        patch.setattr(user_routes, "open", broken_open, raising=False)
        response = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert_internal_transfer_error(response)
    assert not case.path.exists()
    async with db_sessions() as db:
        assert not getattr(await db.get(case.entity, case.record_id), case.flag)
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW
    retry = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert retry.status_code == 201, retry.text
    async with db_sessions() as db:
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_page_500_database_failure(client, user_headers, input_upload_case, db_sessions, monkeypatch):
    case = await input_upload_case("page")
    with monkeypatch.context() as patch:
        method = 'update_image'
        patch.setattr(user_routes.general_cruds, method, AsyncMock(side_effect=DBError("injected transfer failure")))
        response = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert_internal_transfer_error(response)
    # The file and upload metadata roll back together.
    assert not case.path.exists()
    async with db_sessions() as db:
        assert not getattr(await db.get(case.entity, case.record_id), case.flag)
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW
    retry = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert retry.status_code == 201, retry.text
    async with db_sessions() as db:
        assert getattr(await db.get(case.entity, case.record_id), case.flag)
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_page_400_interrupted_upload(client, user_headers, input_upload_case, db_sessions):
    case = await input_upload_case("page")
    metadata = False
    response = await client.put(case.url, headers=interrupted_upload_headers(user_headers, metadata=metadata),
                                content=interrupted_upload_body(metadata))
    assert response.status_code == 400, response.text
    assert response.json()["code"] == AppCode.HTTP_ERROR.value
    assert "injected transfer failure" not in response.text
    assert not case.path.exists()
    async with db_sessions() as db:
        assert not getattr(await db.get(case.entity, case.record_id), case.flag)
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW
    retry = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert retry.status_code == 201, retry.text


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("failure", ["write", "replace"])
@pytest.mark.asyncio
async def test_put_page_500_reupload_preserves_file(client, user_headers, input_upload_case, db_sessions, monkeypatch, failure):
    case = await input_upload_case("page")
    case.path.parent.mkdir(exist_ok=True)
    old = b"previous uploaded bytes"
    case.path.write_bytes(old)
    case.path.chmod(0o640)
    async with db_sessions.begin() as db:
        setattr(await db.get(case.entity, case.record_id), case.flag, True)
    async with db_sessions() as db:
        before = model.orm2dict(await db.get(case.entity, case.record_id))
    with monkeypatch.context() as patch:
        if failure == "replace":
            real_replace = user_routes.os.replace
            def broken_replace(source, destination):
                if Path(destination) == case.path and ".docapi-tmp-upload-staging-" in str(source):
                    raise OSError("injected transfer failure")
                return real_replace(source, destination)
            patch.setattr(user_routes.os, "replace", broken_replace)
        else:
            real_open = builtins.open
            def broken_open(filename, *args, **kwargs):
                opened = real_open(filename, *args, **kwargs)
                if Path(filename).parent != case.path.parent:
                    return opened
                @contextmanager
                def partial_writer():
                    with opened as file:
                        def write(data):
                            file.write(data[:1])
                            raise OSError("injected transfer failure")
                        yield SimpleNamespace(write=write)
                return partial_writer()
            patch.setattr(user_routes, "open", broken_open, raising=False)
        response = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert_internal_transfer_error(response)
    assert case.path.read_bytes() == old
    assert set(case.path.parent.iterdir()) == {case.path, case.path.with_name(f".{case.path.name}.docapi-save.lock")}
    async with db_sessions() as db:
        assert model.orm2dict(await db.get(case.entity, case.record_id)) == before
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW
    retry = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert retry.status_code == 200, retry.text
    assert case.path.read_bytes() != old
    assert case.path.stat().st_mode & 0o777 == 0o640
    async with db_sessions() as db:
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_page_500_read_failure(client, user_headers, input_upload_case, db_sessions, monkeypatch):
    case = await input_upload_case("page")
    with monkeypatch.context() as patch:
        def broken_read(*args, **kwargs):
            raise OSError("injected transfer failure")
        patch.setattr(tempfile.SpooledTemporaryFile, "read", broken_read)
        response = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert_internal_transfer_error(response)
    assert not case.path.exists()
    async with db_sessions() as db:
        assert not getattr(await db.get(case.entity, case.record_id), case.flag)
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW
    retry = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert retry.status_code == 201, retry.text


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("existing", [False, True], ids=["first-upload", "replacement"])
@pytest.mark.asyncio
async def test_put_page_500_commit_failure(client, user_headers, input_upload_case, db_sessions, reject_upload_commit, existing):
    case = await input_upload_case("page")
    old = b"original input bytes"
    if existing:
        case.path.parent.mkdir(exist_ok=True)
        case.path.write_bytes(old)
        async with db_sessions.begin() as db:
            setattr(await db.get(case.entity, case.record_id), case.flag, True)
    async with db_sessions() as db:
        before = [(case.entity, case.record_id, model.orm2dict(await db.get(case.entity, case.record_id))),
                  (model.Job, case.job_id, model.orm2dict(await db.get(model.Job, case.job_id)))]
    with reject_upload_commit(case.path, old=old if existing else None) as observed:
        response = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert_internal_transfer_error(response)
    assert observed == [True]
    assert case.path.exists() == existing
    if existing:
        assert case.path.read_bytes() == old
    assert not list(case.path.parent.glob(case.path.name + ".docapi-tmp-*"))
    await assert_records_unchanged(db_sessions, before)
    retry = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert retry.status_code == (200 if existing else 201), retry.text
    async with db_sessions() as db:
        assert getattr(await db.get(case.entity, case.record_id), case.flag)
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW
    assert not list(case.path.parent.glob(case.path.name + ".docapi-tmp-*"))



@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("variant", ["unicode", "utf16", "deep", "large"])
@pytest.mark.asyncio
async def test_put_page_201_generated_xml(client, user_headers, input_upload_case, db_sessions, monkeypatch, variant):
    case = await input_upload_case("page")
    monkeypatch.setattr(config, "PAGE_VALIDATION", {key: True for key in config.PAGE_VALIDATION})
    payload = make_xml_payload("page", variant)
    if variant == "large":
        assert len(payload) > 1024 ** 2  # Exercise multipart's disk-spooling path.
    await assert_generated_xml_save(client, user_headers, case, db_sessions, payload=payload,
                                    status=201, code=AppCode.PAGE_UPLOADED)


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("variant", ["truncated", "invalid_encoding", "entity", "empty"])
@pytest.mark.asyncio
async def test_put_page_400_generated_xml(client, user_headers, input_upload_case, db_sessions, variant):
    case = await input_upload_case("page")
    await assert_generated_xml_save(client, user_headers, case, db_sessions,
                                    payload=make_xml_payload("page", variant),
                                    status=400, code=AppCode.XML_PARSE_ERROR)


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("enabled", xml_validation_combinations("page", accepted=True),
                         ids=lambda enabled: "+".join(enabled) or "none")
@pytest.mark.asyncio
async def test_put_page_201_validation_combinations(client, user_headers, input_upload_case,
                                                         db_sessions, monkeypatch, enabled):
    case = await input_upload_case("page")
    monkeypatch.setattr(config, "PAGE_VALIDATION", {key: key in enabled for key in config.PAGE_VALIDATION})
    await assert_generated_xml_save(client, user_headers, case, db_sessions,
                                    payload=make_xml_payload("page", "validation_combinations"),
                                    status=201, code=AppCode.PAGE_UPLOADED)


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("enabled", xml_validation_combinations("page", accepted=False),
                         ids=lambda enabled: "+".join(enabled) or "none")
@pytest.mark.asyncio
async def test_put_page_422_validation_combinations(client, user_headers, input_upload_case,
                                                         db_sessions, monkeypatch, enabled):
    case = await input_upload_case("page")
    monkeypatch.setattr(config, "PAGE_VALIDATION", {key: key in enabled for key in config.PAGE_VALIDATION})
    await assert_generated_xml_save(client, user_headers, case, db_sessions,
                                    payload=make_xml_payload("page", "validation_combinations"),
                                    status=422, code=AppCode.PAGE_SCHEMA_INVALID)



@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("variant", ["missing_boundary", "invalid_body"])
@pytest.mark.asyncio
async def test_put_page_400_multipart(client, user_headers, input_upload_case, db_sessions, variant):
    case = await input_upload_case("page")
    await assert_multipart_rejected(client, user_headers, case, db_sessions,
                                    method="PUT", variant=variant)


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("variant", ["wrong_field", "empty_filename", "text_field"])
@pytest.mark.asyncio
async def test_put_page_422_multipart(client, user_headers, input_upload_case, db_sessions, variant):
    case = await input_upload_case("page")
    await assert_multipart_rejected(client, user_headers, case, db_sessions,
                                    method="PUT", variant=variant)



@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_page_500_unexpected_crud_result(client, user_headers, input_upload_case, db_sessions,
                                                    monkeypatch, invariant_errors):
    case = await input_upload_case("page")
    code = AppCode.API_KEY_VALID
    monkeypatch.setattr(user_routes.general_cruds, "update_image", AsyncMock(return_value=code))
    response = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert_route_invariant(response, invariant_errors, code)
    assert not case.path.exists()
    assert not list(case.path.parent.glob("*.docapi-tmp-*"))
    async with db_sessions() as db:
        assert not getattr(await db.get(case.entity, case.record_id), case.flag)



@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("deleted", ["job", "image"])
@pytest.mark.asyncio
async def test_put_page_404_disappeared_before_install(client, user_headers, input_upload_case,
                                                        db_sessions, monkeypatch, deleted):
    case = await input_upload_case("page")
    case.path.parent.mkdir(exist_ok=True)
    case.path.write_bytes(b"previous file")
    entity, record_id = (model.Job, case.job_id) if deleted == "job" else (case.entity, case.record_id)
    delete_before_file_install(monkeypatch, db_sessions, entity, record_id)
    response = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert response.status_code == 404, response.text
    expected = AppCode.JOB_NOT_FOUND if deleted == "job" else AppCode.IMAGE_NOT_FOUND_FOR_JOB
    assert response.json()["code"] == expected.value
    assert case.path.read_bytes() == b"previous file"
    assert not list(case.path.parent.glob("*.docapi-tmp-*"))


#
# PUT /v1/jobs/{job_id}/files/metadata - 201, 200, 403, 404, 409, 422, 400, 500
#

@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[-1]], ids=[AppCode.META_JSON_UPLOADED.value], indirect=True)
async def test_put_metadata_201(client, user_headers, created_job):
    job = created_job["created_job"]
    job_id = job["id"]

    r = await client.put(
        f"/v1/jobs/{job_id}/files/metadata",
        headers=user_headers,
        json={"meta": "dummy"},
    )

    assert r.status_code == 201, r.text

    body = r.json()
    assert body["code"] == AppCode.META_JSON_UPLOADED.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_metadata_201_preserves_deletion_timestamps(client, user_headers, db_sessions, job_with_deletion_timestamps):
    job_id, before = await job_with_deletion_timestamps(base_objects.ProcessingState.NEW)
    response = await client.put(f"/v1/jobs/{job_id}/files/metadata", headers=user_headers, json={})
    assert response.status_code == 201, response.text
    await assert_deletion_timestamps(db_sessions, job_id, before)


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[-1]], ids=[AppCode.META_JSON_REUPLOADED.value], indirect=True)
async def test_put_metadata_200(client, user_headers, created_job):
    job = created_job["created_job"]
    job_id = job["id"]

    r = await client.put(
        f"/v1/jobs/{job_id}/files/metadata",
        headers=user_headers,
        json={"meta": "dummy"},
    )

    assert r.status_code == 201, r.text

    r = await client.put(
        f"/v1/jobs/{job_id}/files/metadata",
        headers=user_headers,
        json={"meta": "dummy"},
    )

    assert r.status_code == 200, r.text

    body = r.json()
    assert body["code"] == AppCode.META_JSON_REUPLOADED.value


@pytest.mark.parametrize("user_role", ["user", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[0]], ids=[AppCode.META_JSON_NOT_REQUIRED.value], indirect=True)
async def test_put_metadata_409_meta_json_not_required(client, user_headers, created_job):
    job = created_job["created_job"]
    job_id = job["id"]

    r = await client.put(
        f"/v1/jobs/{job_id}/files/metadata",
        headers=user_headers,
        json={"meta": "dummy"},
    )

    assert r.status_code == 409, r.text

    body = r.json()
    assert body["code"] == AppCode.META_JSON_NOT_REQUIRED.value


@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[-1]], ids=[AppCode.JOB_NOT_IN_NEW.value], indirect=True)
async def test_put_metadata_409_job_not_in_new(client, user_headers, job_with_required_uploads_by_payload_name):
    job = job_with_required_uploads_by_payload_name["created_job"]
    job_id = job["id"]

    r = await client.put(
        f"/v1/jobs/{job_id}/files/metadata",
        headers=user_headers,
        json={"meta": "dummy"},
    )

    assert r.status_code == 409, r.text

    body = r.json()
    assert body["code"] == AppCode.JOB_NOT_IN_NEW.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[-1]], ids=[AppCode.REQUEST_VALIDATION_ERROR.value], indirect=True)
async def test_put_metadata_422(client, user_headers, created_job):
    job = created_job["created_job"]
    job_id = job["id"]

    invalid_payload = "this is not json"

    r = await client.put(
        f"/v1/jobs/{job_id}/files/metadata",
        headers=user_headers,
        content=invalid_payload
    )

    assert r.status_code == 422, r.text

    body = r.json()
    assert body["code"] == AppCode.REQUEST_VALIDATION_ERROR.value
    details = body.get("details")
    assert isinstance(details, list)


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_metadata_404_job_not_found(client, user_headers):
    job_id = uuid4()
    response = await client.request('PUT', f'/v1/jobs/{job_id}/files/metadata', headers=user_headers, json={})
    assert response.status_code == 404, response.text
    assert response.json()["code"] == AppCode.JOB_NOT_FOUND.value


@pytest.mark.asyncio
async def test_put_metadata_403_job_access_forbidden(client, user_headers, job_factory, worker_key):
    job_id = await job_factory(base_objects.ProcessingState.NEW, owner_key_id=worker_key.id)
    response = await client.request('PUT', f'/v1/jobs/{job_id}/files/metadata', headers=user_headers, json={})
    assert response.status_code == 403, response.text
    assert response.json()["code"] == AppCode.API_KEY_FORBIDDEN_FOR_JOB.value


@pytest.mark.asyncio
@pytest.mark.parametrize("state", [state for state in base_objects.ProcessingState if state != base_objects.ProcessingState.NEW])
async def test_put_metadata_409_job_not_new(client, user_headers, job_factory, state):
    job_id = await job_factory(state)
    response = await client.request('PUT', f'/v1/jobs/{job_id}/files/metadata', headers=user_headers, json={})
    assert response.status_code == 409, response.text
    assert response.json()["code"] == AppCode.JOB_NOT_IN_NEW.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_metadata_422_invalid_request(client, user_headers):
    response = await client.request('PUT', '/v1/jobs/00000000-0000-0000-0000-000000000001/files/metadata', headers=user_headers)
    assert response.status_code == 422, response.text
    assert response.json()["code"] == AppCode.REQUEST_VALIDATION_ERROR.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_metadata_500_write_failure(client, user_headers, input_upload_case, db_sessions, monkeypatch):
    case = await input_upload_case("metadata")
    with monkeypatch.context() as patch:
        real_open = builtins.open
        def broken_open(filename, *args, **kwargs):
            if Path(filename).parent == case.path.parent:
                raise OSError("injected transfer failure")
            return real_open(filename, *args, **kwargs)
        patch.setattr(user_routes, "open", broken_open, raising=False)
        response = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert_internal_transfer_error(response)
    assert not case.path.exists()
    async with db_sessions() as db:
        assert not getattr(await db.get(case.entity, case.record_id), case.flag)
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW
    retry = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert retry.status_code == 201, retry.text
    async with db_sessions() as db:
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_metadata_500_database_failure(client, user_headers, input_upload_case, db_sessions, monkeypatch):
    case = await input_upload_case("metadata")
    with monkeypatch.context() as patch:
        method = 'update_job'
        patch.setattr(user_routes.general_cruds, method, AsyncMock(side_effect=DBError("injected transfer failure")))
        response = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert_internal_transfer_error(response)
    # The file and upload metadata roll back together.
    assert not case.path.exists()
    async with db_sessions() as db:
        assert not getattr(await db.get(case.entity, case.record_id), case.flag)
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW
    retry = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert retry.status_code == 201, retry.text
    async with db_sessions() as db:
        assert getattr(await db.get(case.entity, case.record_id), case.flag)
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_metadata_400_interrupted_upload(client, user_headers, input_upload_case, db_sessions):
    case = await input_upload_case("metadata")
    metadata = True
    response = await client.put(case.url, headers=interrupted_upload_headers(user_headers, metadata=metadata),
                                content=interrupted_upload_body(metadata))
    assert response.status_code == 400, response.text
    assert response.json()["code"] == AppCode.HTTP_ERROR.value
    assert "injected transfer failure" not in response.text
    assert not case.path.exists()
    async with db_sessions() as db:
        assert not getattr(await db.get(case.entity, case.record_id), case.flag)
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW
    retry = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert retry.status_code == 201, retry.text


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("failure", ["write", "replace"])
@pytest.mark.asyncio
async def test_put_metadata_500_reupload_preserves_file(client, user_headers, input_upload_case, db_sessions, monkeypatch, failure):
    case = await input_upload_case("metadata")
    case.path.parent.mkdir(exist_ok=True)
    old = b"previous uploaded bytes"
    case.path.write_bytes(old)
    case.path.chmod(0o640)
    async with db_sessions.begin() as db:
        setattr(await db.get(case.entity, case.record_id), case.flag, True)
    async with db_sessions() as db:
        before = model.orm2dict(await db.get(case.entity, case.record_id))
    with monkeypatch.context() as patch:
        if failure == "replace":
            real_replace = user_routes.os.replace
            def broken_replace(source, destination):
                if Path(destination) == case.path and ".docapi-tmp-upload-staging-" in str(source):
                    raise OSError("injected transfer failure")
                return real_replace(source, destination)
            patch.setattr(user_routes.os, "replace", broken_replace)
        else:
            real_open = builtins.open
            def broken_open(filename, *args, **kwargs):
                opened = real_open(filename, *args, **kwargs)
                if Path(filename).parent != case.path.parent:
                    return opened
                @contextmanager
                def partial_writer():
                    with opened as file:
                        def write(data):
                            file.write(data[:1])
                            raise OSError("injected transfer failure")
                        yield SimpleNamespace(write=write)
                return partial_writer()
            patch.setattr(user_routes, "open", broken_open, raising=False)
        response = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert_internal_transfer_error(response)
    assert case.path.read_bytes() == old
    assert set(case.path.parent.iterdir()) == {case.path, case.path.with_name(f".{case.path.name}.docapi-save.lock")}
    async with db_sessions() as db:
        assert model.orm2dict(await db.get(case.entity, case.record_id)) == before
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW
    retry = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert retry.status_code == 200, retry.text
    assert case.path.read_bytes() != old
    assert case.path.stat().st_mode & 0o777 == 0o640
    async with db_sessions() as db:
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("existing", [False, True], ids=["first-upload", "replacement"])
@pytest.mark.asyncio
async def test_put_metadata_500_commit_failure(client, user_headers, input_upload_case, db_sessions, reject_upload_commit, existing):
    case = await input_upload_case("metadata")
    old = b"original input bytes"
    if existing:
        case.path.parent.mkdir(exist_ok=True)
        case.path.write_bytes(old)
        async with db_sessions.begin() as db:
            setattr(await db.get(case.entity, case.record_id), case.flag, True)
    async with db_sessions() as db:
        before = [(case.entity, case.record_id, model.orm2dict(await db.get(case.entity, case.record_id))),
                  (model.Job, case.job_id, model.orm2dict(await db.get(model.Job, case.job_id)))]
    with reject_upload_commit(case.path, old=old if existing else None) as observed:
        response = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert_internal_transfer_error(response)
    assert observed == [True]
    assert case.path.exists() == existing
    if existing:
        assert case.path.read_bytes() == old
    assert not list(case.path.parent.glob(case.path.name + ".docapi-tmp-*"))
    await assert_records_unchanged(db_sessions, before)
    retry = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert retry.status_code == (200 if existing else 201), retry.text
    async with db_sessions() as db:
        assert getattr(await db.get(case.entity, case.record_id), case.flag)
        assert (await db.get(model.Job, case.job_id)).state == ProcessingState.NEW
    assert not list(case.path.parent.glob(case.path.name + ".docapi-tmp-*"))



@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_metadata_500_unexpected_crud_result(client, user_headers, input_upload_case, db_sessions,
                                                    monkeypatch, invariant_errors):
    case = await input_upload_case("metadata")
    code = AppCode.API_KEY_VALID
    monkeypatch.setattr(user_routes.general_cruds, "update_job", AsyncMock(return_value=code))
    response = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert_route_invariant(response, invariant_errors, code)
    assert not case.path.exists()
    assert not list(case.path.parent.glob("*.docapi-tmp-*"))
    async with db_sessions() as db:
        assert not getattr(await db.get(case.entity, case.record_id), case.flag)



@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_put_metadata_404_disappeared_after_check(client, user_headers, input_upload_case, db_sessions, monkeypatch):
    case = await input_upload_case("metadata")
    delete_job_after_exists(monkeypatch, db_sessions, case.job_id)
    response = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert response.status_code == 404, response.text
    assert response.json()["code"] == AppCode.JOB_NOT_FOUND.value
    assert not case.path.exists()



@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("deleted", ["job"])
@pytest.mark.asyncio
async def test_put_metadata_404_disappeared_before_install(client, user_headers, input_upload_case,
                                                        db_sessions, monkeypatch, deleted):
    case = await input_upload_case("metadata")
    case.path.parent.mkdir(exist_ok=True)
    case.path.write_bytes(b"previous file")
    entity, record_id = (model.Job, case.job_id) if deleted == "job" else (case.entity, case.record_id)
    delete_before_file_install(monkeypatch, db_sessions, entity, record_id)
    response = await client.put(case.url, headers=user_headers, **case.kwargs)
    assert response.status_code == 404, response.text
    expected = AppCode.JOB_NOT_FOUND if deleted == "job" else AppCode.IMAGE_NOT_FOUND_FOR_JOB
    assert response.json()["code"] == expected.value
    assert case.path.read_bytes() == b"previous file"
    assert not list(case.path.parent.glob("*.docapi-tmp-*"))


@pytest.mark.parametrize('state', list(ProcessingState))
@pytest.mark.parametrize('kind', ['image', 'alto', 'page', 'metadata'])
@pytest.mark.asyncio
async def test_put_file_201_admin_any_state_optional_input(client, admin_headers, input_upload_case,
                                                         db_sessions, state, kind):
    case = await input_upload_case(kind)
    async with db_sessions.begin() as db:
        job = await db.get(model.Job, case.job_id)
        job.state = state
        job.alto_required = job.page_required = job.meta_json_required = False
        job.worker_key_id = None
    response = await client.put(case.url, headers=admin_headers, **case.kwargs)
    assert response.status_code == 201, response.text
    assert case.path.is_file()
    async with db_sessions() as db:
        assert getattr(await db.get(case.entity, case.record_id), case.flag) is True


#
# PATCH /v1/jobs/{job_id} - 200, 403, 404, 409, 422
#

@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[0]], ids=[AppCode.JOB_CANCELLED], indirect=True)
async def test_patch_job_200_cancel_new_job(client, user_headers, cancelled_new_job, user_role):
    job = cancelled_new_job["created_job"]
    job_id = job["id"]

    r = await client.get(f"/v1/jobs/{job_id}", headers=user_headers)
    assert r.status_code == 200, r.text
    data = r.json()["data"]
    assert data["state"] == base_objects.ProcessingState.CANCELLED.value
    assert data["last_change"] == data["finished_date"]
    assert datetime.fromisoformat(data["last_change"].replace("Z", "+00:00")) > datetime.fromisoformat(job["last_change"].replace("Z", "+00:00"))


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[0]], ids=[AppCode.JOB_CANCELLED], indirect=True)
async def test_patch_job_200_cancel_queued_job(client, user_headers, job_with_required_uploads_by_payload_name, user_role):
    job = job_with_required_uploads_by_payload_name["created_job"]
    job_id = job["id"]

    r = await client.patch(
        f"/v1/jobs/{job_id}",
        headers=user_headers,
        json={"state": base_objects.ProcessingState.CANCELLED.value},
    )
    assert r.status_code == 200, r.text

    body = r.json()
    assert body["code"] == AppCode.JOB_CANCELLED.value

    r = await client.get(f"/v1/jobs/{job_id}", headers=user_headers)
    assert r.status_code == 200, r.text
    data = r.json()["data"]
    assert data["state"] == base_objects.ProcessingState.CANCELLED.value
    assert data["last_change"] == data["finished_date"]


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[0]], ids=[AppCode.JOB_CANCELLED], indirect=True)
async def test_patch_job_200_cancel_processing_job(client, user_headers, lease_job, user_role):
    job = lease_job["created_job"]
    job_id = job["id"]

    r = await client.patch(
        f"/v1/jobs/{job_id}",
        headers=user_headers,
        json={"state": base_objects.ProcessingState.CANCELLED.value},
    )
    assert r.status_code == 200, r.text

    body = r.json()
    assert body["code"] == AppCode.JOB_CANCELLED.value

    r = await client.get(f"/v1/jobs/{job_id}", headers=user_headers)
    assert r.status_code == 200, r.text
    data = r.json()["data"]
    assert data["state"] == base_objects.ProcessingState.CANCELLED.value
    assert data["last_change"] == data["finished_date"]


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[0]], ids=[AppCode.JOB_CANCELLED], indirect=True)
async def test_patch_job_200_cancel_error_job(client, user_headers, job_marked_error, user_role):
    job = job_marked_error["created_job"]
    job_id = job["id"]

    r = await client.patch(
        f"/v1/jobs/{job_id}",
        headers=user_headers,
        json={"state": base_objects.ProcessingState.CANCELLED.value},
    )
    assert r.status_code == 200, r.text

    body = r.json()
    assert body["code"] == AppCode.JOB_CANCELLED.value


@pytest.mark.parametrize("user_role", ["user", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[0]], ids=[AppCode.JOB_UNCANCELLABLE], indirect=True)
async def test_patch_job_409_cancel_cancelled_job(client, user_headers, cancelled_new_job):
    job = cancelled_new_job["created_job"]
    job_id = job["id"]

    r = await client.patch(
        f"/v1/jobs/{job_id}",
        headers=user_headers,
        json={"state": base_objects.ProcessingState.CANCELLED.value},
    )
    assert r.status_code == 409, r.text

    body = r.json()
    assert body["code"] == AppCode.JOB_UNCANCELLABLE.value


@pytest.mark.parametrize("user_role", ["user", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[0]], ids=[AppCode.JOB_UNCANCELLABLE], indirect=True)
async def test_patch_job_409_cancel_done_job(client, user_headers, job_marked_done):
    job = job_marked_done["created_job"]
    job_id = job["id"]

    r = await client.patch(
        f"/v1/jobs/{job_id}",
        headers=user_headers,
        json={"state": base_objects.ProcessingState.CANCELLED.value},
    )
    assert r.status_code == 409, r.text

    body = r.json()
    assert body["code"] == AppCode.JOB_UNCANCELLABLE.value


@pytest.mark.parametrize("user_role", ["user", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[0]], ids=[AppCode.JOB_UNCANCELLABLE], indirect=True)
async def test_patch_job_409_cancel_failed_job(client, user_headers, failed_job):
    job = failed_job["created_job"]
    job_id = job["id"]

    r = await client.patch(
        f"/v1/jobs/{job_id}",
        headers=user_headers,
        json={"state": base_objects.ProcessingState.CANCELLED.value},
    )
    assert r.status_code == 409, r.text

    body = r.json()
    assert body["code"] == AppCode.JOB_UNCANCELLABLE.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_patch_job_404_job_not_found(client, user_headers):
    job_id = uuid4()
    response = await client.request('PATCH', f'/v1/jobs/{job_id}', headers=user_headers, json={'state': 'cancelled'})
    assert response.status_code == 404, response.text
    assert response.json()["code"] == AppCode.JOB_NOT_FOUND.value


@pytest.mark.asyncio
async def test_patch_job_403_job_access_forbidden(client, user_headers, job_factory, worker_key):
    job_id = await job_factory(base_objects.ProcessingState.NEW, owner_key_id=worker_key.id)
    response = await client.request('PATCH', f'/v1/jobs/{job_id}', headers=user_headers, json={'state': 'cancelled'})
    assert response.status_code == 403, response.text
    assert response.json()["code"] == AppCode.API_KEY_FORBIDDEN_FOR_JOB.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_patch_job_422_invalid_request(client, user_headers):
    response = await client.request('PATCH', '/v1/jobs/not-a-uuid', headers=user_headers, json={})
    assert response.status_code == 422, response.text
    assert response.json()["code"] == AppCode.REQUEST_VALIDATION_ERROR.value


@pytest.mark.asyncio
@pytest.mark.parametrize("state", [None, "new", "queued", "processing", "done", "error", "failed"])
async def test_patch_job_403_user_may_only_cancel(client, user_headers, db_sessions, job_factory, state):
    job_id = await job_factory(ProcessingState.NEW)
    response = await client.patch(f"/v1/jobs/{job_id}", headers=user_headers, json={"state": state, "progress": .5})
    assert response.status_code == 403, response.text
    assert response.json()["code"] == AppCode.API_KEY_USER_FORBIDDEN.value
    async with db_sessions() as db:
        assert (await db.get(model.Job, job_id)).state == ProcessingState.NEW



@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
async def test_patch_job_404_disappeared_after_check(client, user_headers, job_factory, db_sessions, monkeypatch):
    job_id = await job_factory(ProcessingState.NEW)
    delete_job_after_exists(monkeypatch, db_sessions, job_id)
    response = await client.patch(f"/v1/jobs/{job_id}", headers=user_headers, json={"state": "cancelled"})
    assert response.status_code == 404, response.text
    assert response.json()["code"] == AppCode.JOB_NOT_FOUND.value


@pytest.mark.asyncio
async def test_patch_job_500_unexpected_cancel_result(client, user_headers, job_factory, monkeypatch, invariant_errors):
    job_id = await job_factory(ProcessingState.NEW)
    code = AppCode.API_KEY_VALID
    monkeypatch.setattr(general_routes.user_cruds, "cancel_job", AsyncMock(return_value=code))
    response = await client.patch(f"/v1/jobs/{job_id}", headers=user_headers, json={"state": "cancelled"})
    assert_route_invariant(response, invariant_errors, code)



@pytest.mark.parametrize("user_role", ["user"])
@pytest.mark.asyncio
async def test_patch_job_404_disappeared_before_update(client, user_headers, job_factory, db_sessions, monkeypatch):
    job_id = await job_factory(ProcessingState.NEW)
    delete_job_before_crud(monkeypatch, db_sessions, job_id, general_routes.user_cruds, "cancel_job")
    response = await client.patch(f"/v1/jobs/{job_id}", headers=user_headers, json={"state": "cancelled"})
    assert response.status_code == 404, response.text
    assert response.json()["code"] == AppCode.JOB_NOT_FOUND.value


@pytest.mark.asyncio
@pytest.mark.parametrize("append_logs", [True, False])
async def test_patch_job_200_force_update(client, admin_headers, job_factory, db_sessions, append_logs):
    job_id = await job_factory(ProcessingState.NEW)
    now = datetime.now(timezone.utc).isoformat()
    fields = {"state": "done", "progress": 1.0, "previous_attempts": 2,
              "meta_json_uploaded": True, "meta_json_required": True,
              "alto_required": True, "page_required": True,
              "created_date": now, "started_date": now, "last_change": now, "finished_date": now,
              "log": "admin", "log_user": "user"}
    response = await client.patch(f"/v1/jobs/{job_id}", headers=admin_headers,
                                  params={"append_logs": str(append_logs).lower()}, json=fields)
    assert response.status_code == 200, response.text
    assert response.json()["code"] == AppCode.JOB_COMPLETED.value
    async with db_sessions() as db:
        job = await db.get(model.Job, job_id)
        assert job.state == ProcessingState.DONE
        for field in ["progress", "previous_attempts", "meta_json_uploaded", "meta_json_required", "alto_required", "page_required"]:
            assert getattr(job, field) == fields[field]
        for field in ["created_date", "started_date", "last_change", "finished_date"]:
            assert getattr(job, field).isoformat() == now
        assert job.log == {'0': "Technical log", '2': "admin"}
        assert job.log_user == {'0': "User log", '2': "user"}


@pytest.mark.asyncio
async def test_patch_job_422_invalid_state(client, admin_headers, job_factory):
    job_id = await job_factory(ProcessingState.NEW)
    response = await client.patch(f"/v1/jobs/{job_id}", headers=admin_headers, json={"state": "invalid"})
    assert response.status_code == 422, response.text
    assert response.json()["code"] == AppCode.REQUEST_VALIDATION_ERROR.value


@pytest.mark.asyncio
async def test_patch_job_404_job_not_found_admin(client, admin_headers):
    response = await client.patch(f"/v1/jobs/{uuid4()}", headers=admin_headers, json={"state": "done"})
    assert response.status_code == 404, response.text
    assert response.json()["code"] == AppCode.JOB_NOT_FOUND.value


@pytest.mark.asyncio
async def test_patch_job_404_disappeared_before_update_admin(client, admin_headers, job_factory, db_sessions, monkeypatch):
    job_id = await job_factory(ProcessingState.NEW)
    delete_job_before_crud(monkeypatch, db_sessions, job_id, general_cruds, "update_job")
    response = await client.patch(f"/v1/jobs/{job_id}", headers=admin_headers, json={"progress": 0.5})
    assert response.status_code == 404, response.text
    assert response.json()["code"] == AppCode.JOB_NOT_FOUND.value


@pytest.mark.asyncio
async def test_patch_job_500_unexpected_crud_result(client, admin_headers, job_factory, monkeypatch, invariant_errors):
    job_id = await job_factory(ProcessingState.NEW)
    code = AppCode.API_KEY_VALID
    monkeypatch.setattr(general_cruds, "update_job", AsyncMock(return_value=code))
    response = await client.patch(f"/v1/jobs/{job_id}", headers=admin_headers, json={"progress": 0.5})
    assert_route_invariant(response, invariant_errors, code)


@pytest.mark.parametrize("append_logs", [True, False])
@pytest.mark.asyncio
async def test_patch_job_200_current_attempt_logs(client, admin_headers, job_factory, db_sessions, append_logs):
    job_id = await job_factory(ProcessingState.PROCESSING)
    async with db_sessions.begin() as db:
        job = await db.get(model.Job, job_id)
        job.previous_attempts = 1
        job.log = {'0': "first technical", '1': "second technical"}
        job.log_user = {'0': "first public", '1': "second public"}
    response = await client.patch(f"/v1/jobs/{job_id}", headers=admin_headers,
                                  params={"append_logs": str(append_logs).lower()},
                                  json={"log": "new technical", "log_user": "new public"})
    assert response.status_code == 200, response.text
    async with db_sessions() as db:
        job = await db.get(model.Job, job_id)
        assert job.log == {'0': "first technical", '1': ("second technical\n" if append_logs else "") + "new technical"}
        assert job.log_user == {'0': "first public", '1': ("second public\n" if append_logs else "") + "new public"}


@pytest.mark.asyncio
async def test_patch_job_200_final_report(client, admin_headers, job_factory, db_sessions, job_mail_outbox):
    job_id = await job_factory(base_objects.ProcessingState.PROCESSING)
    response = await client.patch(f'/v1/jobs/{job_id}', headers=admin_headers,
        json={'state': 'done', 'final_log': 'admin final report'})
    assert response.status_code == 200, response.text
    async with db_sessions() as db:
        job = await db.get(model.Job, job_id)
        assert job.final_log == {'0': 'admin final report'}
        assert job.log == {'0': 'Technical log'}
    await check_job_notifications()
    assert len(job_mail_outbox) == 1
    assert job_mail_outbox[0][2].get_content().strip() == 'admin final report'
    response = await client.patch(f'/v1/jobs/{job_id}', headers=admin_headers,
        json={'final_log': 'corrected report'})
    assert response.status_code == 200, response.text
    await check_job_notifications()
    assert len(job_mail_outbox) == 1


@pytest.mark.parametrize('append_logs', [False, True])
@pytest.mark.parametrize('attempt', [2, 1000])
@pytest.mark.asyncio
async def test_patch_job_200_logs_sparse_attempts(client, admin_headers, job_factory, db_sessions, append_logs, attempt):
    job_id = await job_factory(base_objects.ProcessingState.PROCESSING)
    async with db_sessions.begin() as db:
        job = await db.get(model.Job, job_id)
        job.previous_attempts = attempt
        job.log = job.log_user = job.final_log = job.final_log_user = None
    response = await client.patch(f'/v1/jobs/{job_id}', headers=admin_headers,
        params={'append_logs': str(append_logs).lower()},
        json={'log': 'technical progress', 'log_user': 'user progress',
              'final_log': 'technical final', 'final_log_user': 'user final'})
    assert response.status_code == 200, response.text
    async with db_sessions() as db:
        job = await db.get(model.Job, job_id)
        assert job.log == {str(attempt): 'technical progress'}
        assert job.log_user == {str(attempt): 'user progress'}
        assert job.final_log == {str(attempt): 'technical final'}
        assert job.final_log_user == {str(attempt): 'user final'}


@pytest.mark.parametrize('state', ['done', 'failed'])
@pytest.mark.asyncio
async def test_patch_job_200_concurrent_final_state_no_duplicate_mail(client, admin_headers, job_factory,
                                                                     db_sessions, job_mail_outbox, monkeypatch, state):
    from doc_api.api.cruds import general_cruds
    job_id = await job_factory(base_objects.ProcessingState.PROCESSING)
    entered, release = asyncio.Event(), asyncio.Event()
    original = general_cruds.update_job

    async def delayed(**kwargs):
        entered.set()
        await release.wait()
        return await original(**kwargs)

    monkeypatch.setattr(general_cruds, 'update_job', delayed)
    request = asyncio.create_task(client.patch(f'/v1/jobs/{job_id}', headers=admin_headers,
        json={'state': state, 'final_log': 'corrected report'}))
    try:
        await asyncio.wait_for(entered.wait(), timeout=5)
        async with db_sessions.begin() as db:
            job = await db.get(model.Job, job_id)
            job.state = base_objects.ProcessingState(state)
            job.final_log = {'0': 'already finalized'}
        await check_job_notifications()
    finally:
        release.set()
        response = await request
    assert response.status_code == 200, response.text
    await check_job_notifications()
    assert len(job_mail_outbox) == 1
    async with db_sessions() as db:
        assert (await db.get(model.Job, job_id)).final_log == {'0': 'corrected report'}


@pytest.mark.parametrize('source', list(ProcessingState))
@pytest.mark.parametrize('target', list(ProcessingState))
@pytest.mark.asyncio
async def test_patch_job_200_admin_any_transition(client, admin_headers, job_factory, db_sessions, source, target):
    job_id = await job_factory(source)
    response = await client.patch(f'/v1/jobs/{job_id}', headers=admin_headers,
        json={'state': target.value, 'progress': 0.75, 'final_log': 'replacement report'})
    assert response.status_code == 200, response.text
    expected_code = {
        ProcessingState.CANCELLED: AppCode.JOB_CANCELLED,
        ProcessingState.DONE: AppCode.JOB_COMPLETED,
        ProcessingState.ERROR: AppCode.JOB_MARKED_ERROR,
        ProcessingState.FAILED: AppCode.JOB_MARKED_FAILED,
    }.get(target, AppCode.JOB_UPDATED)
    assert response.json()['code'] == expected_code.value
    async with db_sessions() as db:
        job = await db.get(model.Job, job_id)
        assert job.state == target
        assert job.progress == 0.75
        assert job.final_log == {'0': 'replacement report'}


@pytest.mark.parametrize('role', ['user', 'worker'])
@pytest.mark.parametrize('fields', [{'previous_attempts': 2}, {'previous_attempts': None}, {'meta_json_required': False},
                                   {'last_change': '2026-11-10T00:00:00Z'}])
@pytest.mark.asyncio
async def test_patch_job_422_admin_fields_forbidden_to_other_roles(client, job_factory, role, fields):
    job_id = await job_factory(ProcessingState.PROCESSING)
    headers = {'X-API-Key': getattr(config, f'TEST_{role.upper()}_KEY')}
    response = await client.patch(f'/v1/jobs/{job_id}', headers=headers, json=fields)
    assert response.status_code == 422, response.text
    assert response.json()['code'] == AppCode.REQUEST_VALIDATION_ERROR.value
    assert response.json()['details'][0]['loc'][0] == 'body'


@pytest.mark.asyncio
async def test_patch_job_404_removed_admin_route(client, admin_headers, job_factory):
    job_id = await job_factory(ProcessingState.PROCESSING)
    response = await client.patch(f'/v1/admin/jobs/{job_id}', headers=admin_headers, json={'state': 'done'})
    assert response.status_code == 404, response.text
    assert '/v1/admin/jobs/{job_id}' not in main.app.openapi()['paths']


@pytest.mark.parametrize('field', ['created_date', 'started_date', 'last_change', 'finished_date'])
@pytest.mark.parametrize('timestamp', ['9999-12-31T23:59:59-01:00', '0001-01-01T00:00:00+01:00',
                                      '9999-12-31T23:59:59.999999Z', '0001-01-01T00:00:00Z'])
@pytest.mark.asyncio
async def test_patch_job_422_admin_date_utc_overflow(client, admin_headers, job_factory, db_sessions,
                                                   field, timestamp):
    job_id = await job_factory(ProcessingState.PROCESSING)
    async with db_sessions() as db:
        job = await db.get(model.Job, job_id)
        before = (getattr(job, field), job.progress, job.last_change)
    response = await client.patch(f'/v1/jobs/{job_id}', headers=admin_headers,
                                  json={field: timestamp, 'progress': 0.8})
    assert response.status_code == 422, response.text
    assert response.json()['code'] == AppCode.REQUEST_VALIDATION_ERROR.value
    assert response.json()['details'][0]['loc'] == ['body', field]
    async with db_sessions() as db:
        job = await db.get(model.Job, job_id)
        assert (getattr(job, field), job.progress, job.last_change) == before
    assert (await client.get(f'/v1/jobs/{job_id}', headers=admin_headers)).status_code == 200


@pytest.mark.parametrize('field', ['created_date', 'started_date', 'last_change', 'finished_date'])
@pytest.mark.parametrize('timezone_minutes', [0, 330, -210, None], ids=['UTC', 'UTC+05:30', 'UTC-03:30', 'naive-UTC'])
@pytest.mark.asyncio
async def test_patch_job_200_admin_dates_normalized_to_utc(client, admin_headers, job_factory, db_sessions,
                                                         monkeypatch, field, timezone_minutes):
    monkeypatch.setattr(config, 'JOB_TIMEOUT_SECONDS', 300)
    job_id = await job_factory(ProcessingState.PROCESSING)
    timestamp = datetime(2026, 1, 1, 12, 30, tzinfo=timezone.utc)
    encoded = (timestamp.replace(tzinfo=None) if timezone_minutes is None else
               timestamp.astimezone(timezone(timedelta(minutes=timezone_minutes)))).isoformat()
    response = await client.patch(f'/v1/jobs/{job_id}', headers=admin_headers,
                                  json={field: encoded, 'progress': 0.8})
    assert response.status_code == 200, response.text
    async with db_sessions() as db:
        assert getattr(await db.get(model.Job, job_id), field) == timestamp
    response = await client.get(f'/v1/jobs/{job_id}', headers=admin_headers)
    assert response.status_code == 200, response.text
    returned = datetime.fromisoformat(response.json()['data'][field].replace('Z', '+00:00'))
    assert returned == timestamp
    assert returned.utcoffset() == timedelta(0)


@pytest.mark.parametrize('progress_update', [False, True])
@pytest.mark.asyncio
async def test_patch_job_422_admin_lease_date_overflow(client, admin_headers, job_factory, db_sessions,
                                                     monkeypatch, progress_update):
    monkeypatch.setattr(config, 'JOB_TIMEOUT_SECONDS', 300)
    job_id = await job_factory(ProcessingState.PROCESSING)
    async with db_sessions() as db:
        job = await db.get(model.Job, job_id)
        before = (job.progress, job.last_change)
    fields = {'last_change': '9999-12-31T23:55:00Z'}
    if progress_update:
        fields['progress'] = 0.8
    response = await client.patch(f'/v1/jobs/{job_id}', headers=admin_headers, json=fields)
    assert response.status_code == 422, response.text
    assert response.json()['details'][0]['loc'] == ['body', 'last_change']
    async with db_sessions() as db:
        job = await db.get(model.Job, job_id)
        assert (job.progress, job.last_change) == before


@pytest.mark.parametrize('timeout', [0, 300])
@pytest.mark.asyncio
async def test_patch_job_200_admin_lease_date_boundary(client, admin_headers, job_factory, db_sessions,
                                                     monkeypatch, timeout):
    monkeypatch.setattr(config, 'JOB_TIMEOUT_SECONDS', timeout)
    job_id = await job_factory(ProcessingState.PROCESSING)
    timestamp = datetime.max.replace(tzinfo=timezone.utc) - timedelta(seconds=timeout, microseconds=0 if timeout else 1)
    response = await client.patch(f'/v1/jobs/{job_id}', headers=admin_headers,
                                  json={'last_change': timestamp.isoformat(), 'progress': 0.8})
    assert response.status_code == 200, response.text
    lease = base_objects.JobLease.model_validate(response.json()['data'])
    assert lease.server_time == timestamp
    assert lease.lease_expire_at == (datetime.max.replace(tzinfo=timezone.utc) if timeout else None)
    async with db_sessions() as db:
        job = await db.get(model.Job, job_id)
        assert job.last_change == timestamp
        assert job.progress == 0.8


@pytest.mark.parametrize('attempts', [None, 0, 1, 2, 10, 1000])
@pytest.mark.asyncio
async def test_patch_job_200_admin_attempt_counter_null_and_integer(client, admin_headers, job_factory,
                                                                  db_sessions, attempts):
    job_id = await job_factory(ProcessingState.NEW)
    async with db_sessions.begin() as db:
        (await db.get(model.Job, job_id)).previous_attempts = 3
    response = await client.patch(f'/v1/jobs/{job_id}', headers=admin_headers,
                                  json={'previous_attempts': attempts})
    assert response.status_code == 200, response.text
    async with db_sessions() as db:
        assert (await db.get(model.Job, job_id)).previous_attempts == attempts
    # Omitting the counter must preserve both explicit null and numeric values.
    response = await client.patch(f'/v1/jobs/{job_id}', headers=admin_headers, json={'progress': 0.6})
    assert response.status_code == 200, response.text
    async with db_sessions() as db:
        assert (await db.get(model.Job, job_id)).previous_attempts == attempts


@pytest.mark.parametrize('attempts', [-1, -2, -100, 1001, 2**31, 1.5, 1.0, True, False, '2', [], {}])
@pytest.mark.asyncio
async def test_patch_job_422_admin_invalid_attempt_counter(client, admin_headers, job_factory, db_sessions, attempts):
    job_id = await job_factory(ProcessingState.NEW)
    response = await client.patch(f'/v1/jobs/{job_id}', headers=admin_headers,
                                  json={'previous_attempts': attempts, 'progress': 0.9})
    assert response.status_code == 422, response.text
    assert response.json()['code'] == AppCode.REQUEST_VALIDATION_ERROR.value
    async with db_sessions() as db:
        job = await db.get(model.Job, job_id)
        assert job.previous_attempts == 0 and job.progress == 0.4


@pytest.mark.asyncio
async def test_patch_job_200_admin_null_counter_restarts_first_attempt(client, admin_headers, worker_headers,
                                                                    job_factory, db_sessions):
    job_id = await job_factory(ProcessingState.QUEUED)
    async with db_sessions.begin() as db:
        (await db.get(model.Job, job_id)).previous_attempts = 2
    response = await client.patch(f'/v1/jobs/{job_id}', headers=admin_headers, json={'previous_attempts': None})
    assert response.status_code == 200, response.text
    lease = await client.post('/v1/jobs/lease', headers=worker_headers)
    assert lease.status_code == 200 and lease.json()['data']['id'] == str(job_id)
    async with db_sessions() as db:
        assert (await db.get(model.Job, job_id)).previous_attempts == 0


@pytest.mark.parametrize('field', ['started_date', 'finished_date'])
@pytest.mark.asyncio
async def test_patch_job_200_admin_nullable_dates(client, admin_headers, job_factory, db_sessions, field):
    job_id = await job_factory(ProcessingState.DONE)
    timestamp = datetime.now(timezone.utc) - timedelta(days=1)
    async with db_sessions.begin() as db:
        setattr(await db.get(model.Job, job_id), field, timestamp)
    response = await client.patch(f'/v1/jobs/{job_id}', headers=admin_headers, json={'progress': 0.5})
    assert response.status_code == 200, response.text
    async with db_sessions() as db:
        assert getattr(await db.get(model.Job, job_id), field) == timestamp
    response = await client.patch(f'/v1/jobs/{job_id}', headers=admin_headers, json={field: None})
    assert response.status_code == 200, response.text
    async with db_sessions() as db:
        assert getattr(await db.get(model.Job, job_id), field) is None
    response = await client.get(f'/v1/jobs/{job_id}', headers=admin_headers)
    assert response.status_code == 200 and response.json()['data'][field] is None


@pytest.mark.asyncio
async def test_patch_job_200_admin_null_finished_date_overrides_default(client, admin_headers, job_factory, db_sessions):
    job_id = await job_factory(ProcessingState.PROCESSING)
    response = await client.patch(f'/v1/jobs/{job_id}', headers=admin_headers,
                                  json={'state': 'done', 'finished_date': None})
    assert response.status_code == 200 and response.json()['code'] == AppCode.JOB_COMPLETED.value
    async with db_sessions() as db:
        job = await db.get(model.Job, job_id)
        assert job.state == ProcessingState.DONE and job.finished_date is None


@pytest.mark.parametrize('field', ['log', 'log_user', 'final_log', 'final_log_user'])
@pytest.mark.parametrize('history', [False, True])
@pytest.mark.parametrize('append_logs', [False, True])
@pytest.mark.asyncio
async def test_patch_job_200_admin_null_log_current_attempt(client, admin_headers, job_factory,
                                                           db_sessions, field, history, append_logs):
    job_id = await job_factory(ProcessingState.PROCESSING)
    entries = {'0': 'earlier attempt', '1': 'current attempt'} if history else {'0': 'current attempt'}
    async with db_sessions.begin() as db:
        job = await db.get(model.Job, job_id)
        job.previous_attempts = int(history)
        for log_field in ['log', 'log_user', 'final_log', 'final_log_user']:
            setattr(job, log_field, entries)
    response = await client.patch(f'/v1/jobs/{job_id}', headers=admin_headers, json={'progress': 0.5})
    assert response.status_code == 200, response.text
    async with db_sessions() as db:
        assert getattr(await db.get(model.Job, job_id), field) == entries
    response = await client.patch(f'/v1/jobs/{job_id}', headers=admin_headers,
                                  params={'append_logs': str(append_logs).lower()}, json={field: None})
    assert response.status_code == 200, response.text
    if field in {'log', 'log_user'}:
        assert response.json()['data']['id'] == str(job_id)
    async with db_sessions() as db:
        job = await db.get(model.Job, job_id)
        assert getattr(job, field) == ({'0': 'earlier attempt'} if history else None)
        for untouched in {'log', 'log_user', 'final_log', 'final_log_user'} - {field}:
            assert getattr(job, untouched) == entries


@pytest.mark.asyncio
@pytest.mark.parametrize("fields", [{"previous_attempts": None}, {"last_change": None},
                                    {"finished_date": None}, {"meta_json_required": False}])
async def test_patch_job_422_manager_admin_fields(client, manager_headers, job_factory, fields):
    job_id = await job_factory(ProcessingState.PROCESSING)
    response = await client.patch(f"/v1/jobs/{job_id}", headers=manager_headers, json=fields)
    assert response.status_code == 422, response.text


@pytest.mark.asyncio
async def test_patch_job_200_manager_cancel_other_owner(client, manager_headers, job_factory):
    job_id = await job_factory(ProcessingState.NEW)
    response = await client.patch(f"/v1/jobs/{job_id}", headers=manager_headers, json={"state": "cancelled"})
    assert response.status_code == 200, response.text
    assert response.json()["code"] == AppCode.JOB_CANCELLED.value


@pytest.mark.asyncio
@pytest.mark.parametrize("state", [ProcessingState.CANCELLED, ProcessingState.DONE, ProcessingState.FAILED])
async def test_patch_job_409_manager_cancel_terminal_job(client, manager_headers, job_factory, state):
    job_id = await job_factory(state)
    response = await client.patch(f"/v1/jobs/{job_id}", headers=manager_headers, json={"state": "cancelled"})
    assert response.status_code == 409, response.text
    assert response.json()["code"] == AppCode.JOB_UNCANCELLABLE.value


#
# GET /v1/jobs/{job_id}/result - 200, 403, 404, 409, 410, 422, 425
#

@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[0]], ids=[AppCode.JOB_RESULT_RETRIEVED], indirect=True)
async def test_get_job_result_200(client, reader_headers, job_marked_done):
    job = job_marked_done["created_job"]
    job_id = job["id"]

    r = await client.get(f"/v1/jobs/{job_id}/result", headers=reader_headers)
    assert r.status_code == 200, r.text

    # check for zip
    assert r.headers["Content-Type"] == "application/zip"
    body = r.content
    assert isinstance(body, bytes)
    assert len(body) > 0
    disposition = r.headers["Content-Disposition"]
    assert disposition.startswith("attachment;")
    params = disposition.split(";")
    filename_param = next((p for p in params if p.strip().startswith("filename=")), None)
    assert filename_param is not None
    filename = filename_param.split("=", 1)[1].strip().strip('"')
    assert filename.endswith(".zip")

    is_zip = False
    with io.BytesIO(body) as zip_bytes_io:
        import zipfile
        with zipfile.ZipFile(zip_bytes_io, 'r') as zip_file:
            is_zip = True

    assert is_zip


@pytest.mark.parametrize("reader_role", ["user", "readonly", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[0]], ids=[AppCode.JOB_CANCELLED], indirect=True)
async def test_get_job_result_409_job_cancelled(client, reader_headers, cancelled_new_job):
    job = cancelled_new_job["created_job"]
    job_id = job["id"]

    r = await client.get(f"/v1/jobs/{job_id}/result", headers=reader_headers)
    assert r.status_code == 409, r.text

    body = r.json()
    assert body["code"] == AppCode.JOB_CANCELLED.value


@pytest.mark.parametrize("reader_role", ["user", "readonly", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[0]], ids=[AppCode.JOB_FAILED], indirect=True)
async def test_get_job_result_409_job_failed(client, reader_headers, failed_job):
    job = failed_job["created_job"]
    job_id = job["id"]

    r = await client.get(f"/v1/jobs/{job_id}/result", headers=reader_headers)
    assert r.status_code == 409, r.text

    body = r.json()
    assert body["code"] == AppCode.JOB_FAILED.value


@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[0]], ids=[AppCode.JOB_RESULT_GONE.value], indirect=True)
async def test_get_job_result_410(client, reader_headers, job_marked_done, tmp_path):
    job  = job_marked_done["created_job"]
    job_id = job["id"]

    result_path = tmp_path / "results" / f"{job_id}.zip"
    assert os.path.exists(result_path), f"Result file should exist at {result_path} in the test directory"
    os.remove(result_path)

    r = await client.get(f"/v1/jobs/{job_id}/result", headers=reader_headers)
    assert r.status_code == 410, r.text

    body = r.json()
    assert body["code"] == AppCode.JOB_RESULT_GONE.value


@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.asyncio
async def test_get_job_result_410_after_cleanup(client, reader_headers, db_sessions, output_storage, output_factory):
    job_id, _ = await output_factory(ProcessingState.DONE, output_storage - timedelta(days=8))
    response = await client.get(f"/v1/jobs/{job_id}/result", headers=reader_headers)
    assert response.status_code == 200
    assert response.content == b"output"
    async with db_sessions() as db:
        await cleanup.delete_expired_job_outputs(db)
    response = await client.get(f"/v1/jobs/{job_id}/result", headers=reader_headers)
    assert response.status_code == 410, response.text
    assert response.json()["code"] == AppCode.JOB_RESULT_GONE.value


@pytest.mark.parametrize("reader_role", ["user", "readonly", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[0]], ids=[AppCode.JOB_RESULT_NOT_READY.value], indirect=True)
async def test_get_job_result_425_job_new(client, reader_headers, created_job):
    job = created_job["created_job"]
    job_id = job["id"]

    r = await client.get(f"/v1/jobs/{job_id}/result", headers=reader_headers)
    assert r.status_code == 425, r.text

    body = r.json()
    assert body["code"] == AppCode.JOB_RESULT_NOT_READY.value
    assert "state" in body["details"]
    assert body["details"]["state"] == base_objects.ProcessingState.NEW.value


@pytest.mark.parametrize("reader_role", ["user", "readonly", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[0]], ids=[AppCode.JOB_RESULT_NOT_READY.value], indirect=True)
async def test_get_job_result_425_job_queued(client, reader_headers, job_with_required_uploads_by_payload_name):
    job = job_with_required_uploads_by_payload_name["created_job"]
    job_id = job["id"]

    r = await client.get(f"/v1/jobs/{job_id}/result", headers=reader_headers)
    assert r.status_code == 425, r.text

    body = r.json()
    assert body["code"] == AppCode.JOB_RESULT_NOT_READY.value
    assert "state" in body["details"]
    assert body["details"]["state"] == base_objects.ProcessingState.QUEUED.value


@pytest.mark.parametrize("reader_role", ["user", "readonly", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[0]], ids=[AppCode.JOB_RESULT_NOT_READY.value], indirect=True)
async def test_get_job_result_425_job_processing(client, reader_headers, lease_job):
    job = lease_job["created_job"]
    job_id = job["id"]

    r = await client.get(f"/v1/jobs/{job_id}/result", headers=reader_headers)
    assert r.status_code == 425, r.text

    body = r.json()
    assert body["code"] == AppCode.JOB_RESULT_NOT_READY.value
    assert "state" in body["details"]
    assert body["details"]["state"] == base_objects.ProcessingState.PROCESSING.value


@pytest.mark.parametrize("reader_role", ["user", "readonly", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [JOB_DEFINITION_PAYLOADS[0]], ids=[AppCode.JOB_RESULT_NOT_READY.value], indirect=True)
async def test_get_job_result_425_job_error(client, reader_headers, job_marked_error):
    job = job_marked_error["created_job"]
    job_id = job["id"]

    r = await client.get(f"/v1/jobs/{job_id}/result", headers=reader_headers)
    assert r.status_code == 425, r.text

    body = r.json()
    assert body["code"] == AppCode.JOB_RESULT_NOT_READY.value
    assert "state" in body["details"]
    assert body["details"]["state"] == base_objects.ProcessingState.ERROR.value


@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.asyncio
async def test_get_job_result_404_job_not_found(client, reader_headers):
    job_id = uuid4()
    response = await client.request('GET', f'/v1/jobs/{job_id}/result', headers=reader_headers)
    assert response.status_code == 404, response.text
    assert response.json()["code"] == AppCode.JOB_NOT_FOUND.value


@pytest.mark.asyncio
async def test_get_job_result_403_job_access_forbidden(client, user_headers, job_factory, worker_key):
    job_id = await job_factory(base_objects.ProcessingState.NEW, owner_key_id=worker_key.id)
    response = await client.request('GET', f'/v1/jobs/{job_id}/result', headers=user_headers)
    assert response.status_code == 403, response.text
    assert response.json()["code"] == AppCode.API_KEY_FORBIDDEN_FOR_JOB.value


@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.asyncio
async def test_get_job_result_422_invalid_request(client, reader_headers):
    response = await client.request('GET', '/v1/jobs/not-a-uuid/result', headers=reader_headers)
    assert response.status_code == 422, response.text
    assert response.json()["code"] == AppCode.REQUEST_VALIDATION_ERROR.value


@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.parametrize("failure", ["open", "read", "disconnect"])
@pytest.mark.asyncio
async def test_get_job_result_200_stream_failure(client, reader_headers, download_case, db_sessions, monkeypatch, failure):
    case = await download_case("result")
    await interrupt_download(main.app, case.url, reader_headers, case.path, monkeypatch, failure)
    assert case.path.read_bytes() == case.content
    await assert_records_unchanged(db_sessions, case.records)
    retry = await client.get(case.url, headers=reader_headers)
    assert retry.status_code == 200, retry.text
    assert retry.content == case.content



@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.asyncio
async def test_get_job_result_404_disappeared_after_check(client, reader_headers, job_factory, db_sessions, monkeypatch):
    job_id = await job_factory(ProcessingState.DONE)
    delete_job_after_exists(monkeypatch, db_sessions, job_id)
    response = await client.get(f"/v1/jobs/{job_id}/result", headers=reader_headers)
    assert response.status_code == 404, response.text
    assert response.json()["code"] == AppCode.JOB_NOT_FOUND.value


@pytest.mark.parametrize('state', list(ProcessingState))
@pytest.mark.asyncio
async def test_get_job_result_200_admin_any_state(client, admin_headers, job_factory, state):
    job_id = await job_factory(state)
    Path(config.RESULTS_DIR, f'{job_id}.zip').write_bytes(VALID_ZIP)
    response = await client.get(f'/v1/jobs/{job_id}/result', headers=admin_headers)
    assert response.status_code == 200, response.text
    assert response.content == VALID_ZIP


#
# GET / - 307
#

@pytest.mark.asyncio
async def test_get_root_307_docs_redirect(client):
    response = await client.get("/", follow_redirects=False)
    assert response.status_code == 307
    assert response.headers["location"] == "/docs"


#
# GET /v1/engines - 200, 403, 422
#

@pytest.mark.asyncio
@pytest.mark.parametrize("role", ["readonly", "user", "worker"])
async def test_get_engines_200_public_fields(client, engine_factory, role):
    await engine_factory(name="Engine10")
    await engine_factory(name="Engine2")
    await engine_factory(name="Inactive", active=False)
    private = await engine_factory(name="Private", public=False, files_updated=datetime.now(timezone.utc))
    await engine_factory(name="InactivePrivate", active=False, public=False)
    headers = {"X-API-Key": getattr(config, f"TEST_{role.upper()}_KEY")}
    response = await client.get("/v1/engines", headers=headers)
    assert response.status_code == 200, response.text
    assert response.json()["code"] == AppCode.ENGINES_RETRIEVED.value
    engines = response.json()["data"]
    assert [e["name"] for e in engines] == (
        ["Engine2", "Engine10", "Private"] if role == "worker" else ["Engine2", "Engine10"]
    )
    for engine in engines:
        assert all(engine.get(field) is None for field in ("active", "definition", "created_date", "last_used"))
        if role != "worker":
            assert engine.get("id") is None and engine.get("files_updated") is None

    response = await client.get("/v1/engines", params={"name": private.name}, headers=headers)
    assert response.status_code == 200, response.text
    if role == "worker":
        engine, = response.json()["data"]
        assert engine["public"] is False
        assert engine["id"] == str(private.id)
        assert datetime.fromisoformat(engine["files_updated"]) == private.files_updated
    else:
        assert response.json()["data"] == []

    for public, expected in (
        ("true", ["Engine2", "Engine10"]),
        ("false", ["Private"] if role == "worker" else []),
    ):
        response = await client.get("/v1/engines", params={"public": public}, headers=headers)
        assert response.status_code == 200, response.text
        assert [engine["name"] for engine in response.json()["data"]] == expected


@pytest.mark.asyncio
async def test_get_engines_200_worker_definitions(client, engine_factory):
    await engine_factory(name="Public")
    await engine_factory(name="Inactive", active=False)
    private = await engine_factory(name="Private", public=False, files_updated=datetime.now(timezone.utc))
    response = await client.get("/v1/engines", params={"show_definition": "true"},
                                headers={"X-API-Key": config.TEST_WORKER_KEY})
    assert response.status_code == 200, response.text
    assert response.json()["code"] == AppCode.ENGINES_RETRIEVED.value
    engines = response.json()["data"]
    assert [engine["name"] for engine in engines] == ["Private", "Public"]
    for engine in engines:
        assert engine["definition"] == {"type": "test"}
        assert all(engine.get(field) is None for field in ("active", "created_date", "last_used"))
    assert engines[0]["id"] == str(private.id)


@pytest.mark.asyncio
@pytest.mark.parametrize("params,code,role", [
    *((params, AppCode.API_KEY_FORBIDDEN_FOR_ENGINE_ACTIVE, role)
      for params in ({"active": "true"}, {"active": "false"}) for role in ("readonly", "user", "worker")),
    *(({"show_definition": "true"}, AppCode.API_KEY_FORBIDDEN_FOR_ENGINE_DEFINITION, role)
      for role in ("readonly", "user")),
])
async def test_get_engines_403_admin_filters(client, params, code, role):
    response = await client.get("/v1/engines", params=params,
        headers={"X-API-Key": getattr(config, f"TEST_{role.upper()}_KEY")})
    assert response.status_code == 403, response.text
    assert response.json()["code"] == code.value


@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.parametrize("field", ["default", "public"])
@pytest.mark.asyncio
async def test_get_engines_422_invalid_filter(client, user_headers, field):
    response = await client.get("/v1/engines", headers=user_headers, params={field: "invalid"})
    assert response.status_code == 422, response.text
    assert response.json()["code"] == AppCode.REQUEST_VALIDATION_ERROR.value



@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.asyncio
async def test_get_engines_500_unexpected_crud_result(client, reader_headers, monkeypatch, invariant_errors):
    code = AppCode.API_KEY_VALID
    monkeypatch.setattr(general_routes.general_cruds, "get_engines", AsyncMock(return_value=([], code)))
    response = await client.get("/v1/engines", headers=reader_headers)
    assert_route_invariant(response, invariant_errors, code)


#
# GET /openapi.json - 200
#

@pytest.mark.parametrize("user_role", ["user", "admin", "manager"])
@pytest.mark.asyncio
@pytest.mark.parametrize("visible", [True, False], ids=["visible", "hidden"])
@pytest.mark.parametrize("flag,method,path", OPENAPI_VISIBILITY_ROUTES, ids=[row[0] for row in OPENAPI_VISIBILITY_ROUTES])
async def test_get_openapi_200_endpoint_visibility(client, user_headers, readonly_headers, monkeypatch, visible,
                                                   flag, method, path, job_with_deletion_timestamps):
    # Startup configuration binding is tested independently in a fresh process.
    for other_flag, other_method, other_path in OPENAPI_VISIBILITY_ROUTES:
        set_route_visibility(monkeypatch, main.app, other_method, other_path, visible if other_flag == flag else True)
    monkeypatch.setattr(config, "SHOW_SECTIONS", {"User", "Worker", "Admin"})
    monkeypatch.setattr(main.app, "openapi_schema", None)
    schema = await client.get("/openapi.json")
    assert schema.status_code == 200, schema.text
    operations = {(verb, url) for url, methods in schema.json()["paths"].items() for verb in methods}
    assert ((method, path) in operations) == visible
    for other_flag, other_method, other_path in OPENAPI_VISIBILITY_ROUTES:
        if other_flag != flag:
            assert (other_method, other_path) in operations
    # The cached schema must preserve the same visibility.
    cached = await client.get("/openapi.json")
    assert cached.status_code == 200
    assert cached.json() == schema.json()

    kwargs = {}
    if method == "get":
        url, expected_status, expected_code = path, 200, AppCode.ENGINES_RETRIEVED
    else:
        job_id, _ = await job_with_deletion_timestamps(ProcessingState.NEW)
        url = path.format(job_id=job_id, image_name="page.jpg")
        expected_status = 201
        if flag == "SHOW_PUT_METADATA":
            kwargs = {"json": {"source": "visibility test"}}
            expected_code = AppCode.META_JSON_UPLOADED
        else:
            data, content_type, expected_code = {
                "SHOW_PUT_IMAGE": (*make_white_image_bytes(), AppCode.IMAGE_UPLOADED),
                "SHOW_PUT_ALTO": (VALID_ALTO_XML, "application/xml", AppCode.ALTO_UPLOADED),
                "SHOW_PUT_PAGE": (VALID_PAGE_XML, "application/xml", AppCode.PAGE_UPLOADED),
            }[flag]
            kwargs = {"files": {"file": ("upload", data, content_type)}}
    response = await client.request(method, url, headers=user_headers, **kwargs)
    assert response.status_code == expected_status, response.text
    assert response.json()["code"] == expected_code.value
    unauthenticated = await client.request(method, url, **kwargs)
    assert unauthenticated.status_code == 401, unauthenticated.text
    assert unauthenticated.json()["code"] == AppCode.API_KEY_MISSING.value
    if method == "put":
        forbidden = await client.request(method, url, headers=readonly_headers, **kwargs)
        assert forbidden.status_code == 403, forbidden.text
        assert forbidden.json()["code"] == AppCode.API_KEY_ROLE_FORBIDDEN.value


@pytest.mark.asyncio
@pytest.mark.parametrize("sections", [set(combo) for size in range(4)
    for combo in combinations(("User", "Worker", "Admin"), size)] + [{"General"}, {"Debug"}, {"Unknown"}],
    ids=lambda sections: ",".join(sorted(sections)) or "none")
@pytest.mark.parametrize("visibility", ["all", "none", "mixed"])
async def test_get_openapi_200_sections(client, user_headers, worker_headers, admin_headers,
                                       job_factory, monkeypatch, sections, visibility):
    hidden = set()
    for index, (flag, method, path) in enumerate(OPENAPI_VISIBILITY_ROUTES):
        visible = visibility == "all" or (visibility == "mixed" and index % 2 == 0)
        set_route_visibility(monkeypatch, main.app, method, path, visible)
        if not visible:
            hidden.add((method, path))
    monkeypatch.setattr(config, "SHOW_SECTIONS", sections)
    monkeypatch.setattr(main.app, "openapi_schema", None)
    response = await client.get("/openapi.json")
    assert response.status_code == 200, response.text
    paths = response.json()["paths"]
    actual = {(method, path) for path, operations in paths.items() for method in operations}
    expected = set().union(*(operations for section, operations in OPENAPI_SECTION_OPERATIONS.items()
                             if section in sections)) - hidden
    assert actual == expected
    assert all(operations for operations in paths.values())
    # Root/debug stay undocumented even when their section names are requested.
    assert "/" not in paths
    assert "/debug/jobs/{job_id}/start" not in paths

    for method, url, headers, code in [
        ("get", "/v1/me", user_headers, AppCode.API_KEY_VALID),
        ("post", "/v1/jobs/lease", worker_headers, AppCode.JOB_QUEUE_EMPTY),
        ("get", "/v1/admin/keys", admin_headers, AppCode.KEYS_RETRIEVED),
    ]:
        result = await client.request(method, url, headers=headers)
        assert result.status_code == 200, result.text
        assert result.json()["code"] == code.value
    job_id = await job_factory(ProcessingState.NEW)
    result = await client.put(f"/debug/jobs/{job_id}/start", headers=admin_headers)
    assert result.status_code == 200, result.text
    assert result.json()["code"] == AppCode.JOB_STARTED.value


@pytest.mark.parametrize("disabled", [None, "all", *[flag for flag, _, _ in OPENAPI_VISIBILITY_ROUTES]],
                         ids=lambda disabled: disabled or "defaults")
def test_openapi_visibility_flags_from_environment(tmp_path, disabled):
    # Route decorators capture config values during import. Avoid reloading
    # shared application modules or starting a DB lifespan just to check this.
    env = os.environ.copy()
    for flag, _, _ in OPENAPI_VISIBILITY_ROUTES:
        env.pop(flag, None)
        if disabled == "all" or disabled == flag:
            env[flag] = "false"
    env.pop("SHOW_SECTIONS", None)
    if disabled == "all":
        env["SHOW_SECTIONS"] = ""
    elif disabled is not None:
        env["SHOW_SECTIONS"] = " Worker , Admin "
    for name in ("JOBS", "RESULTS", "ARTIFACTS", "ENGINES", "LOGGING"):
        env[f"{name}_DIR"] = str(tmp_path / name.lower())
    env["BASE_DIR"] = str(tmp_path)
    env["DATABASE_URL"] = "postgresql+asyncpg://unused:unused@127.0.0.1:1/unused"
    env.pop("INTERNAL_MAIL_SERVER", None)
    env["PYTHONPATH"] = os.pathsep.join(filter(None, [str(Path(__file__).resolve().parents[2]), env.get("PYTHONPATH")]))
    script = """
import sys
from doc_api.api.main import app
from doc_api.api.routes.helpers import app_routes
from doc_api.config import config
from doc_api.tests.helpers import OPENAPI_SECTION_OPERATIONS, OPENAPI_VISIBILITY_ROUTES
disabled = sys.argv[1]
sections = {"User", "Worker", "Admin", "Monitor"} if not disabled else (set() if disabled == "all" else {"Worker", "Admin"})
assert config.SHOW_SECTIONS - {""} == sections
hidden = set()
for flag, method, path in OPENAPI_VISIBILITY_ROUTES:
    expected = disabled not in {"all", flag}
    route = next(route for route in app_routes(app) if route.path == path and method.upper() in (route.methods or ()))
    assert getattr(config, flag) == expected, flag
    assert route.include_in_schema == expected, flag
    if not expected:
        hidden.add((method, path))
expected = set().union(*(operations for section, operations in OPENAPI_SECTION_OPERATIONS.items() if section in sections)) - hidden
actual = {(method, path) for path, operations in app.openapi()["paths"].items() for method in operations}
assert actual == expected, (actual, expected)
"""
    result = subprocess.run([sys.executable, "-c", script, disabled or ""], cwd=tmp_path,
                            env=env, capture_output=True, text=True, timeout=45)
    assert result.returncode == 0, result.stdout + result.stderr


#
# GET /docs, /docs/oauth2-redirect, /redoc, /openapi.json - 200
#

@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["/docs", "/docs/oauth2-redirect", "/redoc", "/openapi.json"])
async def test_get_documentation_200_public_pages(client, path):
    response = await client.get(path)
    assert response.status_code == 200, response.text
    assert response.headers["content-type"].startswith("application/json" if path == "/openapi.json" else "text/html")


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["/docs", "/docs/oauth2-redirect", "/redoc", "/openapi.json"])
async def test_head_documentation_200_public_pages(client, path):
    response = await client.head(path)
    assert response.status_code == 200, response.text
    assert not response.content


@pytest.mark.parametrize("reader_role", ["user", "readonly", "admin", "manager"])
@pytest.mark.parametrize("latest", [None, "current public"])
@pytest.mark.asyncio
async def test_get_job_200_attempt_logs(client, reader_headers, reader_role, job_factory, db_sessions, latest):
    job_id = await job_factory(ProcessingState.DONE)
    async with db_sessions.begin() as db:
        job = await db.get(model.Job, job_id)
        job.previous_attempts = 10
        job.log = {'10': 'current technical', '2': 'middle technical', '0': 'old technical'}
        job.log_user = {'2': 'middle public', '0': 'old public'}
        if latest is not None:
            job.log_user['10'] = latest
    detail = await client.get(f"/v1/jobs/{job_id}", headers=reader_headers)
    listing = await client.get("/v1/jobs", headers=reader_headers, params={"include_logs": True})
    assert detail.status_code == listing.status_code == 200
    listed = next(item for item in listing.json()["data"] if item["id"] == str(job_id))
    expected = "old public\n\nmiddle public" + ("\n\n" + latest if latest is not None else "") if reader_role in {"admin", "manager"} else latest
    for job in [detail.json()["data"], listed]:
        assert job.get("log_user") == expected
        if reader_role in {"admin", "manager"}:
            assert job["log"] == "old technical\n\nmiddle technical\n\ncurrent technical"
        else:
            assert "log" not in job


@pytest.mark.parametrize('reader_role', ['user', 'readonly', 'admin', 'manager'])
@pytest.mark.parametrize('latest', [None, 'user last'])
@pytest.mark.asyncio
async def test_get_job_200_final_reports(client, reader_headers, reader_role, job_factory, db_sessions, latest):
    job_id = await job_factory(ProcessingState.DONE)
    async with db_sessions.begin() as db:
        job = await db.get(model.Job, job_id)
        job.previous_attempts = 10
        job.final_log = {'10': 'technical last', '0': 'technical first', '2': 'technical middle'}
        job.final_log_user = {'2': 'user middle', '0': 'user first'}
        if latest is not None:
            job.final_log_user['10'] = latest
    for url in (f'/v1/jobs/{job_id}', '/v1/jobs'):
        response = await client.get(url, headers=reader_headers,
                                    params={'include_logs': True} if url == '/v1/jobs' else {})
        assert response.status_code == 200, response.text
        data = response.json()['data']
        if url == '/v1/jobs':
            data = next(job for job in data if job['id'] == str(job_id))
        if reader_role in {'admin', 'manager'}:
            assert data['final_log'] == 'technical first\n\ntechnical middle\n\ntechnical last'
            assert data['final_log_user'] == 'user first\n\nuser middle' + ('\n\n' + latest if latest is not None else '')
        else:
            assert 'final_log' not in data
            assert data.get('final_log_user') == latest
