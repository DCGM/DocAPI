import hashlib
import json
import logging
import os
from collections import Counter
from datetime import datetime, timezone
from types import NoneType

import fastapi

import cv2
import numpy as np
from fastapi import Depends, UploadFile, status, Request, Body, Query
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse

from aiofiles import os as aiofiles_os

from sqlalchemy.ext.asyncio import AsyncSession

from doc_api.api.guards.general_guards import challenge_job_exists, require_job_record
from doc_api.api.routes import root_router
from doc_api.api.routes.general_routes import prepare_job_data, displayed_engine_settings, \
    mask_job_logs
from doc_api.api.routes.helpers import RouteInvariantError
from doc_api.api.file_saving import file_save_transaction
from doc_api.api.guards.user_guards import challenge_user_access_to_new_job, challenge_user_access_to_job
from doc_api.api.authentication import require_api_key
from doc_api.api.cruds import user_cruds, general_cruds
from doc_api.api.database import get_async_session
from doc_api.api.schemas import base_objects
from doc_api.api.schemas.responses import DocAPIResponseClientError, AppCode, DocAPIResponseOK, make_responses, \
    validate_ok_response, DocAPIClientErrorException, GENERAL_RESPONSES
from doc_api.api.validators.alto_validator import validate_alto_basic
from doc_api.api.validators.page_validator import validate_page_basic
from doc_api.api.validators.xml_validator import is_well_formed_xml
from doc_api.db import model
from doc_api.config import config

from typing import List, Union, Annotated, Optional
from uuid import UUID


logger = logging.getLogger(__name__)


def check_json_content_type(request: Request):
    """FastAPI parses a body as JSON only when the request says so
    (Content-Type application/json or +json); any other body would reach a
    route taking any JSON value as text and be stored as a JSON string. Such a
    request gets the usual 422 response, as invalid JSON does."""
    media_type = request.headers.get("content-type", "").split(";", 1)[0].strip().lower()
    if media_type != "application/json" and not (media_type.startswith("application/") and media_type.endswith("+json")):
        raise RequestValidationError([{"type": "json_invalid", "loc": ("body",), "input": media_type or None,
                                       "msg": "The body must be sent as JSON (Content-Type: application/json)"}])


def check_image_extensions(job_definition: base_objects.JobDefinition) -> None:
    """Reject image names whose extension the server settings do not allow.

    The errors have the form of schema validation errors and are raised as a
    RequestValidationError, so the client gets the usual 422 response.
    """
    errors = []
    for index, image in enumerate(job_definition.images):
        _, extension = os.path.splitext(image.name.strip())
        location = ("body", "images", index, "name")
        if config.ALLOWED_IMAGE_EXTENSIONS:
            if extension.lower() not in config.ALLOWED_IMAGE_EXTENSIONS:
                extensions = ", ".join(sorted(config.ALLOWED_IMAGE_EXTENSIONS))
                errors.append({"type": "image_extension_not_allowed", "loc": location, "input": image.name,
                               "msg": f"Image name must use one of these extensions: {extensions}.",
                               "ctx": {"extensions": extensions}})
        elif config.REQUIRE_IMAGE_EXTENSION and (not extension or extension == "."):
            errors.append({"type": "image_extension_required", "loc": location, "input": image.name,
                           "msg": "Image name must include a filename extension (e.g. page.jpg)."})
    if errors:
        raise RequestValidationError(errors)


POST_JOB_RESPONSES = {
    AppCode.JOB_NOT_FOUND: GENERAL_RESPONSES[AppCode.JOB_NOT_FOUND],
    AppCode.JOB_CREATED: {
        "status": fastapi.status.HTTP_201_CREATED,
        "description": "Job created successfully.",
        "model": DocAPIResponseOK[base_objects.Job],
        "model_data": base_objects.Job,
        "detail": "Job created successfully.",
    },
    AppCode.ENGINE_NOT_FOUND: {
        "status": fastapi.status.HTTP_404_NOT_FOUND,
        "description": "The specified engine does not exist.",
        "model": DocAPIResponseClientError,
        "detail": "The specified engine does not exist."
    },
    AppCode.ENGINE_INACTIVE: {
        "status": fastapi.status.HTTP_409_CONFLICT,
        "description": "The specified engine is inactive.",
        "model": DocAPIResponseClientError,
        "detail": "The specified engine is inactive."
    },
    AppCode.API_KEY_FORBIDDEN_FOR_ENGINE_VERSION: {
        "status": fastapi.status.HTTP_403_FORBIDDEN,
        "description": "Regular API keys are not allowed to specify 'engine_version'.",
        "model": DocAPIResponseClientError,
        "detail": "Regular API keys are not allowed to specify 'engine_version'."
    },
    AppCode.REQUEST_VALIDATION_ERROR: {
        "status": fastapi.status.HTTP_422_UNPROCESSABLE_CONTENT,
        "description": "Input validation failed",
        "model": DocAPIResponseClientError,
        "detail": "Validation of the job definition failed. Please see the documentation for the correct format.",
        "details": [
                        {
                            "loc": ["body", "images", 0, "name"],
                            "msg": "field required",
                            "type": "value_error.missing",
                        },
                        {
                            "loc": ["body", "images", "name"],
                            "msg": "Duplicate image names found: {duplicate_names}",
                            "type": "value_error.duplicate",
                        },
                        {
                            "loc": ["body", "images", 1, "order"],
                            "msg": "value is not a valid integer",
                            "type": "type_error.integer",
                        },
                        {
                            "loc": ["body", "alto_required"],
                            "msg": "value could not be parsed to a boolean",
                            "type": "type_error.bool",
                        },
                    ]
    }
}
@root_router.post(
    "/v1/jobs",
    summary=config.JOB_DEFINITION_SUMMARY,
    tags=["User"],
    openapi_extra={"x-order": 101},
    description=config.JOB_DEFINITION_DESCRIPTION,
    status_code=fastapi.status.HTTP_201_CREATED,
    responses=make_responses(POST_JOB_RESPONSES))
async def post_job(
        request: Request,
        job_definition: base_objects.JobDefinition = Body(..., openapi_examples=config.JOB_DEFINITION_EXAMPLES),
        key: model.Key = Depends(require_api_key(base_objects.KeyRole.USER)),
        db: AsyncSession = Depends(get_async_session)):

    check_image_extensions(job_definition)
    duplicates_name = [item for item, count in Counter([x.name for x in job_definition.images]).items() if count > 1]
    if duplicates_name:
        raise DocAPIClientErrorException(
            status=status.HTTP_422_UNPROCESSABLE_CONTENT,
            code=AppCode.REQUEST_VALIDATION_ERROR,
            detail="Validation of the job definition failed. Duplicate image names are not allowed.",
            details=[{
                "loc": ["body", "images", "name"],
                "msg": f"Duplicate image names found: {', '.join(duplicates_name)}",
                "type": "value_error.duplicate",
            }]
        )

    if key.role == base_objects.KeyRole.ADMIN:
        db_job, job_code = await user_cruds.create_job(db=db, key_id=key.id, job_definition=job_definition)
    else:
        if key.role != base_objects.KeyRole.MANAGER and job_definition.engine_version is not None:
            raise DocAPIClientErrorException(
                status=status.HTTP_403_FORBIDDEN,
                code=AppCode.API_KEY_FORBIDDEN_FOR_ENGINE_VERSION,
                detail=POST_JOB_RESPONSES[AppCode.API_KEY_FORBIDDEN_FOR_ENGINE_VERSION]["detail"]
            )
        db_job, job_code = await user_cruds.create_job(
            db=db, key_id=key.id, job_definition=job_definition,
            require_active_engine=True,
            require_public_engine=key.role != base_objects.KeyRole.MANAGER,
        )

    if job_code == AppCode.ENGINE_NOT_FOUND:
        raise DocAPIClientErrorException(
            status=status.HTTP_404_NOT_FOUND,
            code=AppCode.ENGINE_NOT_FOUND,
            detail=POST_JOB_RESPONSES[AppCode.ENGINE_NOT_FOUND]["detail"]
        )
    elif job_code == AppCode.ENGINE_INACTIVE:
        raise DocAPIClientErrorException(
            status=status.HTTP_409_CONFLICT,
            code=AppCode.ENGINE_INACTIVE,
            detail=POST_JOB_RESPONSES[AppCode.ENGINE_INACTIVE]["detail"]
        )

    if job_code != AppCode.JOB_CREATED:
        raise RouteInvariantError(code=job_code, request=request)

    db_images, images_code = await general_cruds.get_job_images(db=db, job_id=db_job.id)
    if images_code == AppCode.JOB_NOT_FOUND:
        require_job_record(None, images_code, request)
    if images_code != AppCode.IMAGES_RETRIEVED:
        raise RouteInvariantError(code=images_code, request=request)
    db_engine = None
    if db_job.engine_id is not None:
        db_engine, engine_code = await general_cruds.get_engine(db=db, engine_id=db_job.engine_id)
        if engine_code != AppCode.ENGINE_RETRIEVED:
            raise RouteInvariantError(code=engine_code, request=request)

    data = await prepare_job_data(db_job=db_job, db_images=db_images, key=key, db_engine=db_engine)
    return validate_ok_response(DocAPIResponseOK[base_objects.Job](
        status=status.HTTP_201_CREATED,
        code=AppCode.JOB_CREATED,
        detail=POST_JOB_RESPONSES[AppCode.JOB_CREATED]["detail"],
        data=data), exclude_none=key.role in {base_objects.KeyRole.USER})


GET_JOBS_RESPONSES = {
    AppCode.API_KEY_FORBIDDEN_FOR_JOB: GENERAL_RESPONSES[AppCode.API_KEY_FORBIDDEN_FOR_JOB],
    AppCode.JOBS_RETRIEVED: {
        "status": fastapi.status.HTTP_200_OK,
        "description": "Jobs retrieved successfully.",
        "model": DocAPIResponseOK[List[base_objects.JobListItem]],
        "model_data": List[base_objects.JobListItem],
        "detail": "Jobs retrieved successfully.",
    }
}
@root_router.get(
    "/v1/jobs",
    summary="Get Jobs",
    response_model=DocAPIResponseOK[List[base_objects.JobListItem]],
    tags=["User"],
    openapi_extra={"x-order": 102},
    description="Retrieve all jobs associated with the authenticated API key. Logs and engine settings are omitted "
                "by default; set include_logs=true and/or include_engine_settings=true to include them, "
                "subject to role and masking rules. Owner and worker labels are returned only to admins and managers. "
                "Individual job detail responses retain logs and engine settings. "
                "Filters combine before pagination. owner_label is admin/manager only; other roles always see their own jobs. "
                "Missing timestamps sort last, with job UUID breaking ties. Omit limit for all matching jobs. "
                "X-Total-Count is the filtered total; X-Has-More indicates further results.",
    responses=make_responses(GET_JOBS_RESPONSES))
async def get_jobs(
        request: Request,
        owner_label: Optional[str] = Query(None, description="Admin/manager only: filter by exact owner API key label."),
        worker_label: Optional[str] = Query(None, description="Filter by exact assigned worker API key label."),
        limit: Optional[int] = Query(None, ge=1, description="Maximum returned jobs; omitted means unrestricted."),
        offset: int = Query(0, ge=0, description="Number of matching jobs to skip."),
        sort_by: base_objects.JobSort = 'created_date',
        sort_order: base_objects.SortOrder = 'desc',
        state: Optional[list[base_objects.ProcessingState]] = Query(None, description="Filter by one or more states; repeat state for multiple values."),
        result_available: Optional[bool] = None,
        include_logs: bool = Query(False, description="Include processing and final logs, subject to role and masking rules."),
        include_engine_settings: bool = Query(False, description="Include engine settings, subject to existing masking rules."),
        engine_name: Optional[str] = None,
        engine_version: Optional[str] = None,
        from_created_date: Optional[base_objects.UTCDateTime] = None,
        from_started_date: Optional[base_objects.UTCDateTime] = None,
        from_last_change: Optional[base_objects.UTCDateTime] = None,
        from_finished_date: Optional[base_objects.UTCDateTime] = None,
        key: model.Key = Depends(require_api_key(base_objects.KeyRole.READONLY, base_objects.KeyRole.USER)),
        db: AsyncSession = Depends(get_async_session)):

    management = key.role in {base_objects.KeyRole.ADMIN, base_objects.KeyRole.MANAGER}
    if owner_label is not None and not management:
        raise DocAPIClientErrorException(
            status=status.HTTP_403_FORBIDDEN,
            code=AppCode.API_KEY_FORBIDDEN_FOR_JOB,
            detail="Only admins and managers may filter by owner_label.",
        )
    db_jobs_with_engines, total, code = await general_cruds.get_jobs_with_engines(
        db=db, key_id=None if management else key.id,
        owner_label=owner_label, worker_label=worker_label,
        limit=limit, offset=offset, result_available=result_available,
        sort_by=sort_by, sort_order=sort_order,
        include_logs=include_logs, include_engine_settings=include_engine_settings,
        state=state, engine_name=engine_name, engine_version=engine_version,
        from_created_date=from_created_date, from_started_date=from_started_date,
        from_last_change=from_last_change, from_finished_date=from_finished_date,
    )

    if code != AppCode.JOBS_RETRIEVED:
        raise RouteInvariantError(code=code, request=request)

    excluded_fields = set()
    if not include_logs:
        excluded_fields.update(base_objects.JOB_LOG_FIELDS)
    if not include_engine_settings:
        excluded_fields.add('engine_settings')
    if key.role not in {base_objects.KeyRole.ADMIN, base_objects.KeyRole.MANAGER}:
        excluded_fields.update({"owner_label", "worker_label"})
    data = []
    for db_job, engine_name, engine_version, owner_label, worker_label in db_jobs_with_engines:
        # Avoid accessing deferred log columns when logs were not requested.
        source = db_job if include_logs else {
            name: getattr(db_job, name) for name in base_objects.JobProper.model_fields
            if name not in base_objects.JOB_LOG_FIELDS and hasattr(model.Job, name)
        }
        job = base_objects.JobProper.model_validate(
            source, context={"all_attempt_logs": key.role in {base_objects.KeyRole.ADMIN, base_objects.KeyRole.MANAGER}}).model_dump()
        mask_job_logs(job, key)
        job["result_available"] = (db_job.state == base_objects.ProcessingState.DONE
                                   and db_job.results_deleted_at is None)
        if key.role not in {base_objects.KeyRole.ADMIN, base_objects.KeyRole.MANAGER}:
            job.pop("artifacts_deleted_at", None)
        if key.role not in {base_objects.KeyRole.ADMIN, base_objects.KeyRole.MANAGER, base_objects.KeyRole.WORKER}:
            job.pop("log", None)
            job.pop("final_log", None)
        data.append(base_objects.JobListItem(**job,
                                  owner_label=owner_label,
                                  worker_label=worker_label,
                                  engine_name=engine_name,
                                  engine_version=engine_version,
                                  engine_settings=displayed_engine_settings(db_job, key) if include_engine_settings else None))

    response = validate_ok_response(DocAPIResponseOK[List[base_objects.JobListItem]](
        status=status.HTTP_200_OK,
        code=AppCode.JOBS_RETRIEVED,
        detail=GET_JOBS_RESPONSES[AppCode.JOBS_RETRIEVED]["detail"],
        data=data
    ), exclude_none=key.role in {base_objects.KeyRole.USER, base_objects.KeyRole.READONLY},
        exclude={"data": {"__all__": excluded_fields}} if excluded_fields else None)
    response.headers['X-Total-Count'] = str(total)
    response.headers['X-Has-More'] = str(offset + len(data) < total).lower()
    return response


PUT_IMAGE_RESPONSES = {
    AppCode.FILE_SAVE_IN_PROGRESS: GENERAL_RESPONSES[AppCode.FILE_SAVE_IN_PROGRESS],
    AppCode.IMAGE_UPLOADED: {
        "status": fastapi.status.HTTP_201_CREATED,
        "description": "IMAGE file uploaded successfully.",
        "model": DocAPIResponseOK,
        "detail": "IMAGE file uploaded successfully.",
    },
    AppCode.IMAGE_REUPLOADED: {
        "status": fastapi.status.HTTP_200_OK,
        "description": "IMAGE file re-uploaded successfully.",
        "model": DocAPIResponseOK,
        "detail": "IMAGE file re-uploaded successfully.",
    },
    AppCode.IMAGE_INVALID: {
        "status": fastapi.status.HTTP_415_UNSUPPORTED_MEDIA_TYPE,
        "description": "Invalid IMAGE file.",
        "model": DocAPIResponseClientError,
        "detail": "Failed to decode the IMAGE file, probably not a valid image.",
    },
    AppCode.IMAGE_NOT_FOUND_FOR_JOB: GENERAL_RESPONSES[AppCode.IMAGE_NOT_FOUND_FOR_JOB]
}
@root_router.put(
    "/v1/jobs/{job_id}/images/{image_name}/files/image",
    response_model=DocAPIResponseOK[NoneType],
    summary="Upload IMAGE",
    tags=["User"],
    openapi_extra={"x-order": 105},
    description="Upload an IMAGE file for a specific job and image name.",
    status_code=fastapi.status.HTTP_201_CREATED,
    include_in_schema=config.SHOW_PUT_IMAGE,
    responses=make_responses(PUT_IMAGE_RESPONSES))
@challenge_job_exists
@challenge_user_access_to_new_job
async def put_image(
        request: Request,
        job_id: UUID,
        image_name: str,
        file: UploadFile,
        key: model.Key = Depends(require_api_key(base_objects.KeyRole.USER)),
        db: AsyncSession = Depends(get_async_session)):

    db_image, code = await user_cruds.get_image_by_job_and_name(db=db, job_id=job_id, image_name=image_name)

    if code == AppCode.IMAGE_RETRIEVED:
        batch_path = os.path.join(config.JOBS_DIR, str(job_id))
        await aiofiles_os.makedirs(batch_path, exist_ok=True)
        image_path = os.path.join(batch_path, f'{db_image.id}.jpg')
        async with file_save_transaction(
            db=db, path=image_path, entity=model.Job,
            record_id=job_id, key=key, kind="inputs",
            image_id=db_image.id,
        ) as file_save:
            raw_input = await file.read()
            contents = np.asarray(bytearray(raw_input), dtype="uint8")
            image = cv2.imdecode(contents, cv2.IMREAD_COLOR)
            if image is None:
                raise DocAPIClientErrorException(
                    status=status.HTTP_415_UNSUPPORTED_MEDIA_TYPE,
                    code=AppCode.IMAGE_INVALID,
                    detail=PUT_IMAGE_RESPONSES[AppCode.IMAGE_INVALID]["detail"]
                )

            imagehash = hashlib.md5(raw_input).hexdigest()

            if not cv2.imwrite(file_save.staged, image):
                raise OSError("Could not save uploaded image")

            await file_save.install()
            db_image = file_save.image
            already_uploaded = db_image.image_uploaded
            image_update = base_objects.ImageUpdate(image_uploaded=True, imagehash=imagehash)
            update_code = await general_cruds.update_image(db=file_save.db, image_id=db_image.id, image_update=image_update)
            if update_code != AppCode.IMAGE_UPDATED:
                raise RouteInvariantError(code=update_code, request=request)

            response_code = AppCode.IMAGE_REUPLOADED if already_uploaded else AppCode.IMAGE_UPLOADED
            return validate_ok_response(DocAPIResponseOK[NoneType](
                status=PUT_IMAGE_RESPONSES[response_code]["status"],
                code=response_code,
                detail=PUT_IMAGE_RESPONSES[response_code]["detail"],
            ))

    elif code == AppCode.IMAGE_NOT_FOUND_FOR_JOB:
        raise DocAPIClientErrorException(
            status=status.HTTP_404_NOT_FOUND,
            code=AppCode.IMAGE_NOT_FOUND_FOR_JOB,
            detail=PUT_IMAGE_RESPONSES[AppCode.IMAGE_NOT_FOUND_FOR_JOB]["detail"]
        )

    raise RouteInvariantError(code=code, request=request)


PUT_ALTO_RESPONSES = {
    AppCode.FILE_SAVE_IN_PROGRESS: GENERAL_RESPONSES[AppCode.FILE_SAVE_IN_PROGRESS],
    AppCode.ALTO_UPLOADED: {
        "status": fastapi.status.HTTP_201_CREATED,
        "description": "ALTO XML file uploaded successfully.",
        "model": DocAPIResponseOK,
        "detail": "ALTO XML file uploaded successfully.",
    },
    AppCode.ALTO_REUPLOADED: {
        "status": fastapi.status.HTTP_200_OK,
        "description": "ALTO XML file re-uploaded successfully.",
        "model": DocAPIResponseOK,
        "detail": "ALTO XML file re-uploaded successfully.",
    },
    AppCode.ALTO_NOT_REQUIRED: {
        "status": fastapi.status.HTTP_409_CONFLICT,
        "description": "ALTO XML file is not required for this job.",
        "model": DocAPIResponseClientError,
        "detail": "ALTO XML file is not required for this job.",
    },
    AppCode.XML_PARSE_ERROR: GENERAL_RESPONSES[AppCode.XML_PARSE_ERROR],
    AppCode.ALTO_SCHEMA_INVALID: {
        "status": fastapi.status.HTTP_422_UNPROCESSABLE_CONTENT,
        "description": "ALTO XML file does not conform to the required schema.",
        "model": DocAPIResponseClientError,
        "detail": "ALTO XML file does not conform to the required schema.",
    },
    AppCode.IMAGE_NOT_FOUND_FOR_JOB: GENERAL_RESPONSES[AppCode.IMAGE_NOT_FOUND_FOR_JOB]
}
@root_router.put(
    "/v1/jobs/{job_id}/images/{image_name}/files/alto",
    summary="Upload ALTO XML",
    response_model=DocAPIResponseOK[NoneType],
    tags=["User"],
    openapi_extra={"x-order": 106},
    description="Upload an ALTO XML file for a specific job and image name.",
    status_code=fastapi.status.HTTP_201_CREATED,
    include_in_schema=config.SHOW_PUT_ALTO,
    responses=make_responses(PUT_ALTO_RESPONSES))
@challenge_job_exists
@challenge_user_access_to_new_job
async def put_alto(
        request: Request,
        job_id: UUID,
        image_name: str,
        file: UploadFile,
        key: model.Key = Depends(require_api_key(base_objects.KeyRole.USER)),
        db: AsyncSession = Depends(get_async_session)):

    db_job, job_code = await general_cruds.get_job(db=db, job_id=job_id)
    db_job = require_job_record(db_job, job_code, request)
    if key.role != base_objects.KeyRole.ADMIN and not db_job.alto_required:
        raise DocAPIClientErrorException(
            status=status.HTTP_409_CONFLICT,
            code=AppCode.ALTO_NOT_REQUIRED,
            detail=PUT_ALTO_RESPONSES[AppCode.ALTO_NOT_REQUIRED]["detail"],
        )

    db_image, code = await user_cruds.get_image_by_job_and_name(db=db, job_id=job_id, image_name=image_name)
    if code == AppCode.IMAGE_RETRIEVED:
        batch_path = os.path.join(config.JOBS_DIR, str(job_id))
        await aiofiles_os.makedirs(batch_path, exist_ok=True)
        alto_path = os.path.join(batch_path, f"{db_image.id}.alto.xml")

        async with file_save_transaction(
            db=db, path=alto_path, entity=model.Job,
            record_id=job_id, key=key, kind="inputs",
            image_id=db_image.id,
        ) as file_save:
            data = await file.read()
            if not is_well_formed_xml(data):
                raise DocAPIClientErrorException(
                    status=status.HTTP_400_BAD_REQUEST,
                    code=AppCode.XML_PARSE_ERROR,
                    detail=PUT_ALTO_RESPONSES[AppCode.XML_PARSE_ERROR]["detail"],
                )
            alto_checks = validate_alto_basic(data)
            for check_type, check_val in alto_checks.items():
                if config.ALTO_VALIDATION[check_type] and not check_val:
                    raise DocAPIClientErrorException(
                        status=status.HTTP_422_UNPROCESSABLE_CONTENT,
                        code=AppCode.ALTO_SCHEMA_INVALID,
                        detail=PUT_ALTO_RESPONSES[AppCode.ALTO_SCHEMA_INVALID]["detail"],
                    )

            with open(file_save.staged, "wb") as f:
                f.write(data)

            await file_save.install()
            db_image = file_save.image
            already_uploaded = db_image.alto_uploaded
            if not already_uploaded:
                image_update = base_objects.ImageUpdate(alto_uploaded=True)
                update_code = await general_cruds.update_image(db=file_save.db, image_id=db_image.id, image_update=image_update)
                if update_code != AppCode.IMAGE_UPDATED:
                    raise RouteInvariantError(code=update_code, request=request)

            response_code = AppCode.ALTO_REUPLOADED if already_uploaded else AppCode.ALTO_UPLOADED
            return validate_ok_response(DocAPIResponseOK[NoneType](
                status=PUT_ALTO_RESPONSES[response_code]["status"],
                code=response_code,
                detail=PUT_ALTO_RESPONSES[response_code]["detail"],
            ))

    elif code == AppCode.IMAGE_NOT_FOUND_FOR_JOB:
        raise DocAPIClientErrorException(
            status=status.HTTP_404_NOT_FOUND,
            code=AppCode.IMAGE_NOT_FOUND_FOR_JOB,
            detail=PUT_IMAGE_RESPONSES[AppCode.IMAGE_NOT_FOUND_FOR_JOB]["detail"]
        )

    raise RouteInvariantError(code=code, request=request)


# this should mirror the ALTO route above
PUT_PAGE_RESPONSES = {
    AppCode.FILE_SAVE_IN_PROGRESS: GENERAL_RESPONSES[AppCode.FILE_SAVE_IN_PROGRESS],
    AppCode.PAGE_UPLOADED: {
        "status": fastapi.status.HTTP_201_CREATED,
        "description": "PAGE XML file uploaded successfully.",
        "model": DocAPIResponseOK,
        "detail": "PAGE XML file uploaded successfully.",
    },
    AppCode.PAGE_REUPLOADED: {
        "status": fastapi.status.HTTP_200_OK,
        "description": "PAGE XML file re-uploaded successfully.",
        "model": DocAPIResponseOK,
        "detail": "PAGE XML file re-uploaded successfully.",
    },
    AppCode.PAGE_NOT_REQUIRED: {
        "status": fastapi.status.HTTP_409_CONFLICT,
        "description": "PAGE XML file is not required for this job.",
        "model": DocAPIResponseClientError,
        "detail": "PAGE XML file is not required for this job.",
    },
    AppCode.XML_PARSE_ERROR: GENERAL_RESPONSES[AppCode.XML_PARSE_ERROR],
    AppCode.PAGE_SCHEMA_INVALID: {
        "status": fastapi.status.HTTP_422_UNPROCESSABLE_CONTENT,
        "description": "PAGE XML file does not conform to the required schema.",
        "model": DocAPIResponseClientError,
        "detail": "PAGE XML file does not conform to the required schema.",
    },
    AppCode.IMAGE_NOT_FOUND_FOR_JOB: GENERAL_RESPONSES[AppCode.IMAGE_NOT_FOUND_FOR_JOB]
}
@root_router.put(
    "/v1/jobs/{job_id}/images/{image_name}/files/page",
    summary="Upload PAGE XML",
    response_model=DocAPIResponseOK[NoneType],
    tags=["User"],
    openapi_extra={"x-order": 107},
    description="Upload an PAGE XML file for a specific job and image name.",
    status_code=fastapi.status.HTTP_201_CREATED,
    include_in_schema=config.SHOW_PUT_PAGE,
    responses=make_responses(PUT_PAGE_RESPONSES))
@challenge_job_exists
@challenge_user_access_to_new_job
async def put_page(
        request: Request,
        job_id: UUID,
        image_name: str,
        file: UploadFile,
        key: model.Key = Depends(require_api_key(base_objects.KeyRole.USER)),
        db: AsyncSession = Depends(get_async_session)):

    db_job, job_code = await general_cruds.get_job(db=db, job_id=job_id)
    db_job = require_job_record(db_job, job_code, request)
    if key.role != base_objects.KeyRole.ADMIN and not db_job.page_required:
        raise DocAPIClientErrorException(
            status=status.HTTP_409_CONFLICT,
            code=AppCode.PAGE_NOT_REQUIRED,
            detail=PUT_PAGE_RESPONSES[AppCode.PAGE_NOT_REQUIRED]["detail"],
        )

    db_image, code = await user_cruds.get_image_by_job_and_name(db=db, job_id=job_id, image_name=image_name)
    if code == AppCode.IMAGE_RETRIEVED:
        batch_path = os.path.join(config.JOBS_DIR, str(job_id))
        await aiofiles_os.makedirs(batch_path, exist_ok=True)
        page_path = os.path.join(batch_path, f"{db_image.id}.page.xml")

        async with file_save_transaction(
            db=db, path=page_path, entity=model.Job,
            record_id=job_id, key=key, kind="inputs",
            image_id=db_image.id,
        ) as file_save:
            data = await file.read()
            if not is_well_formed_xml(data):
                raise DocAPIClientErrorException(
                    status=status.HTTP_400_BAD_REQUEST,
                    code=AppCode.XML_PARSE_ERROR,
                    detail=PUT_PAGE_RESPONSES[AppCode.XML_PARSE_ERROR]["detail"],
                )
            page_checks = validate_page_basic(data)
            for check_type, check_val in page_checks.items():
                if config.PAGE_VALIDATION[check_type] and not check_val:
                    raise DocAPIClientErrorException(
                        status=status.HTTP_422_UNPROCESSABLE_CONTENT,
                        code=AppCode.PAGE_SCHEMA_INVALID,
                        detail=PUT_PAGE_RESPONSES[AppCode.PAGE_SCHEMA_INVALID]["detail"],
                    )

            with open(file_save.staged, "wb") as f:
                f.write(data)

            await file_save.install()
            db_image = file_save.image
            already_uploaded = db_image.page_uploaded
            if not already_uploaded:
                image_update = base_objects.ImageUpdate(page_uploaded=True)
                update_code = await general_cruds.update_image(db=file_save.db, image_id=db_image.id, image_update=image_update)
                if update_code != AppCode.IMAGE_UPDATED:
                    raise RouteInvariantError(code=update_code, request=request)

            response_code = AppCode.PAGE_REUPLOADED if already_uploaded else AppCode.PAGE_UPLOADED
            return validate_ok_response(DocAPIResponseOK[NoneType](
                status=PUT_PAGE_RESPONSES[response_code]["status"],
                code=response_code,
                detail=PUT_PAGE_RESPONSES[response_code]["detail"],
            ))

    elif code == AppCode.IMAGE_NOT_FOUND_FOR_JOB:
        raise DocAPIClientErrorException(
            status=status.HTTP_404_NOT_FOUND,
            code=AppCode.IMAGE_NOT_FOUND_FOR_JOB,
            detail=PUT_IMAGE_RESPONSES[AppCode.IMAGE_NOT_FOUND_FOR_JOB]["detail"]
        )

    raise RouteInvariantError(code=code, request=request)


JSONValue = Union[dict, list, str, int, float, bool, None]

PUT_META_JSON_RESPONSES = {
    AppCode.FILE_SAVE_IN_PROGRESS: GENERAL_RESPONSES[AppCode.FILE_SAVE_IN_PROGRESS],
    AppCode.META_JSON_UPLOADED: {
        "status": fastapi.status.HTTP_201_CREATED,
        "description": "Meta JSON file uploaded successfully.",
        "model": DocAPIResponseOK,
        "detail": "Meta JSON file uploaded successfully.",
    },
    AppCode.META_JSON_REUPLOADED: {
        "status": fastapi.status.HTTP_200_OK,
        "description": "Meta JSON file re-uploaded successfully.",
        "model": DocAPIResponseOK,
        "detail": "Meta JSON file re-uploaded successfully.",
    },
    AppCode.META_JSON_NOT_REQUIRED: {
        "status": fastapi.status.HTTP_409_CONFLICT,
        "description": "Meta JSON file is not required for this job.",
        "model": DocAPIResponseClientError,
        "detail": "Meta JSON file is not required for this job.",
    }
}
@root_router.put(
    "/v1/jobs/{job_id}/files/metadata",
    response_model=DocAPIResponseOK[NoneType],
    summary=config.META_JSON_SUMMARY,
    tags=["User"],
    openapi_extra={"x-order": 108},
    description=config.META_JSON_DESCRIPTION,
    status_code=fastapi.status.HTTP_201_CREATED,
    include_in_schema=config.SHOW_PUT_METADATA,
    responses=make_responses(PUT_META_JSON_RESPONSES)
)
@challenge_job_exists
@challenge_user_access_to_new_job
async def put_meta_json(
        request: Request,
        job_id: UUID,
        meta_json: Annotated[JSONValue, Body(..., openapi_examples=config.META_JSON_EXAMPLES)],
        key: model.Key = Depends(require_api_key(base_objects.KeyRole.USER)),
        db: AsyncSession = Depends(get_async_session)):

    check_json_content_type(request)
    db_job, job_code = await general_cruds.get_job(db=db, job_id=job_id)
    db_job = require_job_record(db_job, job_code, request)

    if key.role != base_objects.KeyRole.ADMIN and not db_job.meta_json_required:
        raise DocAPIClientErrorException(
            status=status.HTTP_409_CONFLICT,
            code=AppCode.META_JSON_NOT_REQUIRED,
            detail=PUT_META_JSON_RESPONSES[AppCode.META_JSON_NOT_REQUIRED]["detail"],
        )

    batch_path = os.path.join(config.JOBS_DIR, str(job_id))
    await aiofiles_os.makedirs(batch_path, exist_ok=True)
    meta_json_path = os.path.join(batch_path, "meta.json")
    # FastAPI has already validated the JSON body; only serialization is needed.
    async with file_save_transaction(
        db=db, path=meta_json_path, entity=model.Job,
        record_id=job_id, key=key, kind="inputs",
    ) as file_save:
        with open(file_save.staged, "w", encoding="utf-8") as f:
            json.dump(meta_json, f, ensure_ascii=False, indent=4)

        await file_save.install()
        db_job = file_save.record
        already_uploaded = db_job.meta_json_uploaded
        if not already_uploaded:
            update_job = base_objects.JobUpdate(meta_json_uploaded=True)
            update_code = await general_cruds.update_job(db=file_save.db, job_id=job_id, job_update=update_job)
            if update_code != AppCode.JOB_UPDATED:
                raise RouteInvariantError(code=update_code, request=request)

        response_code = AppCode.META_JSON_REUPLOADED if already_uploaded else AppCode.META_JSON_UPLOADED
        return validate_ok_response(DocAPIResponseOK[NoneType](
            status=PUT_META_JSON_RESPONSES[response_code]["status"],
            code=response_code,
            detail=PUT_META_JSON_RESPONSES[response_code]["detail"],
        ))


GET_RESULT_RESPONSES = {
    AppCode.JOB_RESULT_RETRIEVED: {
        "status": fastapi.status.HTTP_200_OK,
        "description": "Job result retrieved successfully.",
        "content_type": "application/zip",
        "example_value": config.RESULT_EXAMPLE
    },
    AppCode.JOB_RESULT_NOT_READY: {
        "status": fastapi.status.HTTP_425_TOO_EARLY,
        "description": f"Job result is not ready yet. Job is in one of the following `state: "
                       f"{base_objects.ProcessingState.NEW}|"
                       f"{base_objects.ProcessingState.QUEUED}|"
                       f"{base_objects.ProcessingState.PROCESSING}|"
                       f"{base_objects.ProcessingState.ERROR}`.",
        "model": DocAPIResponseClientError,
        "detail": "Job result is not ready yet.",
        "details": {"state": "processing"}
    },
    AppCode.JOB_CANCELLED: {
        "status": fastapi.status.HTTP_409_CONFLICT,
        "description": "Job cancelled.",
        "model": DocAPIResponseClientError,
        "detail": "Job cancelled and result is not available.",
    },
    AppCode.JOB_FAILED: {
        "status": fastapi.status.HTTP_409_CONFLICT,
        "description": "Job failed.",
        "model": DocAPIResponseClientError,
        "detail": "Job failed and result is not available.",
    },
    AppCode.JOB_RESULT_GONE: {
        "status": fastapi.status.HTTP_410_GONE,
        "description": "Job result is no longer available.",
        "model": DocAPIResponseClientError,
        "detail": "Job result is no longer available.",
    }
}
@root_router.get(
    "/v1/jobs/{job_id}/result",
    summary=config.RESULT_SUMMARY,
    response_class=FileResponse,
    tags=["User"],
    openapi_extra={"x-order": 108},
    description=config.RESULT_DESCRIPTION,
    responses=make_responses(GET_RESULT_RESPONSES))
@challenge_job_exists
@challenge_user_access_to_job
async def get_result(
        route_request: fastapi.Request,
        job_id: UUID,
        key: model.Key = Depends(require_api_key(base_objects.KeyRole.READONLY, base_objects.KeyRole.USER)),
        db: AsyncSession = Depends(get_async_session)):

    db_job, code = await general_cruds.get_job(db=db, job_id=job_id)
    db_job = require_job_record(db_job, code, route_request)

    if key.role != base_objects.KeyRole.ADMIN and db_job.state == base_objects.ProcessingState.CANCELLED:
        raise DocAPIClientErrorException(
            status=status.HTTP_409_CONFLICT,
            code=AppCode.JOB_CANCELLED,
            detail=GET_RESULT_RESPONSES[AppCode.JOB_CANCELLED]["detail"]
        )

    if key.role != base_objects.KeyRole.ADMIN and db_job.state == base_objects.ProcessingState.FAILED:
        raise DocAPIClientErrorException(
            status=status.HTTP_409_CONFLICT,
            code=AppCode.JOB_FAILED,
            detail=GET_RESULT_RESPONSES[AppCode.JOB_FAILED]["detail"]
        )

    if key.role != base_objects.KeyRole.ADMIN and db_job.state in {base_objects.ProcessingState.NEW,
                        base_objects.ProcessingState.QUEUED,
                        base_objects.ProcessingState.PROCESSING,
                        base_objects.ProcessingState.ERROR}:
        raise DocAPIClientErrorException(
            status=status.HTTP_425_TOO_EARLY,
            code=AppCode.JOB_RESULT_NOT_READY,
            detail=GET_RESULT_RESPONSES[AppCode.JOB_RESULT_NOT_READY]["detail"],
            details={"state": db_job.state.value}
        )

    if key.role == base_objects.KeyRole.ADMIN or db_job.state == base_objects.ProcessingState.DONE:
        result_file_path = os.path.join(config.RESULTS_DIR, f"{job_id}.zip")
        if not os.path.exists(result_file_path):
             raise DocAPIClientErrorException(
                status=status.HTTP_410_GONE,
                code=AppCode.JOB_RESULT_GONE,
                detail=GET_RESULT_RESPONSES[AppCode.JOB_RESULT_GONE]["detail"]
            )

        return FileResponse(
            result_file_path,
            media_type="application/zip",
            filename=f"{job_id}.zip",
        )

    raise RouteInvariantError(code=code, request=route_request)




