"""Integration tests for the REST server."""

import asyncio
import logging
import os
import pprint
import random
import re
import time
from collections.abc import Callable
from typing import Any, cast
from unittest import mock

import humanfriendly  # type: ignore[import-untyped]
import pytest
import requests
from pymongo import AsyncMongoClient
from rest_tools.client import RestClient
from rest_tools.openapi_tools import request_and_validate
from wipac_dev_tools.container_registry_tools import ImageNotFoundException

import skydriver.images  # export
from skydriver.__main__ import setup_ewms_client
from skydriver.config import OPENAPI_SPEC

NOT_YET_SENT_WORKFLOW_REQUEST_TO_EWMS = "not-yet-requested"

LOGGER = logging.getLogger(__name__)

skydriver.config.config_logging()

sdict = dict[str, Any]

########################################################################################
# CONSTANTS
########################################################################################

RE_SCANID = re.compile(r"[0-9a-f]{11}x[0-9a-f]{20}")  # see make_scan_id()
RE_UUID4HEX = re.compile(r"[0-9a-f]{12}4[0-9a-f]{3}[89ab][0-9a-f]{15}")  # normal uuid4

_EWMS_URL_V_PREFIX = "v1"

IS_REAL_EVENT = True  # for simplicity, hardcode for all requests

CLUSTER_ID_PLACEHOLDER = "CLUSTER_ID_PLACEHOLDER"

CLASSIFIERS = {
    "foo": 1,
    "bar bat": True,
    "baz": "y" * skydriver.rest_handlers.MAX_CLASSIFIERS_LEN,  # type: ignore[attr-defined]
    "z" * skydriver.rest_handlers.MAX_CLASSIFIERS_LEN: 3.1415,  # type: ignore[attr-defined]
}
POST_SCAN_BODY = {
    "reco_algo": "anything",
    "event_i3live_json": {"a": 22},
    "nsides": {1: 2, 3: 4},
    "real_or_simulated_event": "real",
    "docker_tag": "latest",
    "classifiers": CLASSIFIERS,
    "max_pixel_reco_time": 60,
    "debug_mode": "client-logs",
    "scanner_server_env": {"MY_ENV_VAR": True},
}
REQUIRED_FIELDS = [
    "reco_algo",
    "event_i3live_json",
    "nsides",
    "real_or_simulated_event",
    "docker_tag",
    "max_pixel_reco_time",
    "cluster",
]


########################################################################################
# UTILS
########################################################################################


async def _launch_scan(
    rc: RestClient,
    mongo_client: AsyncMongoClient,
    post_scan_body: dict,
    docker_tag_expected: str,
) -> dict:
    # launch scan
    launch_time = time.time()
    print(f"now: {launch_time}")
    post_resp = await request_and_validate(
        rc,
        OPENAPI_SPEC,
        "POST",
        "/scan",
        {**post_scan_body, "manifest_projection": ["*"]},
    )
    pprint.pprint(post_resp)

    scanner_server_args = (
        f"python -m skymap_scanner.server "
        f"--reco-algo {post_scan_body['reco_algo']} "
        f"--cache-dir /common-space "
        f"--client-startup-json /common-space/startup.json "
        f"--nsides {' '.join(f'{k}:{v}' for k, v in post_scan_body['nsides'].items())} "
        f"--{post_scan_body['real_or_simulated_event']}-event "
        f"--predictive-scanning-threshold 1.0 "  # the default
    )

    assert post_resp == {
        "scan_id": post_resp["scan_id"],  # see below
        "is_deleted": False,
        "timestamp": post_resp["timestamp"],  # see below
        "event_i3live_json_dict__hash": None,  # field has been deprecated, always 'None'
        "event_i3live_json_dict": "use 'i3_event_id'",  # field has been deprecated
        "i3_event_id": post_resp["i3_event_id"],  # see below
        "event_metadata": None,
        "scan_metadata": None,
        "progress": None,
        "scanner_server_args": post_resp["scanner_server_args"],  # see below
        "ewms_task": "use 'ewms_workflow_id'",
        "ewms_workflow_id": NOT_YET_SENT_WORKFLOW_REQUEST_TO_EWMS,
        "ewms_address": None,
        "classifiers": post_scan_body["classifiers"],
        "last_updated": post_resp["last_updated"],  # see below
        "priority": 0,
        "replaced_by_scan_id": None,
        # TODO: check more fields in future (hint: ctrl+F this comment)
    }
    assert RE_SCANID.fullmatch(post_resp["scan_id"])
    assert RE_UUID4HEX.fullmatch(post_resp["i3_event_id"])
    # check timestamps
    post_launch_ts = time.time()
    print(f"now: {post_launch_ts}")
    assert (
        launch_time
        < post_resp["timestamp"]
        < post_resp["last_updated"]
        < post_launch_ts
    ), (  # have pytest print out each timestamp
        f"{launch_time=} < {post_resp['timestamp']=} < {post_resp['last_updated']=} < {post_launch_ts=}"
    )

    # check database
    await _assert_db_scanrequests_coll(
        mongo_client,
        post_scan_body,
        post_resp,
        docker_tag_expected,
    )
    await _assert_db_skyscank8sjobs_coll(
        mongo_client,
        post_scan_body,
        post_resp,
        scanner_server_args,
        docker_tag_expected,
    )

    return post_resp  # type: ignore[no-any-return]


async def _assert_db_scanrequests_coll(
    mongo_client: AsyncMongoClient,
    post_scan_body: dict,
    post_resp: dict,
    docker_tag_expected: str,
) -> None:
    """Query the ScanRequests coll."""
    doc_sr = await mongo_client["SkyDriver_DB"]["ScanRequests"].find_one(  # type: ignore[index]
        {"scan_id": post_resp["scan_id"]}, {"_id": 0}
    )
    pprint.pprint(doc_sr)
    assert doc_sr == {
        "scan_id": post_resp["scan_id"],
        "rescan_ids": [],
        "docker_tag": docker_tag_expected,
        #
        # skyscan server config
        "scanner_server_memory_bytes": humanfriendly.parse_size("1024M"),
        "reco_algo": post_scan_body["reco_algo"],
        "nsides": {str(k): v for k, v in post_scan_body["nsides"].items()},
        "real_or_simulated_event": post_scan_body["real_or_simulated_event"],
        "predictive_scanning_threshold": 1.0,
        "classifiers": post_scan_body["classifiers"],
        #
        # cluster (condor) config
        "request_clusters": (
            [[k, v] for k, v in post_scan_body["cluster"].items()]
            if isinstance(post_scan_body["cluster"], dict)
            else post_scan_body["cluster"]
        ),
        "worker_memory_bytes": humanfriendly.parse_size("8GB"),
        "worker_disk_bytes": humanfriendly.parse_size("1GB"),
        "max_pixel_reco_time": post_scan_body["max_pixel_reco_time"],
        "priority": 0,
        "debug_mode": [post_scan_body["debug_mode"]],
        #
        # misc
        "i3_event_id": post_resp["i3_event_id"],
        "scanner_server_env_from_user": post_scan_body["scanner_server_env"],
    }


async def _assert_db_skyscank8sjobs_coll(  # noqa: MFL000
    mongo_client: AsyncMongoClient,
    post_scan_body: dict,
    post_resp: dict,
    scanner_server_args: str,
    docker_tag_expected: str,
):
    # query the SkyScanK8sJobs coll
    # -> since the scanner-server metadata is no longer stored in the manifest
    doc_k8s = await mongo_client["SkyDriver_DB"]["SkyScanK8sJobs"].find_one(  # type: ignore[index]
        {"scan_id": post_resp["scan_id"]}, {"_id": 0}
    )
    pprint.pprint(doc_k8s)
    assert doc_k8s == {
        "scan_id": post_resp["scan_id"],
        "k8s_started_ts": None,
        "skyscan_k8s_job_dict": {
            "apiVersion": "batch/v1",
            "kind": "Job",
            "metadata": {
                "annotations": {
                    "argocd.argoproj.io/sync-options": "Prune=false",
                    "argocd.argoproj.io/tracking-id": f"{os.getenv('K8S_APPLICATION_NAME')}:apps/Job:{os.getenv('K8S_NAMESPACE')}/skyscan-{post_resp['scan_id']}",
                },
                "labels": {
                    "app.kubernetes.io/instance": os.getenv("K8S_APPLICATION_NAME"),
                },
                "name": f"skyscan-{post_resp['scan_id']}",
                "namespace": os.getenv("K8S_NAMESPACE"),
            },
            "spec": {
                "activeDeadlineSeconds": 172800,
                "backoffLimit": 0,
                "template": {
                    "metadata": {"labels": {"app": "scanner-instance"}},
                    "spec": {
                        "containers": [
                            {
                                "args": [
                                    *scanner_server_args.split(),
                                    "--reuse-startup-json",
                                ],
                                "command": [],
                                "env": [
                                    {
                                        "name": "SKYSCAN_EWMS_JSON",
                                        "value": "/common-space/ewms.json",
                                    },
                                    {
                                        "name": "SKYSCAN_SKYDRIVER_ADDRESS",
                                        "value": "https://" + os.environ["HERE_URL"],
                                    },
                                    {
                                        "name": "SKYSCAN_SKYDRIVER_SCAN_ID",
                                        "value": post_resp["scan_id"],
                                    },
                                    {
                                        "name": "SKYSCAN_EWMS_PILOT_LOG",
                                        "value": "WARNING",
                                    },
                                    {
                                        "name": "SKYSCAN_MQ_CLIENT_LOG",
                                        "value": "WARNING",
                                    },
                                    {"name": "SKYSCAN_SKYDRIVER_AUTH", "value": ""},
                                ]
                                + [
                                    {"name": k, "value": str(v)}
                                    for k, v in post_scan_body[
                                        "scanner_server_env"
                                    ].items()
                                ],
                                "image": f"icecube/skymap_scanner:{docker_tag_expected}",
                                "name": f"skyscan-server-{post_resp['scan_id']}",
                                "resources": {
                                    "limits": {"cpu": "1.0", "memory": "1024000000"},
                                    "requests": {
                                        "cpu": "0.1",
                                        "ephemeral-storage": "8G",
                                        "memory": "1024000000",
                                    },
                                },
                                "volumeMounts": [
                                    {
                                        "mountPath": "/common-space",
                                        "name": "common-space-volume",
                                    }
                                ],
                            },
                        ],
                        "initContainers": [
                            # NOTE: order matters
                            {
                                "args": [
                                    *scanner_server_args.split(),
                                    "--startup-json-only",
                                ],
                                "command": [],
                                "env": [
                                    {
                                        "name": "SKYSCAN_EWMS_JSON",
                                        "value": "/common-space/ewms.json",
                                    },
                                    {
                                        "name": "SKYSCAN_SKYDRIVER_ADDRESS",
                                        "value": "https://" + os.environ["HERE_URL"],
                                    },
                                    {
                                        "name": "SKYSCAN_SKYDRIVER_SCAN_ID",
                                        "value": post_resp["scan_id"],
                                    },
                                    {
                                        "name": "SKYSCAN_EWMS_PILOT_LOG",
                                        "value": "WARNING",
                                    },
                                    {
                                        "name": "SKYSCAN_MQ_CLIENT_LOG",
                                        "value": "WARNING",
                                    },
                                    {"name": "SKYSCAN_SKYDRIVER_AUTH", "value": ""},
                                ]
                                + [
                                    {"name": k, "value": str(v)}
                                    for k, v in post_scan_body[
                                        "scanner_server_env"
                                    ].items()
                                ],
                                "image": f"icecube/skymap_scanner:{docker_tag_expected}",
                                "name": f"init-startup-json-{post_resp['scan_id']}",
                                "resources": {
                                    "limits": {"cpu": "1.0", "memory": "1024000000"},
                                    "requests": {
                                        "cpu": "0.1",
                                        "ephemeral-storage": "8G",
                                        "memory": "1024000000",
                                    },
                                },
                                "volumeMounts": [
                                    {
                                        "mountPath": "/common-space",
                                        "name": "common-space-volume",
                                    }
                                ],
                            },
                            {
                                "args": ["/common-space/startup.json"],
                                "command": ["python", "-m", "s3_sidecar"],
                                "env": [
                                    {
                                        "name": "K8S_SCANNER_SIDECAR_S3_LIFETIME_SECONDS",
                                        "value": str(900),
                                    },
                                    {"name": "S3_URL", "value": os.environ["S3_URL"]},
                                    {
                                        "name": "S3_ACCESS_KEY_ID",
                                        "valueFrom": {
                                            "secretKeyRef": {
                                                "key": os.environ[
                                                    "S3_ACCESS_KEY_ID__K8S_SECRET_KEY"
                                                ],
                                                "name": os.environ["K8S_SECRET_NAME"],
                                            }
                                        },
                                    },
                                    {
                                        "name": "S3_SECRET_KEY",
                                        "valueFrom": {
                                            "secretKeyRef": {
                                                "key": os.environ[
                                                    "S3_SECRET_KEY__K8S_SECRET_KEY"
                                                ],
                                                "name": os.environ["K8S_SECRET_NAME"],
                                            }
                                        },
                                    },
                                    {"name": "S3_EXPIRES_IN", "value": str(604800)},
                                    {
                                        "name": "S3_BUCKET",
                                        "value": os.environ["S3_BUCKET"],
                                    },
                                    {
                                        "name": "S3_OBJECT_KEY",
                                        "value": f"{post_resp['scan_id']}-s3-object",
                                    },
                                ],
                                "image": os.environ["THIS_IMAGE_WITH_TAG"],
                                "name": f"init-s3-{post_resp['scan_id']}",
                                "resources": {
                                    "limits": {"cpu": "0.1", "memory": "100M"},
                                    "requests": {
                                        "cpu": "0.05",
                                        "ephemeral-storage": "1M",
                                        "memory": "10M",
                                    },
                                },
                                "volumeMounts": [
                                    {
                                        "mountPath": "/common-space",
                                        "name": "common-space-volume",
                                    }
                                ],
                            },
                            {
                                "args": [
                                    post_resp["scan_id"],
                                    "--json-out",
                                    "/common-space/ewms.json",
                                ],
                                "command": ["python", "-m", "ewms_init_container"],
                                "env": [
                                    {
                                        "name": "SKYSCAN_SKYDRIVER_ADDRESS",
                                        "value": "https://" + os.environ["HERE_URL"],
                                    },
                                    {"name": "SKYSCAN_SKYDRIVER_AUTH", "value": ""},
                                    {
                                        "name": "EWMS_ADDRESS",
                                        "value": os.environ["EWMS_ADDRESS"],
                                    },
                                    {
                                        "name": "EWMS_TOKEN_URL",
                                        "value": os.environ["EWMS_TOKEN_URL"],
                                    },
                                    {
                                        "name": "EWMS_CLIENT_ID",
                                        "value": os.environ["EWMS_CLIENT_ID"],
                                    },
                                    {
                                        "name": "EWMS_CLIENT_SECRET",
                                        "value": os.environ["EWMS_CLIENT_SECRET"],
                                    },
                                    {
                                        "name": "EWMS_CLUSTERS",
                                        "value": " ".join(
                                            [
                                                str(k)
                                                for k in post_scan_body[
                                                    "cluster"
                                                ]
                                            ]
                                            if isinstance(
                                                post_scan_body["cluster"], dict
                                            )
                                            else [
                                                str(c[0])
                                                for c in post_scan_body["cluster"]
                                            ]
                                        ),
                                    },
                                    {"name": "EWMS_N_WORKERS", "value": "1"},
                                    {
                                        "name": "EWMS_TASK_IMAGE",
                                        "value": f"{os.environ['CVMFS_SKYSCAN_SINGULARITY_IMAGES_DIR']}/skymap_scanner:{docker_tag_expected}",
                                    },
                                    {
                                        "name": "EWMS_PILOT_TASK_TIMEOUT",
                                        "value": str(
                                            post_scan_body["max_pixel_reco_time"]
                                        ),
                                    },
                                    {
                                        "name": "EWMS_PILOT_QUARANTINE_TIME",
                                        "value": str(
                                            post_scan_body["max_pixel_reco_time"]
                                        ),
                                    },
                                    {
                                        "name": "EWMS_PILOT_DUMP_TASK_OUTPUT",
                                        "value": str(
                                            bool(
                                                "client-logs"
                                                in post_scan_body["debug_mode"]
                                            )
                                        ),
                                    },
                                    {
                                        "name": "EWMS_WORKER_MAX_WORKER_RUNTIME",
                                        "value": str(24 * 60 * 60),
                                    },
                                    {"name": "EWMS_WORKER_PRIORITY", "value": "0"},
                                    {
                                        "name": "EWMS_WORKER_DISK_BYTES",
                                        "value": "1000000000",
                                    },
                                    {
                                        "name": "EWMS_WORKER_MEMORY_BYTES",
                                        "value": "8000000000",
                                    },
                                    {"name": "S3_URL", "value": os.environ["S3_URL"]},
                                    {
                                        "name": "S3_ACCESS_KEY_ID",
                                        "valueFrom": {
                                            "secretKeyRef": {
                                                "key": os.environ[
                                                    "S3_ACCESS_KEY_ID__K8S_SECRET_KEY"
                                                ],
                                                "name": os.environ["K8S_SECRET_NAME"],
                                            }
                                        },
                                    },
                                    {
                                        "name": "S3_SECRET_KEY",
                                        "valueFrom": {
                                            "secretKeyRef": {
                                                "key": os.environ[
                                                    "S3_SECRET_KEY__K8S_SECRET_KEY"
                                                ],
                                                "name": os.environ["K8S_SECRET_NAME"],
                                            }
                                        },
                                    },
                                    {"name": "S3_EXPIRES_IN", "value": str(604800)},
                                    {
                                        "name": "S3_BUCKET",
                                        "value": os.environ["S3_BUCKET"],
                                    },
                                    {
                                        "name": "S3_OBJECT_KEY",
                                        "value": f"{post_resp['scan_id']}-s3-object",
                                    },
                                ],
                                "image": os.environ["THIS_IMAGE_WITH_TAG"],
                                "name": f"init-ewms-{post_resp['scan_id']}",
                                "resources": {
                                    "limits": {"cpu": "0.1", "memory": "100M"},
                                    "requests": {
                                        "cpu": "0.05",
                                        "ephemeral-storage": "1M",
                                        "memory": "10M",
                                    },
                                },
                                "volumeMounts": [
                                    {
                                        "mountPath": "/common-space",
                                        "name": "common-space-volume",
                                    }
                                ],
                            }
                        ],
                        "restartPolicy": "Never",
                        "serviceAccountName": None,
                        "volumes": [{"emptyDir": {}, "name": "common-space-volume"}],
                    },
                },
                "ttlSecondsAfterFinished": 600,
            },
        },
    }


async def _do_patch(
    rc: RestClient,
    scan_id: str,
    manifest: sdict,
    progress: sdict | None = None,
    event_metadata: sdict | None = None,
    scan_metadata: sdict | None = None,
) -> sdict:
    # do PATCH @ /scan/{scan_id}/manifest, assert response
    body = {}
    if progress:
        body["progress"] = progress
    if event_metadata:
        body["event_metadata"] = event_metadata
    if scan_metadata:
        body["scan_metadata"] = scan_metadata
    assert body

    now = time.time()

    resp = await request_and_validate(
        rc, OPENAPI_SPEC, "PATCH", f"/scan/{scan_id}/manifest", body
    )
    assert resp == {
        "scan_id": scan_id,
        "is_deleted": False,
        "timestamp": resp["timestamp"],  # see below
        "i3_event_id": manifest["i3_event_id"],  # should not change
        "event_i3live_json_dict": manifest["event_i3live_json_dict"],  # should not change
        "event_i3live_json_dict__hash": manifest[
            "event_i3live_json_dict__hash"
        ],  # should not change
        "event_metadata": (
            event_metadata if event_metadata else manifest["event_metadata"]
        ),
        "scan_metadata": (scan_metadata if scan_metadata else manifest["scan_metadata"]),
        "progress": (
            {  # inject the auto-filled args
                **progress,
                "processing_stats": {
                    **progress["processing_stats"],
                    "end": "",
                    "finished": False,
                    "predictions": {},
                },
            }
            if progress
            else manifest["progress"]  # should not change
        ),
        "scanner_server_args": manifest["scanner_server_args"],  # should not change
        "ewms_task": "use 'ewms_workflow_id'",
        "ewms_workflow_id": manifest["ewms_workflow_id"],  # should not change
        "ewms_address": manifest["ewms_address"],  # should not change
        "classifiers": manifest["classifiers"],  # should not change
        "last_updated": resp["last_updated"],  # see below
        "priority": 0,
        "replaced_by_scan_id": None,
        # TODO: check more fields in future (hint: ctrl+F this comment)
    }
    assert 0.0 < resp["timestamp"] < now < resp["last_updated"] < time.time()

    manifest = resp  # keep around
    # query progress
    resp = await request_and_validate(
        rc, OPENAPI_SPEC, "GET", f"/scan/{scan_id}/manifest"
    )
    assert resp == manifest
    return manifest  # type: ignore[no-any-return]


async def _patch_progress_and_scan_metadata(
    rc: RestClient,
    scan_id: str,
    manifest: sdict,
    n: int,
) -> sdict:
    # send progress updates
    for i in range(n):
        progress = {
            "summary": "it's a summary",
            "epilogue": "and that's all folks",
            "tallies": {"edgar": i, "tombo": 2 * i},
            "processing_stats": {
                "start": {"the_beginning": 0.01},
                "runtime": {"from_the_beginning": 13.7 + i},
                "rate": {"hanks/hour": 1.5 / (i + 1)},
                # NOTE: these args below aren't needed but they'll be auto-filled in response
                # end: str = ""
                # finished: bool = False
                # predictions: StrDict = dc.field(default_factory=dict)  # open to requestor)
            },
            "predictive_scanning_threshold": 1.0,
            "last_updated": "now!",
            "start": 123,
            "end": 456,
        }
        # update progress (update `scan_metadata` sometimes--not as important)
        if i % 2:  # odd
            manifest = await _do_patch(
                rc,
                scan_id,
                manifest,
                progress=progress,
            )
        else:  # even
            manifest = await _do_patch(
                rc,
                scan_id,
                manifest,
                progress=progress,
                scan_metadata={"scan_id": scan_id, "foo": "bar"},
            )
    return manifest


async def _server_reply_with_event_metadata(
    rc: RestClient,
    scan_id: str,
    manifest: sdict,
) -> sdict:
    # reply as the scanner server with the newly gathered run+event ids
    event_id = 123
    run_id = 456

    event_metadata = {
        "run_id": run_id,
        "event_id": event_id,
        "event_type": "groovy",
        "mjd": 9876543.21,
        "is_real_event": IS_REAL_EVENT,
    }

    manifest = await _do_patch(rc, scan_id, manifest, event_metadata=event_metadata)

    # query by run+event id
    resp = await request_and_validate(
        rc,
        OPENAPI_SPEC,
        "POST",
        "/scans/find",
        {
            "filter": {
                "event_metadata.run_id": run_id,
                "event_metadata.event_id": event_id,
                "event_metadata.is_real_event": IS_REAL_EVENT,
            }
        },
    )
    assert [m["scan_id"] for m in resp["manifests"]] == [scan_id]
    resp = await request_and_validate(
        rc,
        OPENAPI_SPEC,
        "POST",
        "/scans/find",
        {
            "filter": {
                "event_metadata.run_id": run_id,
                "event_metadata.event_id": event_id,
                "event_metadata.is_real_event": IS_REAL_EVENT,
            },
            "include_deleted": False,
        },
    )
    assert [m["scan_id"] for m in resp["manifests"]] == [scan_id]
    resp = await request_and_validate(
        rc,
        OPENAPI_SPEC,
        "POST",
        "/scans/find",
        {
            "filter": {
                "event_metadata.run_id": run_id,
                "event_metadata.event_id": event_id,
                "event_metadata.is_real_event": IS_REAL_EVENT,
                "is_deleted": False,
            },
        },
    )
    assert [m["scan_id"] for m in resp["manifests"]] == [scan_id]

    return manifest


async def _send_result(
    rc: RestClient,
    scan_id: str,
    manifest: sdict,
    is_final: bool,
) -> sdict:
    # send finished result
    result = {
        "alpha": random.randint(0, 100),
        "beta": -1 * random.randint(0, 100),
    }
    if is_final:
        result["gamma"] = 5
    resp = await request_and_validate(
        rc,
        OPENAPI_SPEC,
        "PUT",
        f"/scan/{scan_id}/result",
        {"skyscan_result": result, "is_final": is_final},
    )
    assert resp == {
        "scan_id": scan_id,
        "skyscan_result": result,
        "is_final": is_final,
    }
    result = resp  # keep around

    # query progress
    resp = await request_and_validate(
        rc, OPENAPI_SPEC, "GET", f"/scan/{scan_id}/manifest"
    )
    assert resp == manifest

    # query result
    resp = await request_and_validate(
        rc, OPENAPI_SPEC, "GET", f"/scan/{scan_id}/result"
    )
    assert resp == result

    # query scan
    resp = await request_and_validate(rc, OPENAPI_SPEC, "GET", f"/scan/{scan_id}")
    assert resp["manifest"] == manifest
    assert resp["result"] == result

    return result


async def _delete_scan(
    rc: RestClient,
    event_metadata: sdict,
    scan_id: str,
    manifest: sdict,
    last_known_result: sdict,
    is_final: bool,
    delete_completed_scan: bool | None,
) -> None:
    # DELETE SCAN
    body = {}
    if delete_completed_scan is not None:
        body["delete_completed_scan"] = delete_completed_scan

    now = time.time()

    resp = await request_and_validate(
        rc, OPENAPI_SPEC, "DELETE", f"/scan/{scan_id}", body
    )
    assert resp == {
        "manifest": {
            **resp["manifest"],
            # only checking these fields:
            "scan_id": scan_id,
            "is_deleted": True,
            "progress": manifest["progress"],
            "last_updated": resp["manifest"]["last_updated"],  # see below
            # TODO: check more fields in future (hint: ctrl+F this comment)
        },
        "result": {
            "scan_id": scan_id,
            "is_final": is_final,
            "skyscan_result": last_known_result["skyscan_result"],
        },
    }
    assert (
        0.0
        < resp["manifest"]["timestamp"]
        < now
        < resp["manifest"]["last_updated"]
        < time.time()
    )
    del_resp = resp  # keep around


    # SCAN: query w/ scan id (fails)
    with pytest.raises(
        requests.exceptions.HTTPError,
        match=re.escape(
            f"404 Client Error: Object not found in 'Manifests' collection for url: {rc.address}/scan/{scan_id}"
        ),
    ):
        await request_and_validate(rc, OPENAPI_SPEC, "GET", f"/scan/{scan_id}")
    # query w/ incl_del
    resp = await request_and_validate(
        rc, OPENAPI_SPEC, "GET", f"/scan/{scan_id}", {"include_deleted": True}
    )
    assert resp == del_resp

    # MANIFEST: query w/ scan id (fails)
    with pytest.raises(
        requests.exceptions.HTTPError,
        match=re.escape(
            f"404 Client Error: Object not found in 'Manifests' collection for url: {rc.address}/scan/{scan_id}/manifest"
        ),
    ):
        await request_and_validate(rc, OPENAPI_SPEC, "GET", f"/scan/{scan_id}/manifest")
    # query w/ incl_del
    resp = await request_and_validate(
        rc, OPENAPI_SPEC, "GET", f"/scan/{scan_id}/manifest", {"include_deleted": True}
    )
    assert resp == del_resp["manifest"]

    # RESULT: query w/ scan id (fails)
    with pytest.raises(
        requests.exceptions.HTTPError,
        match=re.escape(
            f"404 Client Error: Object not found in 'Manifests' collection for url: {rc.address}/scan/{scan_id}/result"
        ),
    ):
        await request_and_validate(rc, OPENAPI_SPEC, "GET", f"/scan/{scan_id}/result")
    # query w/ incl_del
    resp = await request_and_validate(
        rc, OPENAPI_SPEC, "GET", f"/scan/{scan_id}/result", {"include_deleted": True}
    )
    assert resp == del_resp["result"]


    # query by run+event id (none)
    resp = await request_and_validate(
        rc,
        OPENAPI_SPEC,
        "POST",
        "/scans/find",
        {
            "filter": {
                "event_metadata.run_id": event_metadata["run_id"],
                "event_metadata.event_id": event_metadata["event_id"],
                "event_metadata.is_real_event": IS_REAL_EVENT,
            },
        },
    )
    assert not resp["manifests"]  # no matches
    resp = await request_and_validate(
        rc,
        OPENAPI_SPEC,
        "POST",
        "/scans/find",
        {
            "filter": {
                "event_metadata.run_id": event_metadata["run_id"],
                "event_metadata.event_id": event_metadata["event_id"],
                "event_metadata.is_real_event": IS_REAL_EVENT,
            },
            "include_deleted": False,
        },
    )
    assert not resp["manifests"]  # no matches
    resp = await request_and_validate(
        rc,
        OPENAPI_SPEC,
        "POST",
        "/scans/find",
        {
            "filter": {
                "event_metadata.run_id": event_metadata["run_id"],
                "event_metadata.event_id": event_metadata["event_id"],
                "event_metadata.is_real_event": IS_REAL_EVENT,
                "is_deleted": False,
            },
        },
    )
    assert not resp["manifests"]  # no matches

    # query by run+event id w/ incl_del
    resp = await request_and_validate(
        rc,
        OPENAPI_SPEC,
        "POST",
        "/scans/find",
        {
            "filter": {
                "event_metadata.run_id": event_metadata["run_id"],
                "event_metadata.event_id": event_metadata["event_id"],
                "event_metadata.is_real_event": IS_REAL_EVENT,
            },
            "include_deleted": True,
        },
    )
    assert scan_id in [m["scan_id"] for m in resp["manifests"]]
    # ^^^ not testing that this is unique b/c the event could've been re-ran (rescan)
    resp = await request_and_validate(
        rc,
        OPENAPI_SPEC,
        "POST",
        "/scans/find",
        {
            "filter": {
                "event_metadata.run_id": event_metadata["run_id"],
                "event_metadata.event_id": event_metadata["event_id"],
                "event_metadata.is_real_event": IS_REAL_EVENT,
                "is_deleted": True,
            },
        },
    )
    assert scan_id in [m["scan_id"] for m in resp["manifests"]]
    # ^^^ not testing that this is unique b/c the event could've been re-ran (rescan)


async def _is_scan_complete(rc: RestClient, scan_id: str) -> bool:
    resp = await request_and_validate(
        rc, OPENAPI_SPEC, "GET", f"/scan/{scan_id}/status"
    )
    pprint.pprint(resp)
    return resp["scan_complete"]


########################################################################################
# BASIC TESTS
########################################################################################


@pytest.mark.parametrize(
    "docker_tag_input,docker_tag_expected",
    [
        ("latest", os.environ["LATEST_TAG"]),
        ("3.4.0", "3.4.0"),
        ("v4", os.environ["LATEST_TAG"]),
        ("3.1", "3.1.5"),
        ("gcd-handling-improvements-fe8ecee", "gcd-handling-improvements-fe8ecee"),
    ],
)
@pytest.mark.parametrize(
    "clusters",
    [
        {"foobar": 1},
        {"foobar": 1, "a-schedd": 999, "cloud": 4568},
        [
            ["foobar", 1],
            ["a-schedd", 999],
            ["cloud", 5845],
            ["a-schedd", 1234],
            ["cloud", 6548],
        ],
    ],
)
async def test_000(
    clusters: list | dict,
    docker_tag_input: str,
    docker_tag_expected: str,
    server: Callable[[], RestClient],
    known_clusters: dict,
    test_wait_before_teardown: float,
    mongo_client: AsyncMongoClient,
) -> None:
    """Test normal scan creation and retrieval."""
    rc = server()

    manifest = await _launch_scan(
        rc,
        mongo_client,
        {
            **POST_SCAN_BODY,
            "docker_tag": docker_tag_input,
            "cluster": clusters,
        },
        docker_tag_expected,
    )

    await _after_scan_start_logic(
        rc,
        manifest,
        test_wait_before_teardown,
    )


async def _after_scan_start_logic(
    rc: RestClient,
    manifest: sdict,
    test_wait_before_teardown: float,
    do_delete_when_done: bool = True,
):
    scan_id = manifest["scan_id"]

    # follow-up query
    assert (
        await request_and_validate(rc, OPENAPI_SPEC, "GET", f"/scan/{scan_id}/result")
        == {}
    )
    resp = await request_and_validate(rc, OPENAPI_SPEC, "GET", f"/scan/{scan_id}")
    assert resp["manifest"] == manifest
    assert resp["result"] == {}

    # wait scan launcher to request to ewms
    assert int(os.environ["SCAN_BACKLOG_RUNNER_DELAY"])
    await asyncio.sleep(int(os.environ["SCAN_BACKLOG_RUNNER_DELAY"]) * 5)  # extra
    resp = await request_and_validate(rc, OPENAPI_SPEC, "GET", "/scans/backlog")
    assert not any(x["scan_id"] == manifest["scan_id"] for x in resp["entries"])

    # mimic the ewms-init container...
    # -> before
    manifest = await request_and_validate(
        rc, OPENAPI_SPEC, "GET", f"/scan/{scan_id}/manifest"
    )
    assert manifest["ewms_workflow_id"] == NOT_YET_SENT_WORKFLOW_REQUEST_TO_EWMS
    assert manifest["ewms_address"] is None
    assert (
        await request_and_validate(
            rc, OPENAPI_SPEC, "GET", f"/scan/{scan_id}/ewms/workflow-id"
        )
    ) == {
        "workflow_id": NOT_YET_SENT_WORKFLOW_REQUEST_TO_EWMS,
        "requested_ewms_workflow": False,
        "eligible_for_ewms": True,
        "ewms_address": None,
    }
    # -> update workflow_id
    resp = await setup_ewms_client().request(
        "POST", f"/{_EWMS_URL_V_PREFIX}/workflows", {"foo": "bar"}
    )
    workflow_id = resp["workflow"]["workflow_id"]
    await request_and_validate(
        rc,
        OPENAPI_SPEC,
        "POST",
        f"/scan/{scan_id}/ewms/workflow-id",
        {"workflow_id": workflow_id, "ewms_address": "ewms.foo.aq"},
    )
    # -> after
    manifest = await request_and_validate(
        rc, OPENAPI_SPEC, "GET", f"/scan/{scan_id}/manifest"
    )
    assert manifest["ewms_workflow_id"] == workflow_id
    assert manifest["ewms_address"] == "ewms.foo.aq"
    assert (
        await request_and_validate(
            rc, OPENAPI_SPEC, "GET", f"/scan/{scan_id}/ewms/workflow-id"
        )
    ) == {
        "workflow_id": workflow_id,
        "requested_ewms_workflow": True,
        "eligible_for_ewms": True,
        "ewms_address": "ewms.foo.aq",
    }

    #
    # INITIAL UPDATES
    #
    manifest = await _server_reply_with_event_metadata(rc, scan_id, manifest)
    # follow-up query
    assert (
        await request_and_validate(rc, OPENAPI_SPEC, "GET", f"/scan/{scan_id}/result")
        == {}
    )
    resp = await request_and_validate(rc, OPENAPI_SPEC, "GET", f"/scan/{scan_id}")
    assert resp["manifest"] == manifest
    assert resp["result"] == {}

    #
    # ADD PROGRESS
    #
    manifest = await _patch_progress_and_scan_metadata(rc, scan_id, manifest, 10)

    #
    # SEND INTERMEDIATES (these can happen in any order, or even async)
    #
    # FIRST, clients send updates
    result = await _send_result(rc, scan_id, manifest, False)
    manifest = await _patch_progress_and_scan_metadata(rc, scan_id, manifest, 10)
    # THEN, clients send updates
    result = await _send_result(rc, scan_id, manifest, False)
    manifest = await _patch_progress_and_scan_metadata(rc, scan_id, manifest, 10)

    #
    # SEND RESULT(s)
    #
    assert not await _is_scan_complete(rc, manifest["scan_id"])  # workforce is not done
    result = await _send_result(rc, scan_id, manifest, True)
    # wait as long as the server, so it'll mark as complete
    await asyncio.sleep(test_wait_before_teardown + 1)
    manifest = await request_and_validate(
        rc, OPENAPI_SPEC, "GET", f"/scan/{scan_id}/manifest"
    )
    assert await _is_scan_complete(rc, manifest["scan_id"])  # workforce is done

    #
    # DELETE SCAN
    #
    if do_delete_when_done:
        await _delete_scan(
            rc,
            manifest["event_metadata"],
            scan_id,
            manifest,
            result,
            True,
            True,
        )


########################################################################################
# RESCAN TESTS
########################################################################################


def _assert_rescan_response(manifest_alpha: dict, manifest_beta: dict) -> None:
    # compare manifests
    assert manifest_beta["classifiers"] == {
        **manifest_alpha["classifiers"],
        "rescan": True,
        "origin_scan_id": manifest_alpha["scan_id"],
    }
    skip_keys = ["classifiers", "scan_id", "last_updated", "timestamp"]
    assert {k: v for k, v in manifest_beta.items() if k not in skip_keys} == {
        k: v for k, v in manifest_alpha.items() if k not in skip_keys
    }
    for sk in skip_keys:
        assert manifest_beta[sk] != manifest_alpha[sk]


async def test_100__rescan(
    server: Callable[[], RestClient],
    known_clusters: dict,
    test_wait_before_teardown: float,
    mongo_client: AsyncMongoClient,
) -> None:
    """Test rescan request w/o scan replacement."""
    rc = server()

    # OG SCAN
    manifest_alpha = await _launch_scan(
        rc,
        mongo_client,
        {
            **POST_SCAN_BODY,
            "docker_tag": "3.4.0",
            "cluster": {"foobar": 1, "a-schedd": 999, "cloud": 4568},
        },
        "3.4.0",
    )
    await _after_scan_start_logic(
        rc,
        manifest_alpha,
        test_wait_before_teardown,
    )

    # RESCAN
    manifest_beta = await request_and_validate(
        rc,
        OPENAPI_SPEC,
        "POST",
        f"/scan/{manifest_alpha['scan_id']}/actions/rescan",
    )
    _assert_rescan_response(manifest_alpha, manifest_beta)
    # continue on...
    await _after_scan_start_logic(
        rc,
        manifest_beta,
        test_wait_before_teardown,
    )


async def _assert_scan_id_redirects(
    rc: RestClient, manifest_alpha: dict, manifest_beta: dict
) -> None:
    # test redirects
    # only GETS
    paths = [
        "/scan/{scan_id}",
        "/scan/{scan_id}/manifest",
        "/scan/{scan_id}/i3-event",
        "/scan/{scan_id}/result",
        "/scan/{scan_id}/status",
        "/scan/{scan_id}/logs",
        "/scan/{scan_id}/ewms/workflow-id",
        "/scan/{scan_id}/ewms/workforce",
        "/scan/{scan_id}/ewms/taskforces",
    ]
    for p in paths:
        print(p)

        #
        # w/ redirect
        #

        resp_a = await request_and_validate(
            rc, OPENAPI_SPEC, "GET", p.format(scan_id=manifest_alpha["scan_id"])
        )
        resp_b = await request_and_validate(
            rc, OPENAPI_SPEC, "GET", p.format(scan_id=manifest_beta["scan_id"])
        )
        assert resp_a == resp_b  # 100% -- both point to the same scan

        if p == "/scan/{scan_id}/manifest":
            assert manifest_beta["scan_id"] == resp_a["scan_id"] == resp_b["scan_id"]

        #
        # w/ 'no_redirect' arg
        #

        print("now no redirect")

        resp_a2 = await request_and_validate(
            rc,
            OPENAPI_SPEC,
            "GET",
            p.format(scan_id=manifest_alpha["scan_id"]),
            {"no_redirect": True},
        )
        resp_b2 = await request_and_validate(
            rc,
            OPENAPI_SPEC,
            "GET",
            p.format(scan_id=manifest_beta["scan_id"]),
            {"no_redirect": True},
        )

        if p in ["/scan/{scan_id}/i3-event"]:
            # - i3 event will be the same since that comes from the initial request
            assert resp_a2 == resp_b2
            continue
        else:
            assert resp_a2 != resp_b2  # these point to different scans
            assert resp_a != resp_a2  # a not redirected -- points to actual alpha scan
            assert resp_b == resp_b2  # b is same scan -- beta has never been replaced

        if p == "/scan/{scan_id}/manifest":
            assert (
                manifest_beta["scan_id"]
                == resp_a2["replaced_by_scan_id"]
                == resp_b2["scan_id"]
            )


@pytest.mark.parametrize(
    "exc",
    [
        skydriver.images.ImageTooOldException(),
        ImageNotFoundException("3.4.0"),
    ],
)
async def test_105__rescan_unsupported_image(
    exc: Exception,
    server: Callable[[], RestClient],
    mongo_client: AsyncMongoClient,
) -> None:
    """Test that a rescan w/ an unsupported image is rejected w/o side effects."""
    rc = server()

    manifest = await _launch_scan(
        rc,
        mongo_client,
        {
            **POST_SCAN_BODY,
            "docker_tag": "3.4.0",
            "cluster": {"foobar": 1, "a-schedd": 999, "cloud": 4568},
        },
        "3.4.0",
    )
    scan_id = manifest["scan_id"]
    db = mongo_client["SkyDriver_DB"]

    async def _snapshot() -> tuple:
        return (
            await db["Manifests"].find({}, {"_id": 0}).to_list(None),
            await db["ScanRequests"].find({}, {"_id": 0}).to_list(None),
        )

    before = await _snapshot()
    assert len(before[0]) == len(before[1]) == 1

    with (
        mock.patch("skydriver.images.resolve_docker_tag", side_effect=exc),
        pytest.raises(requests.exceptions.HTTPError) as e,
    ):
        await rc.request(
            "POST",
            f"/scan/{scan_id}/actions/rescan",
            {"abort_first": True, "replace_scan": True},
        )
    assert e.value.response is not None
    assert e.value.response.status_code == 422
    assert "cannot rescan" in str(e.value)

    # not aborted, not replaced, and no rescan recorded
    assert await _snapshot() == before


async def test_110__rescan_replacement_redirect(
    server: Callable[[], RestClient],
    known_clusters: dict,
    test_wait_before_teardown: float,
    mongo_client: AsyncMongoClient,
) -> None:
    """Test rescan request w/ scan replacement -- and redirects."""
    rc = server()

    # OG SCAN
    manifest_alpha = await _launch_scan(
        rc,
        mongo_client,
        {
            **POST_SCAN_BODY,
            "docker_tag": "3.4.0",
            "cluster": {"foobar": 1, "a-schedd": 999, "cloud": 4568},
        },
        "3.4.0",
    )
    await _after_scan_start_logic(
        rc,
        manifest_alpha,
        test_wait_before_teardown,
        do_delete_when_done=False,
    )

    # RESCAN
    manifest_beta = await request_and_validate(
        rc,
        OPENAPI_SPEC,
        "POST",
        f"/scan/{manifest_alpha['scan_id']}/actions/rescan",
        {"replace_scan": True},
    )
    _assert_rescan_response(manifest_alpha, manifest_beta)
    # NOTE -- don't continue scan b/c _after_scan_start_logic() assumes event uniqueness
    # await _after_scan_start_logic(
    #     rc,
    #     manifest_beta,
    #     test_wait_before_teardown,
    #     do_delete_when_done=False,
    # )

    await _assert_scan_id_redirects(rc, manifest_alpha, manifest_beta)


########################################################################################
# CLASSIFIERS UPDATE TEST
########################################################################################


async def _patch_classifiers(rc: RestClient, scan_id: str, body: sdict) -> sdict:
    """Helper to PATCH /scan/{scan_id}/classifiers."""
    resp = await request_and_validate(
        rc, OPENAPI_SPEC, "PATCH", f"/scan/{scan_id}/classifiers", body
    )
    pprint.pprint(resp)
    return resp  # type: ignore[no-any-return]


async def test_120__update_classifiers(
    server: Callable[[], RestClient],
    known_clusters: dict,
    mongo_client: AsyncMongoClient,
) -> None:
    """Test merging classifiers into an existing scan (see GitHub issue #186)."""
    rc = server()

    manifest_alpha = await _launch_scan(
        rc,
        mongo_client,
        {
            **POST_SCAN_BODY,
            "docker_tag": "3.4.0",
            "cluster": {"foobar": 1},
        },
        "3.4.0",
    )
    scan_id = manifest_alpha["scan_id"]

    #
    # OK: add a new key + overwrite an existing key -- others are untouched
    #
    update = {"additional_tag": "autoscan_official", "foo": 2}
    expected_classifiers = {**CLASSIFIERS, **update}
    manifest = await _patch_classifiers(rc, scan_id, {"classifiers": update})
    assert manifest["classifiers"] == expected_classifiers
    assert manifest["last_updated"] > manifest_alpha["last_updated"]
    # only 'classifiers' & 'last_updated' changed
    skip_keys = ["classifiers", "last_updated"]
    assert {k: v for k, v in manifest.items() if k not in skip_keys} == {
        k: v for k, v in manifest_alpha.items() if k not in skip_keys
    }
    # persisted in manifest + scan-request object
    assert (
        await request_and_validate(rc, OPENAPI_SPEC, "GET", f"/scan/{scan_id}/manifest")
    ) == manifest
    assert (await _get_scan_request(rc, scan_id))["classifiers"] == expected_classifiers

    #
    # OK: manifest_projection
    #
    #   NOTE: use plain request -- a projected manifest lacks the spec's required fields
    resp = await rc.request(
        "PATCH",
        f"/scan/{scan_id}/classifiers",
        {"classifiers": {"bar bat": False}, "manifest_projection": ["classifiers"]},
    )
    expected_classifiers["bar bat"] = False
    assert resp == {"classifiers": expected_classifiers}

    _log_delimiter()

    #
    # ERRORS: 400s
    #
    url = re.escape(f"{rc.address}/scan/{scan_id}/classifiers")
    for bad_body, err_regex in [
        ({}, r"'classifiers' is a required property"),
        ({"classifiers": {}}, r".+"),  # minProperties
        ({"classifiers": {"x": [1, 2]}}, r".+"),  # lists not allowed on input
        ({"classifiers": {"x": "y" * 26}}, r".+"),  # string value too long
        ({"classifiers": {"y" * 26: 1}}, r".+"),  # key too long
        ({"classifiers": {"rescan": True}}, r"classifier cannot contain 'rescan'"),
        (
            {"classifiers": {"origin_scan_id": "abc"}},
            r"classifier cannot contain 'origin_scan_id'",
        ),
        ({"classifiers": {"a.b": 1}}, r"classifier key cannot contain '\.'"),
        ({"classifiers": {"$ab": 1}}, r"classifier key cannot contain '\.'"),
        (
            # 5 existing + 21 new = 26 > 25
            {"classifiers": {f"new{i}": i for i in range(21)}},
            r"too many classifiers after merging",
        ),
    ]:
        print(bad_body)
        with pytest.raises(
            requests.exceptions.HTTPError,
            match=rf"400 Client Error: .*{err_regex}.* for url: {url}",
        ):
            await _patch_classifiers(rc, scan_id, bad_body)
        _log_delimiter()
    # nothing changed from the bad requests
    assert (await _get_scan_request(rc, scan_id))["classifiers"] == expected_classifiers
    assert (
        await request_and_validate(rc, OPENAPI_SPEC, "GET", f"/scan/{scan_id}/manifest")
    )["classifiers"] == expected_classifiers

    #
    # ERROR: 404 -- unknown scan
    #
    with pytest.raises(requests.exceptions.HTTPError, match=r"404 Client Error"):
        await _patch_classifiers(
            rc, "0" * 11 + "x" + "0" * 20, {"classifiers": {"a": 1}}
        )

    #
    # OK: rescan inherits the updated classifiers; updating a rescan keeps provenance
    #
    manifest_beta = await request_and_validate(
        rc, OPENAPI_SPEC, "POST", f"/scan/{scan_id}/actions/rescan"
    )
    provenance = {"rescan": True, "origin_scan_id": scan_id}
    assert manifest_beta["classifiers"] == {**expected_classifiers, **provenance}
    resp = await _patch_classifiers(
        rc, manifest_beta["scan_id"], {"classifiers": {"additional_tag": "other"}}
    )
    expected_classifiers["additional_tag"] = "other"
    assert resp["classifiers"] == {**expected_classifiers, **provenance}

    _log_delimiter()

    #
    # ERROR: 422 -- scan has a final result
    #
    await request_and_validate(
        rc,
        OPENAPI_SPEC,
        "PUT",
        f"/scan/{scan_id}/result",
        {"skyscan_result": {"gamma": 5}, "is_final": True},
    )
    with pytest.raises(
        requests.exceptions.HTTPError,
        match=rf"422 Client Error: this scan has a final result--cannot update classifiers for url: {url}",
    ):
        await _patch_classifiers(rc, scan_id, {"classifiers": {"a": 1}})

    #
    # ERROR: 422 -- scan is deleted
    #
    await request_and_validate(
        rc, OPENAPI_SPEC, "DELETE", f"/scan/{manifest_beta['scan_id']}"
    )
    url_beta = re.escape(f"{rc.address}/scan/{manifest_beta['scan_id']}/classifiers")
    with pytest.raises(
        requests.exceptions.HTTPError,
        match=rf"422 Client Error: this scan has been deleted--cannot update classifiers for url: {url_beta}",
    ):
        await _patch_classifiers(
            rc, manifest_beta["scan_id"], {"classifiers": {"a": 1}}
        )


########################################################################################
# GET–EDIT–LAUNCH NEW SCAN TEST
########################################################################################


async def _get_scan_request(rc: RestClient, scan_id: str) -> sdict:
    """Helper to GET /scan-request/{scan_id} and return the stored scan request object."""
    sr = await request_and_validate(rc, OPENAPI_SPEC, "GET", f"/scan-request/{scan_id}")
    # sanity checks on a few required fields that should always be present
    assert sr["scan_id"] == scan_id
    assert isinstance(sr["i3_event_id"], str) and len(sr["i3_event_id"]) > 0
    assert sr["docker_tag"]
    assert sr["reco_algo"]
    assert isinstance(sr["nsides"], dict)
    assert sr["real_or_simulated_event"] in ("real", "simulated")
    return sr


async def test_200__get_edit_launchdup(
    server: Callable[[], RestClient],
    known_clusters: dict,
    test_wait_before_teardown: float,
    mongo_client: AsyncMongoClient,
) -> None:
    """Get the stored scan-request, 'edit' the inputs to reuse the same event via i3_event_id, then launch a duplicate."""
    rc = server()

    #
    # 1) LAUNCH ORIGINAL (with event_i3live_json) → gets a fresh i3_event_id
    #
    orig_clusters = {"foobar": 1}  # keep small for this test
    manifest_alpha = await _launch_scan(
        rc,
        mongo_client,
        {
            **POST_SCAN_BODY,
            "docker_tag": "3.4.0",
            "cluster": orig_clusters,
        },
        "3.4.0",
    )
    scan_id_alpha = manifest_alpha["scan_id"]
    i3_event_id_alpha = manifest_alpha["i3_event_id"]

    # (optional light sanity path; we don't need the whole _after_scan_start_logic)
    resp = await request_and_validate(rc, OPENAPI_SPEC, "GET", f"/scan/{scan_id_alpha}")
    assert resp["manifest"]["scan_id"] == scan_id_alpha
    assert resp["result"] == {}

    #
    # 2) GET THE STORED REQUEST DOC BACK VIA /scan-request/{scan_id}
    #
    sr_alpha = await _get_scan_request(rc, scan_id_alpha)
    # key expectations about normalization in the stored request:
    assert sr_alpha["i3_event_id"] == i3_event_id_alpha
    assert sr_alpha["docker_tag"] == "3.4.0"
    assert sr_alpha["reco_algo"] == POST_SCAN_BODY["reco_algo"]
    # nsides keys get stringified in storage:
    assert sr_alpha["nsides"] == {
        str(k): v for k, v in cast(dict, POST_SCAN_BODY["nsides"]).items()
    }
    # request_clusters normalized (either list-of-pairs or dict accepted on input)
    assert sr_alpha["request_clusters"] in (
        [[k, v] for k, v in orig_clusters.items()],
        orig_clusters,
    )
    assert sr_alpha["classifiers"] == POST_SCAN_BODY["classifiers"]

    #
    # 3) EDIT THE INPUTS LOCALLY TO REUSE THE SAME EVENT VIA i3_event_id (xor rule)
    #    - Switch to providing i3_event_id instead of event_i3live_json
    #    - Tweak a couple of benign args (e.g., reco_algo) to show “edited”
    #
    post_body_dup = {
        # exclude event_i3live_json in favor of i3_event_id...
        **{k: v for k, v in POST_SCAN_BODY.items() if k != "event_i3live_json"},
        "i3_event_id": i3_event_id_alpha,  # reuse the same event
        # other tweaks...
        "reco_algo": cast(str, POST_SCAN_BODY["reco_algo"]) + "-dup",
        "cluster": orig_clusters,
        "docker_tag": "3.4.0",
    }

    #
    # 4) LAUNCH DUPLICATE (should ACCEPT i3_event_id; must produce a NEW scan_id but SAME i3_event_id)
    #
    manifest_beta = await _launch_scan(
        rc,
        mongo_client,
        post_body_dup,
        "3.4.0",
    )
    scan_id_beta = manifest_beta["scan_id"]
    i3_event_id_beta = manifest_beta["i3_event_id"]

    assert scan_id_beta != scan_id_alpha  # new scan
    assert (
        i3_event_id_beta == i3_event_id_alpha
    )  # same event reused (no duplicate event doc)

    # confirm stored duplicate request doc reflects the reuse
    sr_beta = await _get_scan_request(rc, scan_id_beta)
    assert sr_beta["i3_event_id"] == i3_event_id_alpha
    assert sr_beta["docker_tag"] == "3.4.0"
    assert sr_beta["reco_algo"] == post_body_dup["reco_algo"]
    assert sr_beta["nsides"] == {
        str(k): v for k, v in cast(dict, POST_SCAN_BODY["nsides"]).items()
    }
    assert sr_beta["request_clusters"] in (
        [[k, v] for k, v in orig_clusters.items()],
        orig_clusters,
    )

    #
    # 5) (LIGHT) FOLLOW-UPS: ensure both scans are queryable and distinct
    #
    # original
    resp_a = await request_and_validate(
        rc, OPENAPI_SPEC, "GET", f"/scan/{scan_id_alpha}"
    )
    assert resp_a["manifest"]["scan_id"] == scan_id_alpha
    assert resp_a["manifest"]["i3_event_id"] == i3_event_id_alpha
    # duplicate
    resp_b = await request_and_validate(
        rc, OPENAPI_SPEC, "GET", f"/scan/{scan_id_beta}"
    )
    assert resp_b["manifest"]["scan_id"] == scan_id_beta
    assert resp_b["manifest"]["i3_event_id"] == i3_event_id_alpha

    # mild clean-up path to keep environment tidy (don’t assert workforce completion here)
    # delete both (these are not completed; allow deletion)
    await request_and_validate(
        rc,
        OPENAPI_SPEC,
        "DELETE",
        f"/scan/{scan_id_alpha}",
        {"delete_completed_scan": True},
    )
    await request_and_validate(
        rc,
        OPENAPI_SPEC,
        "DELETE",
        f"/scan/{scan_id_beta}",
        {"delete_completed_scan": True},
    )


async def test_210__post_with_get_fields__single_bad_field(
    server: Callable[[], RestClient],
    known_clusters: dict,
    test_wait_before_teardown: float,
    mongo_client: AsyncMongoClient,
) -> None:
    """User copies fields from GET /scan-request/{scan_id} back into POST /scan (single extra)."""
    rc = server()

    # First, launch a normal scan so we can fetch a canonical scan-request object
    manifest = await _launch_scan(
        rc,
        mongo_client,
        {**POST_SCAN_BODY, "docker_tag": "3.4.0", "cluster": {"foobar": 1}},
        "3.4.0",
    )
    scan_id = manifest["scan_id"]

    # Pull the stored request
    sr = await request_and_validate(rc, OPENAPI_SPEC, "GET", f"/scan-request/{scan_id}")

    # Re-post with one *extraneous* field copied from GET (scan_id)
    bad_body = {
        **POST_SCAN_BODY,
        "docker_tag": "3.4.0",
        "cluster": {"foobar": 1},
        "event_i3live_json": {"a": 22},  # valid xor usage
        "scan_id": sr["scan_id"],  # <-- not allowed in POST
    }

    with pytest.raises(
        requests.exceptions.HTTPError,
        match=(
            rf"400 Client Error: Additional properties are not allowed "
            rf"\('scan_id' was unexpected\) for url: {rc.address}/scan"
        ),
    ):
        await request_and_validate(rc, OPENAPI_SPEC, "POST", "/scan", bad_body)


async def test_215__post_with_get_fields__multiple_bad_fields(
    server: Callable[[], RestClient],
    known_clusters: dict,
    test_wait_before_teardown: float,
    mongo_client: AsyncMongoClient,
) -> None:
    """User copies several fields from GET /scan-request/{scan_id} back into POST /scan (multiple extras)."""
    rc = server()

    # Launch a normal scan and fetch its stored request
    manifest = await _launch_scan(
        rc,
        mongo_client,
        {**POST_SCAN_BODY, "docker_tag": "3.4.0", "cluster": {"foobar": 1}},
        "3.4.0",
    )
    scan_id = manifest["scan_id"]
    sr = await request_and_validate(rc, OPENAPI_SPEC, "GET", f"/scan-request/{scan_id}")

    # Build a body that reuses the same event via i3_event_id (valid),
    # but also injects *extraneous* GET-resp fields that should be rejected.
    bad_body = {
        **POST_SCAN_BODY,
        "docker_tag": "3.4.0",
        "cluster": {"foobar": 1},
        "event_i3live_json": {},  # xor -> empty
        "i3_event_id": sr["i3_event_id"],  # valid field for POST
        "scan_id": sr["scan_id"],  # <-- not allowed in POST
        "rescan_ids": sr.get("rescan_ids", []),  # <-- not allowed in POST
    }

    with pytest.raises(
        requests.exceptions.HTTPError,
        match=(
            # jsonschema sorts the extras alphabetically (rescan_ids < scan_id)
            # and emits a single error for additionalProperties: false.
            # NOTE: this body also has both event_i3live_json AND i3_event_id,
            # which trips the oneOf mutex -> a second error is joined after via
            # "; ". We allow anything between the two anchors.
            rf"400 Client Error: Additional properties are not allowed "
            rf"\('rescan_ids', 'scan_id' were unexpected\)"
            rf".* for url: {rc.address}/scan"
        ),
    ):
        await request_and_validate(rc, OPENAPI_SPEC, "POST", "/scan", bad_body)


########################################################################################
# ERROR TESTS
########################################################################################

POST_SCAN_BODY_FOR_TEST_300 = dict(**POST_SCAN_BODY, cluster={"foobar": 1})


_LINE_DELIMITER = f"{'#' * 100}\nNext set of asserts\n{'#' * 100}"


def _log_delimiter() -> None:
    """Log a delimiting line so we can parse the logs."""
    # not print-stderr b/c pytest separates
    logging.getLogger().critical(_LINE_DELIMITER)
    # also print
    print(_LINE_DELIMITER)


async def test_300__bad_data(  # noqa: PLR0915  # too-many-statements
    server: Callable[[], RestClient],
    known_clusters: dict,
    test_wait_before_teardown: float,
    mongo_client: AsyncMongoClient,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Failure-test scan creation and retrieval."""
    rc = server()

    # bad url -- generic 404 error because this endpoint does not exits (no handler)
    with pytest.raises(
        requests.exceptions.HTTPError,
        match=re.escape(f"404 Client Error: Not Found for url: {rc.address}/event"),
    ):
        await rc.request("GET", "/event")

    _log_delimiter()

    #
    # LAUNCH SCAN
    #

    # ERROR
    # # empty body
    with pytest.raises(
        requests.exceptions.HTTPError,
        # openapi emits one "'<field>' is a required property" error per missing
        # required field, joined via "; ". schema_errors order isn't guaranteed,
        # so use lookaheads to assert all five expected fields appear.
        match=(
            rf"400 Client Error: "
            rf"(?=.*'docker_tag' is a required property)"
            rf"(?=.*'reco_algo' is a required property)"
            rf"(?=.*'nsides' is a required property)"
            rf"(?=.*'real_or_simulated_event' is a required property)"
            rf"(?=.*'max_pixel_reco_time' is a required property)"
            rf".* for url: {rc.address}/scan"
        ),
    ):
        await request_and_validate(rc, OPENAPI_SPEC, "POST", "/scan", {})
    _log_delimiter()

    # # bad-type body-arg
    for arg, good_val in POST_SCAN_BODY_FOR_TEST_300.items():
        for bad_val in [
            "",
            "  ",
            "\t",
            "string" if not isinstance(good_val, str) else None,
        ]:
            print(f"{arg}: [{bad_val}]")
            with pytest.raises(
                requests.exceptions.HTTPError,
                # _schema_error_to_human_readable prepends the field path, so
                # the reason starts with "'{arg}': ". The specific wording
                # after that depends on which keyword fails (type / pattern /
                # minLength / oneOf) -- we assert only on the field-name
                # prefix here and let the reason be anything.
                match=rf"400 Client Error: '{arg}': .+ for url: {rc.address}/scan",
            ):
                await request_and_validate(
                    rc,
                    OPENAPI_SPEC,
                    "POST",
                    "/scan",
                    {**POST_SCAN_BODY_FOR_TEST_300, arg: bad_val},
                )
            _log_delimiter()

    for bad_val in [  # type: ignore[assignment]
        {},
        {"collector": "a"},
        {"schedd": "a"},
        {"collector": "a", "schedd": "a"},  # missing n_workers
        {"collector": "a", "schedd": "a", "n_workers": "not-a-number"},
    ]:
        print(f"[{bad_val}]")
        with pytest.raises(
            requests.exceptions.HTTPError,
            # RequestClusters is a oneOf (object w/ int values OR array of
            # [location, n_workers]). All these malformed shapes fail
            # both branches. _schema_error_to_human_readable prepends the
            # field path and renders oneOf failures as "must match one of the
            # accepted types".
            match=(
                rf"400 Client Error: 'cluster': must match one of the accepted types"
                rf" for url: {rc.address}/scan"
            ),
        ):
            await request_and_validate(
                rc,
                OPENAPI_SPEC,
                "POST",
                "/scan",
                {**POST_SCAN_BODY_FOR_TEST_300, "cluster": bad_val},
            )
        _log_delimiter()

    # # missing arg
    for arg in sorted(x for x in POST_SCAN_BODY_FOR_TEST_300 if x in REQUIRED_FIELDS):
        print(arg)
        if arg == "cluster":
            # use alias for "cluster" -- not processed by openapi
            match = rf"400 Client Error: 'request_clusters' is a required property for url: {rc.address}/scan"
        elif arg == "event_i3live_json":
            # xor logic -- not processed by openapi
            match = rf"400 Client Error: Must provide either 'event_i3live_json' or 'i3_event_id' (xor) for url: {rc.address}/scan"
        else:
            match = rf"400 Client Error: '{arg}' is a required property for url: {rc.address}/scan"
        with pytest.raises(requests.exceptions.HTTPError, match=re.escape(match)):
            # remove arg from body
            await request_and_validate(
                rc,
                OPENAPI_SPEC,
                "POST",
                "/scan",
                {k: v for k, v in POST_SCAN_BODY_FOR_TEST_300.items() if k != arg},
            )
        _log_delimiter()

    # # bad docker tag -- not processed by openapi
    with pytest.raises(
        requests.exceptions.HTTPError,
        match=rf"400 Client Error: argument docker_tag: image not found for url: {rc.address}/scan",
    ):
        await request_and_validate(
            rc,
            OPENAPI_SPEC,
            "POST",
            "/scan",
            {**POST_SCAN_BODY_FOR_TEST_300, "docker_tag": "foo"},
        )
    _log_delimiter()

    # OK
    manifest = await _launch_scan(
        rc,
        mongo_client,
        POST_SCAN_BODY_FOR_TEST_300,
        os.environ["LATEST_TAG"],
    )
    scan_id = manifest["scan_id"]
    # follow-up query
    assert (
        await request_and_validate(rc, OPENAPI_SPEC, "GET", f"/scan/{scan_id}/result")
        == {}
    )
    resp = await request_and_validate(rc, OPENAPI_SPEC, "GET", f"/scan/{scan_id}")
    assert resp["manifest"] == manifest
    assert resp["result"] == {}
    _log_delimiter()

    #
    # INITIAL UPDATES
    #
    manifest = await _server_reply_with_event_metadata(rc, scan_id, manifest)
    # follow-up query
    assert (
        await request_and_validate(rc, OPENAPI_SPEC, "GET", f"/scan/{scan_id}/result")
        == {}
    )
    resp = await request_and_validate(rc, OPENAPI_SPEC, "GET", f"/scan/{scan_id}")
    assert resp["manifest"] == manifest
    assert resp["result"] == {}
    _log_delimiter()

    # ATTEMPT OVERWRITE
    with pytest.raises(
        requests.exceptions.HTTPError,
        match=re.escape(
            f"400 Client Error: Cannot change an existing event_metadata for url: {rc.address}/scan/{scan_id}/manifest"
        ),
    ):
        await _do_patch(
            rc,
            scan_id,
            manifest,
            event_metadata={
                "run_id": manifest["event_metadata"]["run_id"],
                "event_id": manifest["event_metadata"]["event_id"],
                "event_type": "funky",
                "mjd": 23423432.3,
                "is_real_event": IS_REAL_EVENT,
            },
        )
    _log_delimiter()

    #
    # ADD PROGRESS
    #

    # ERROR - update PROGRESS
    # # empty body-arg -- this is okay, it'll silently do nothing
    # with pytest.raises(
    #     requests.exceptions.HTTPError,
    #     match=re.escape(
    #         f"422 Client Error: Attempted progress update with an empty object ({{}}) for url: {rc.address}/scan/{scan_id}/manifest"
    #     ),
    # ):
    #     await request_and_validate(rc, OPENAPI_SPEC, "PATCH", f"/scan/{scan_id}/manifest", {"progress": {}})
    # # bad-type body-arg
    for bad_val in ["Done", ["a", "b", "c"]]:  # type: ignore[assignment]
        with pytest.raises(
            requests.exceptions.HTTPError,
            # progress is oneOf [object-with-required-fields, null]; a string
            # or list fails both branches. _schema_error_to_human_readable
            # prepends the field path and renders oneOf failures as "must
            # match one of the accepted types".
            match=(
                rf"400 Client Error: 'progress': must match one of the accepted types"
                rf" for url: {rc.address}/scan/{scan_id}/manifest"
            ),
        ):
            await request_and_validate(
                rc,
                OPENAPI_SPEC,
                "PATCH",
                f"/scan/{scan_id}/manifest",
                {"progress": bad_val},
            )
        _log_delimiter()

    # OK
    manifest = await _patch_progress_and_scan_metadata(rc, scan_id, manifest, 10)
    _log_delimiter()

    # ATTEMPT OVERWRITE
    with pytest.raises(
        requests.exceptions.HTTPError,
        match=re.escape(
            f"400 Client Error: Cannot change an existing scan_metadata for url: {rc.address}/scan/{scan_id}/manifest"
        ),
    ):
        await _do_patch(
            rc, scan_id, manifest, scan_metadata={"boo": "baz", "bot": "fox"}
        )
    _log_delimiter()

    #
    # SEND RESULT
    #

    # ERROR
    # # empty body
    with pytest.raises(
        requests.exceptions.HTTPError,
        # one "'<field>' is a required property" error per missing field,
        # joined via "; ". Order isn't guaranteed.
        match=(
            rf"400 Client Error: "
            rf"(?=.*'skyscan_result' is a required property)"
            rf"(?=.*'is_final' is a required property)"
            rf".* for url: {rc.address}/scan/{scan_id}/result"
        ),
    ):
        await request_and_validate(
            rc, OPENAPI_SPEC, "PUT", f"/scan/{scan_id}/result", {}
        )
    _log_delimiter()

    # # empty body-arg -- no error, doesn't do anything but return {}
    ret = await request_and_validate(
        rc,
        OPENAPI_SPEC,
        "PUT",
        f"/scan/{scan_id}/result",
        {"skyscan_result": {}, "is_final": True},
    )
    assert ret == {}
    _log_delimiter()

    # # bad-type body-arg
    for bad_val in ["Done", ["a", "b", "c"]]:  # type: ignore[assignment]
        with pytest.raises(
            requests.exceptions.HTTPError,
            # skyscan_result references FreeFormObject (type: object); a string
            # or list fails the type check. _schema_error_to_human_readable
            # prepends the field path and renders type failures as "must be
            # type '<type>'" with a Python-equivalent hint in parens for the
            # more abstract JSON types (object -> dict, array -> list, etc.).
            match=(
                rf"400 Client Error: 'skyscan_result': must be type 'object' \(dict\)"
                rf" for url: {rc.address}/scan/{scan_id}/result"
            ),
        ):
            await request_and_validate(
                rc,
                OPENAPI_SPEC,
                "PUT",
                f"/scan/{scan_id}/result",
                {"skyscan_result": bad_val, "is_final": True},
            )
        _log_delimiter()

    # OK
    result = await _send_result(rc, scan_id, manifest, True)
    # wait as long as the server, so it'll mark as complete
    await asyncio.sleep(test_wait_before_teardown + 1)
    manifest = await request_and_validate(
        rc, OPENAPI_SPEC, "GET", f"/scan/{scan_id}/manifest"
    )
    assert await _is_scan_complete(rc, manifest["scan_id"])  # workforce is done
    _log_delimiter()

    #
    # DELETE SCAN
    #

    # ERROR
    # # try to delete completed scan
    with pytest.raises(
        requests.exceptions.HTTPError,
        match=re.escape(
            f"400 Client Error: Attempted to delete a completed scan "
            f"(must use `delete_completed_scan=True`) for url: {rc.address}/scan"
        ),
    ):
        await request_and_validate(
            rc,
            OPENAPI_SPEC,
            "DELETE",
            f"/scan/{scan_id}",
            {"delete_completed_scan": False},
        )
    _log_delimiter()

    with pytest.raises(
        requests.exceptions.HTTPError,
        match=re.escape(
            f"400 Client Error: Attempted to delete a completed scan "
            f"(must use `delete_completed_scan=True`) for url: {rc.address}/scan"
        ),
    ):
        await request_and_validate(rc, OPENAPI_SPEC, "DELETE", f"/scan/{scan_id}")
    _log_delimiter()

    # OK
    await _delete_scan(
        rc,
        manifest["event_metadata"],
        scan_id,
        manifest,
        result,
        True,
        True,
    )
    _log_delimiter()

    # also OK
    await _delete_scan(
        rc,
        manifest["event_metadata"],
        scan_id,
        manifest,
        result,
        True,
        True,
    )
    _log_delimiter()


########################################################################################
