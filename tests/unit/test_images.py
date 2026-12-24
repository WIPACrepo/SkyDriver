"""Test which scanner images are allowed."""

import datetime as dt
from unittest.mock import AsyncMock, patch

import pytest

from skydriver import images

MIN_IMAGE_DATE = dt.datetime(2026, 12, 24, tzinfo=dt.UTC)


async def _resolve(tag: str, last_updated: str) -> str:
    """Resolve the tag, as if its image was pushed at `last_updated`."""
    with (
        patch.object(images, "_MIN_IMAGE_DATE", MIN_IMAGE_DATE),
        patch.object(images.CVMFSRegistryTools, "resolve_tag", side_effect=lambda t: t),
        patch.object(images, "get_skyscan_cvmfs_apptainer_image_path"),
        patch.object(
            images,
            "get_info_from_docker_hub",
            AsyncMock(return_value=({"last_updated": last_updated}, tag)),
        ),
    ):
        # bypass the cache, which would carry over between tests
        return await images.resolve_docker_tag.__wrapped__(tag)


@pytest.mark.parametrize(
    "tag,last_updated",
    [
        ("4.2.3", "2026-09-21T13:09:08.55774Z"),
        ("4.2.4", "2026-10-06T13:43:30.891413Z"),
        # same build as 4.2.4, but pushed just after it
        ("main-bb2820a", "2026-10-06T13:43:33.733608Z"),
        # testing branch that was built before the needed features
        ("test-issues-with-scans-from-i3", "2026-10-13T13:48:00.380678Z"),
    ],
)
async def test_00__too_old(tag: str, last_updated: str) -> None:
    """Test that existing releases and old testing images are blocked."""
    with pytest.raises(images.ImageTooOldException) as e:
        await _resolve(tag, last_updated)
    # the message is sent to the user as an http reason, which must be one line
    assert "too old" in str(e.value)
    assert "\n" not in str(e.value)


@pytest.mark.parametrize(
    "tag,last_updated",
    [
        ("startup-json-only", "2026-12-24T00:34:15.051122Z"),
        ("4.3.0", "2027-01-05T00:00:00Z"),
        ("on-the-cutoff", "2026-12-24T00:00:00Z"),
    ],
)
async def test_01__allowed(tag: str, last_updated: str) -> None:
    """Test that new releases and new testing images are allowed."""
    assert await _resolve(tag, last_updated) == tag
