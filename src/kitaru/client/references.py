#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at:
#
#       https://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
#  or implied. See the License for the specific language governing
#  permissions and limitations under the License.
"""Bounded UUID, name, and version reference lookup for the Python SDK."""

import uuid
from collections.abc import Awaitable, Callable, Sequence
from typing import Literal, Protocol, TypeVar

from kitaru.api_models.v1.filter import (
    AndFilter,
    Filter,
    FilterableListParams,
    FilterCondition,
    FilterOp,
)
from kitaru.client.exceptions import (
    AmbiguousReferenceError,
    InvalidReferenceError,
    ReferenceNotFoundError,
)


class _NamedItem(Protocol):
    """Stored resource addressed by id and exact name."""

    id: uuid.UUID
    name: str


class _VersionedParent(_NamedItem, Protocol):
    """Named parent that tracks its latest assigned version number."""

    latest_version: int


class _VersionItem(Protocol):
    """Stored version addressed by id and server-assigned version number."""

    id: uuid.UUID
    version: int


NamedT = TypeVar("NamedT", bound=_NamedItem)
NamedT_co = TypeVar("NamedT_co", bound=_NamedItem, covariant=True)
ItemT_co = TypeVar("ItemT_co", covariant=True)
VersionedParentT = TypeVar("VersionedParentT", bound=_VersionedParent)
VersionT = TypeVar("VersionT", bound=_VersionItem)
ListParamsT = TypeVar("ListParamsT", bound=FilterableListParams)
ListParamsT_contra = TypeVar(
    "ListParamsT_contra", bound=FilterableListParams, contravariant=True
)


class _Page(Protocol[ItemT_co]):
    """Page container exposing a sequence of items."""

    @property
    def items(self) -> Sequence[ItemT_co]:
        """Items on this page."""
        ...

    @property
    def next_cursor(self) -> str | None:
        """Cursor for the next page, if any."""
        ...


class NamedResource(Protocol[NamedT_co, ListParamsT_contra]):
    """Client resource supporting direct get and filtered list."""

    async def get(self, item_id: uuid.UUID, /) -> NamedT_co:
        """Fetch one item by UUID."""
        ...

    async def list(
        self, params: ListParamsT_contra | None = None, /
    ) -> _Page[NamedT_co]:
        """List one page of items matching params."""
        ...


def parse_uuid(reference: uuid.UUID | str) -> uuid.UUID | None:
    """Parse a UUID instance or canonical hyphenated UUID string.

    Non-canonical inputs that ``uuid.UUID`` would otherwise accept (such as
    32-character hex strings, braced forms, ``urn:uuid:`` prefixes, or
    arbitrary hyphen placement) return ``None`` so valid resource names are
    not shadowed.

    Args:
        reference: Candidate UUID or string reference.

    Returns:
        Parsed UUID, or None when the string is not a canonical UUID.
    """
    if isinstance(reference, uuid.UUID):
        return reference
    normalized = reference.strip()
    try:
        parsed = uuid.UUID(normalized)
    except ValueError:
        return None
    if str(parsed) != normalized.lower():
        return None
    return parsed


def parse_version_reference(
    reference: str, label: str = "Resource"
) -> tuple[str, int | Literal["latest"]]:
    """Parse ``PARENT@VERSION`` with canonical positive integers or ``latest``.

    Args:
        reference: Version reference string in ``PARENT@VERSION`` form.
        label: Resource label used in validation errors.

    Raises:
        InvalidReferenceError: The reference is malformed or uses a
            non-canonical version.

    Returns:
        Parent reference and requested version number or ``"latest"``.
    """
    normalized = reference.strip()
    parent, separator, version = normalized.rpartition("@")
    parent = parent.strip()
    if not separator or not parent or not version:
        raise InvalidReferenceError(
            f"{label} version reference must be PARENT@VERSION."
        )
    if version == "latest":
        return parent, "latest"
    try:
        number = int(version)
    except ValueError as error:
        raise InvalidReferenceError(
            f"{label} version must be a positive integer or 'latest'."
        ) from error
    if number < 1 or str(number) != version:
        raise InvalidReferenceError(
            f"{label} version must be a canonical positive integer or 'latest'."
        )
    return parent, number


async def resolve_named_resource(
    resource: NamedResource[NamedT, ListParamsT],
    reference: uuid.UUID | str,
    *,
    label: str,
    params_type: type[ListParamsT],
    extra_filter: Filter | None = None,
) -> NamedT:
    """Resolve one resource with one direct get or one size-two name query.

    Args:
        resource: Client resource implementing ``get`` and ``list``.
        reference: Resource UUID or exact name.
        label: Resource label used in error messages.
        params_type: List params class for the resource.
        extra_filter: Optional additional filter combined with the exact-name
            condition via ``and``.

    Raises:
        InvalidReferenceError: The string reference is blank.
        ReferenceNotFoundError: No resource matches the exact name.
        AmbiguousReferenceError: More than one resource has the exact name.
        APIError: The underlying API request failed, including 404 for a
            missing UUID.

    Returns:
        Matching resource.
    """
    if isinstance(reference, uuid.UUID):
        return await resource.get(reference)
    normalized = reference.strip()
    if not normalized:
        raise InvalidReferenceError(f"{label} reference cannot be blank.")
    item_id = parse_uuid(normalized)
    if item_id is not None:
        return await resource.get(item_id)

    name_filter = FilterCondition(field="name", op=FilterOp.EQ, value=normalized)
    query_filter: Filter = (
        AndFilter.model_validate({"and": [name_filter, extra_filter]})
        if extra_filter is not None
        else name_filter
    )
    params = params_type(size=2, filter=query_filter)
    page = await resource.list(params)
    matches = [item for item in page.items if item.name == normalized]
    if not matches:
        raise ReferenceNotFoundError(404, f"{label} {normalized!r} was not found.")
    if len(matches) > 1:
        raise AmbiguousReferenceError(
            f"More than one {label.lower()} has the exact name {normalized!r}.",
            ids=[item.id for item in matches[:2]],
        )
    return matches[0]


async def resolve_version_by_number(
    parent: VersionedParentT,
    requested: int | Literal["latest"],
    list_versions: Callable[[uuid.UUID, ListParamsT], Awaitable[_Page[VersionT]]],
    *,
    params_type: type[ListParamsT],
    label: str,
) -> VersionT:
    """Resolve one exact or latest surviving version by scanning parent versions.

    Args:
        parent: Resolved parent resource.
        requested: Positive version number or ``"latest"``.
        list_versions: Load one page of versions for a parent ID.
        params_type: List parameters for this version resource.
        label: Resource label used in error messages.

    Raises:
        ReferenceNotFoundError: The parent has no versions or no matching
            version.
        AmbiguousReferenceError: Multiple version records share the number.
        APIError: The underlying API request failed.

    Returns:
        Matching version.
    """
    # Pages are ordered by creation ID, not version number. Only the highest
    # assigned number proves that older pages cannot hold a better match.
    latest = requested == "latest" or requested == parent.latest_version
    params = params_type(size=2 if latest else 1000)
    version_number = None if requested == "latest" else requested
    matches: list[VersionT] = []
    while True:
        page = await list_versions(parent.id, params)
        for item in page.items:
            if requested == "latest" and (
                version_number is None or item.version > version_number
            ):
                version_number = item.version
                matches.clear()
            if item.version == version_number:
                matches.append(item)
        if page.next_cursor is None or (
            matches and version_number == parent.latest_version
        ):
            break
        params = params_type(size=1000, cursor=page.next_cursor)
    if not matches:
        detail = (
            f"{label} {parent.name!r} has no versions."
            if version_number is None
            else f"{label} {parent.name!r} has no version {version_number}."
        )
        raise ReferenceNotFoundError(404, detail)
    if len(matches) > 1:
        raise AmbiguousReferenceError(
            f"{label} {parent.name!r} has multiple records for version "
            f"{version_number}.",
            ids=[item.id for item in matches],
        )
    return matches[0]


async def resolve_versioned_reference(
    reference: uuid.UUID | str,
    *,
    label: str,
    get_version: Callable[[uuid.UUID], Awaitable[VersionT]],
    resolve_parent: Callable[[uuid.UUID | str], Awaitable[VersionedParentT]],
    list_versions: Callable[[uuid.UUID, ListParamsT], Awaitable[_Page[VersionT]]],
    params_type: type[ListParamsT],
) -> VersionT:
    """Resolve a version by UUID or ``PARENT@N`` / ``PARENT@latest`` reference.

    Args:
        reference: Version UUID or ``PARENT@VERSION`` string.
        label: Resource label used in error messages.
        get_version: Direct fetch of one version by UUID.
        resolve_parent: Parent lookup by UUID or exact name.
        list_versions: Load one page of versions for a parent ID.
        params_type: List parameters for this version resource.

    Raises:
        InvalidReferenceError: The reference is blank or malformed.
        ReferenceNotFoundError: The parent or version was not found.
        AmbiguousReferenceError: Multiple parents or versions match.
        APIError: The underlying API request failed.

    Returns:
        Matching version.
    """
    if isinstance(reference, uuid.UUID):
        return await get_version(reference)
    normalized = reference.strip()
    if not normalized:
        raise InvalidReferenceError(f"{label} version reference cannot be blank.")
    version_id = parse_uuid(normalized)
    if version_id is not None:
        return await get_version(version_id)
    parent_reference, requested = parse_version_reference(normalized, label)
    parent = await resolve_parent(parent_reference)
    return await resolve_version_by_number(
        parent, requested, list_versions, params_type=params_type, label=label
    )


async def resolve_plugin_version(
    parent: VersionedParentT,
    requested: int | Literal["latest"],
    get_version: Callable[[uuid.UUID, int], Awaitable[VersionT]],
    *,
    label: str,
) -> VersionT:
    """Resolve one exact or latest plugin version through its direct endpoint.

    Args:
        parent: Resolved plugin parent resource.
        requested: Positive version number or ``"latest"``.
        get_version: Direct fetch by parent id and version number.
        label: Resource label used in error messages.

    Raises:
        ReferenceNotFoundError: The plugin has no versions when resolving
            ``@latest``.
        APIError: The underlying API request failed, including 404 for a
            missing version.

    Returns:
        Matching plugin version.
    """
    version = parent.latest_version if requested == "latest" else requested
    if requested == "latest" and version < 1:
        raise ReferenceNotFoundError(404, f"{label} {parent.name!r} has no versions.")
    return await get_version(parent.id, version)
