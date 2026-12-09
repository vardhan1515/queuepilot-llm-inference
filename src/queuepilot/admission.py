import hashlib
import re
from dataclasses import dataclass
from hmac import compare_digest
from typing import Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

BEARER = re.compile(r"Bearer ([A-Za-z0-9._~-]{1,512})", re.IGNORECASE)


class SLOProfile(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)

    id: str = Field(pattern=r"^[A-Za-z0-9._-]{1,64}$")
    deadline_seconds: float = Field(gt=0)
    background: bool = False


class TenantConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    id: str = Field(pattern=r"^[A-Za-z0-9._-]{1,64}$")
    key_sha256: str = Field(pattern=r"^[a-f0-9]{64}$", repr=False)
    weight: int = Field(default=1, ge=1, strict=True)
    max_requests: int = Field(ge=1, strict=True)
    profiles: tuple[str, ...] = Field(min_length=1)


class AccessConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)

    admin_sha256: str = Field(pattern=r"^[a-f0-9]{64}$", repr=False)
    profiles: tuple[SLOProfile, ...] = Field(min_length=1)
    tenants: tuple[TenantConfig, ...] = Field(min_length=1)

    @model_validator(mode="after")
    def validate_credentials_and_profiles(self) -> Self:
        profile_ids = {profile.id for profile in self.profiles}
        if len(profile_ids) != len(self.profiles):
            raise ValueError("SLO profile IDs must be unique")
        if len({tenant.id for tenant in self.tenants}) != len(self.tenants):
            raise ValueError("tenant IDs must be unique")
        digests = {tenant.key_sha256 for tenant in self.tenants}
        if len(digests) != len(self.tenants) or self.admin_sha256 in digests:
            raise ValueError("tenant and admin keys must be distinct")
        if any(not set(tenant.profiles) <= profile_ids for tenant in self.tenants):
            raise ValueError("every tenant profile must exist")
        return self


@dataclass(frozen=True, slots=True)
class Principal:
    tenant: str = "local"
    weight: int = 1
    max_requests: int | None = None
    profile: SLOProfile | None = None


class AccessError(Exception):
    def __init__(self, status: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status = status
        self.code = code


def bearer_digest(headers: list[str]) -> str:
    match = BEARER.fullmatch(headers[0]) if len(headers) == 1 else None
    if match is None:
        raise AccessError(401, "invalid_credentials", "A valid bearer key is required")
    return hashlib.sha256(match[1].encode("ascii")).hexdigest()


def authorize(
    access: AccessConfig | None,
    credentials: list[str],
    claimed_tenants: list[str],
    profiles: list[str],
) -> Principal:
    if access is None:
        if claimed_tenants or profiles:
            raise AccessError(
                403,
                "access_disabled",
                "Tenant and SLO headers require configured access",
            )
        return Principal()

    digest = bearer_digest(credentials)
    tenant = None
    for candidate in access.tenants:
        if compare_digest(candidate.key_sha256, digest):
            tenant = candidate
    if tenant is None:
        raise AccessError(401, "invalid_credentials", "A valid bearer key is required")
    if claimed_tenants and claimed_tenants != [tenant.id]:
        raise AccessError(
            403, "tenant_mismatch", "The key does not authorize the claimed tenant"
        )
    profile_id = profiles[0] if len(profiles) == 1 else tenant.profiles[0]
    if len(profiles) > 1 or profile_id not in tenant.profiles:
        raise AccessError(
            403, "profile_forbidden", "The key does not authorize the SLO profile"
        )
    profile = next(item for item in access.profiles if item.id == profile_id)
    return Principal(tenant.id, tenant.weight, tenant.max_requests, profile)


def require_admin(access: AccessConfig | None, credentials: list[str]) -> None:
    if access is None:
        raise AccessError(403, "access_disabled", "Admin access is disabled")
    digest = bearer_digest(credentials)
    if compare_digest(access.admin_sha256, digest):
        return
    tenant_digests = [
        compare_digest(item.key_sha256, digest) for item in access.tenants
    ]
    if any(tenant_digests):
        raise AccessError(403, "admin_required", "An admin key is required")
    raise AccessError(401, "invalid_credentials", "A valid bearer key is required")
