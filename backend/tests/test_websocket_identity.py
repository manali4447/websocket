import uuid

from app.api.websocket import resolve_connection_identity
from app.core.config import settings


def test_resolve_uses_query_params_when_provided(tenant_id, user_id):
    got_tenant, got_user = resolve_connection_identity(
        str(tenant_id), str(user_id)
    )
    assert got_tenant == tenant_id
    assert got_user == user_id


def test_resolve_uses_defaults_from_settings():
    got_tenant, got_user = resolve_connection_identity(None, None)
    assert got_tenant == uuid.UUID(settings.DEFAULT_TENANT_ID)
    assert got_user == uuid.UUID(settings.DEFAULT_USER_ID)


def test_resolve_custom_tenant_still_gets_default_user():
    tenant_id = uuid.uuid4()
    got_tenant, got_user = resolve_connection_identity(str(tenant_id), None)
    assert got_tenant == tenant_id
    assert got_user == uuid.UUID(settings.DEFAULT_USER_ID)


def test_resolve_rejects_invalid_tenant():
    got_tenant, _ = resolve_connection_identity("not-a-uuid", None)
    assert got_tenant is None
