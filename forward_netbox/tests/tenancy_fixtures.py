# The tenant the tests' sources belong to.
from tenancy.models import Tenant


def default_tenant():
    tenant, _ = Tenant.objects.get_or_create(
        slug="forward-test", defaults={"name": "Forward test"}
    )
    return tenant
