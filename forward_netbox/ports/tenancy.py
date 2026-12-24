# Tenant scoping as the adapters reach it. The composition root registers the
# use-case implementation at start-up.
from ._slot import Slot

__all__ = ["tenancy", "tenant_scope"]

tenancy = Slot("tenancy")
# What a sync may see, take and delete (`utilities.tenant_scope`).
tenant_scope = Slot("tenant_scope")
