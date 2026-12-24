from forward_netbox import model_hooks
from forward_netbox.choices import ForwardSourceDeploymentChoices
from forward_netbox.models import ForwardSource


def build_validation_org_query_source(
    *,
    source_name: str,
    url: str,
    username: str,
    password: str,
    network_id: str,
    existing_source: ForwardSource | None = None,
) -> ForwardSource:
    existing_parameters = dict(getattr(existing_source, "parameters", {}) or {})
    source_type = (
        existing_source.type
        if existing_source is not None
        else (
            ForwardSourceDeploymentChoices.SAAS
            if (url or "https://fwd.app").rstrip("/") == "https://fwd.app"
            else ForwardSourceDeploymentChoices.CUSTOM
        )
    )
    parameters = dict(existing_parameters)
    parameters.update(
        {
            "username": username,
            # The client accepts only an encrypted credential, and this source is
            # never saved, so `ForwardSource.save` cannot encrypt it.
            "password": model_hooks.get().encrypt_secret(password),
            "network_id": network_id,
            "verify": parameters.get("verify", True),
        }
    )
    return ForwardSource(
        name=source_name,
        type=source_type,
        url=(url or getattr(existing_source, "url", "") or "https://fwd.app").rstrip(
            "/"
        ),
        parameters=parameters,
    )
