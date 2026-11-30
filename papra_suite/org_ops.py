"""Explicit local organisation registration shared by CLI and future dashboard."""
from papra_suite.mailbox_ops import (
    OnboardingError as OrganisationRegistrationError,
)
from papra_suite.mailbox_ops import (
    check_organisation_access,
    register_secrets,
    resolve_organisation,
)
from papra_suite.store import Store


async def register_organisation(store: Store, config, *, papra_org_id: str,
                                name: str) -> str:
    """Opt in one existing Papra org to discovery, with no mailbox or activation.

    A repeated registration must match the persisted name, including when another
    registration won the insert race. create_org's INSERT OR IGNORE never renames.
    """
    try:
        register_secrets(store, config)
        if name is None:
            raise OrganisationRegistrationError("organisation_name_required")
        resolve_organisation(store, papra_org_id, name)
        await check_organisation_access(config, papra_org_id)
        org_id = store.create_org(papra_org_id=papra_org_id, name=name)
        if store.get_org(org_id).name != name:
            raise OrganisationRegistrationError("organisation_name_conflict")
        return org_id
    except OrganisationRegistrationError:
        raise
    except Exception:
        raise OrganisationRegistrationError("organisation_registration_failed") from None
