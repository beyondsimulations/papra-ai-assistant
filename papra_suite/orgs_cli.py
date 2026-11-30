"""Explicit metadata-only opt-in; never enumerate or enrol all remote orgs."""
import asyncio

from papra_suite.logging_setup import SECRET_REGISTRY, register_config_secrets
from papra_suite.org_ops import OrganisationRegistrationError, register_organisation
from papra_suite.store import Store


def add_subparser(sub) -> None:
    parser = sub.add_parser("orgs", help="explicit local Papra organisation mappings")
    commands = parser.add_subparsers(dest="orgs_command", required=True)
    add = commands.add_parser("add", help="validate metadata access and register without a mailbox")
    add.add_argument("--papra-org-id", required=True)
    add.add_argument("--name", required=True,
                     help="local name; must match on repeat, never renames")
    add.add_argument("--json", action="store_true")


def run_orgs(config, args) -> int:
    from papra_suite.__main__ import _dump_json, _render_event_value

    register_config_secrets(config)
    store = None
    try:
        store = Store(config.data_dir / "state.db")
        store.migrate()
        org_id = asyncio.run(register_organisation(
            store, config, papra_org_id=args.papra_org_id, name=args.name))
        org = store.get_org(org_id)
        # Redact full values before bounding: a truncated secret is still a leak.
        payload = {key: SECRET_REGISTRY.redact(value)[:500] for key, value in {
            "org_id": org.id, "papra_org_id": org.papra_org_id, "name": org.name}.items()}
    except OrganisationRegistrationError as error:
        payload = {"error": str(error)}
    except Exception:
        payload = {"error": "organisation_registration_failed"}
    finally:
        if store is not None:
            store.close()
    if args.json:
        print(_dump_json(payload))
    else:
        print("\t".join(f"{key}={_render_event_value(value)}" for key, value in payload.items()))
    return 2 if "error" in payload else 0
