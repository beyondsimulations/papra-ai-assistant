"""Tag-based mail routing from recipient `+alias` and subject `[tag]`/`#tag`."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from email import policy
from email.parser import HeaderParser

from papra_suite.store import ROUTING_TAG_PATTERN, Org, RoutingRule

_SUBJECT_TAG_RE = re.compile(
    r"\[([A-Za-z0-9][A-Za-z0-9_-]{0,31})\]"
    r"|(?:^|[\s(\[])#([A-Za-z0-9][A-Za-z0-9_-]{0,31})(?=$|[\s)\].,;:!?])"
)


def extract_message_tags(
    subject: str | None,
    recipient_headers: Sequence[str],
) -> list[str]:
    """Extract unique normalized lowercase routing tags in discovery order.

    Inspects `+subaddress` tags from recipient headers (`To`, `Delivered-To`,
    `X-Original-To`) first, then bracketed `[tag]` and standalone `#tag` tokens
    from the decoded Subject header.
    """
    seen: set[str] = set()
    tags: list[str] = []

    def _add(candidate: str) -> None:
        normalized = candidate.lower()
        if normalized not in seen and ROUTING_TAG_PATTERN.fullmatch(normalized):
            seen.add(normalized)
            tags.append(normalized)

    if recipient_headers:
        unfolded = [re.sub(r"\r?\n[ \t]+", " ", str(header)) for header in recipient_headers]
        for header in unfolded:
            structured = HeaderParser(policy=policy.default).parsestr(f"To: {header}\n\n")["To"]
            if structured.defects:
                continue
            for address in structured.addresses:
                addr = address.addr_spec
                if "@" not in addr or "=?" in addr:
                    continue
                local, _at, _domain = addr.rpartition("@")
                _user, plus, sub = local.partition("+")
                if plus:
                    _add(sub)

    if subject:
        for match in _SUBJECT_TAG_RE.finditer(subject):
            token = match.group(1) or match.group(2)
            if token:
                _add(token)

    return tags


def resolve_target_org(
    default_org: Org,
    *,
    subject: str | None,
    recipient_headers: Sequence[str],
    rules: Sequence[RoutingRule],
    orgs_by_id: Mapping[str, Org],
) -> tuple[Org, str | None, bool]:
    """Resolve the target organisation for a message.

    Returns `(target_org, matched_tag, ambiguous)`:
    - Exactly one distinct matched organisation -> `(that_org, first_matched_tag, False)`
    - Zero matched organisations -> `(default_org, None, False)`
    - Two or more distinct matched organisations -> `(default_org, None, True)`
    """
    tag_to_org = {
        rule.tag: orgs_by_id[rule.org_id]
        for rule in rules
        if rule.org_id in orgs_by_id
    }
    if not tag_to_org:
        return default_org, None, False

    tags = extract_message_tags(subject, recipient_headers)
    matched = [(tag, tag_to_org[tag]) for tag in tags if tag in tag_to_org]
    if not matched:
        return default_org, None, False

    distinct_orgs: dict[str, Org] = {}
    for _tag, org in matched:
        distinct_orgs.setdefault(org.id, org)

    if len(distinct_orgs) == 1:
        return next(iter(distinct_orgs.values())), matched[0][0], False
    return default_org, None, True
