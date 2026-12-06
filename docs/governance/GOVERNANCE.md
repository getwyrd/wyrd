---
created: 17.06.2026 00:56
type: governance
status: ratified
tags:
  - governance
  - process
  - maintainers
---
# Governance — Wyrd addendum

> **Status: RATIFIED.** Wyrd is governed by the organization-wide
> [getwyrd governance](https://github.com/getwyrd/.github/blob/main/GOVERNANCE.md) and
> [Code of Conduct](https://github.com/getwyrd/.github/blob/main/CODE_OF_CONDUCT.md).
> They define the roles (Contributor, Associate, Maintainer, founding maintainer,
> emeritus), the architecture board, removal for cause and the amendment process. Wyrd's
> governance was ratified here on 17.06.2026 and moved to the organization in #1150. This
> addendum keeps only what is specific to Wyrd. Where it and the organization document
> disagree, the organization document wins.

## Wyrd's binding decisions

Wyrd's architecture board accepts and supersedes these decisions:

| Decision type | Process |
|---------------|---------|
| Architecture decision (ADR) | [ADR-0001](../design/adr/0001-record-architecture-decisions.md) lifecycle (Proposed → Accepted → Superseded), superseded per ADR-0038 |
| Enhancement proposal | [`../design/proposals/`](../design/proposals/README.md) (draft → accepted), per ADR-0037 |
| Specification version bump | `../design/specs/` (strict change process), per ADR-0037 |

A new feature enters through an enhancement proposal, so it is the board's decision, not
one maintainer's merge.

### Bootstrap acceptances and ADR-0001

Under ADR-0001, accepting an ADR is never a single maintainer's act. While the board has
fewer than three members, the chair (the founding maintainer) may make acceptance
decisions, and these are **provisional**: the board reviews and confirms them once it is
formed. If the chair's bootstrap acceptances were meant to be final instead, that would
be a true exception to ADR-0001. It would have to be enacted by a superseding ADR, not
by this addendum or the organization document.

## Licence and sign-off

Wyrd is licensed under Apache-2.0, and every commit carries a DCO sign-off
([ADR-0003](../design/adr/0003-apache-2-license-and-dco.md)).

## Amending this addendum

Changes are made by pull request to this repository and need the approval of all Wyrd
maintainers (unanimous). During bootstrap, with a single maintainer, that is the founding
maintainer's approval alone. Changes to the organization document follow its own
amendment rule.

## Contact

Questions or concerns about governance, conduct or project policy:
**policy@getwyrd.dev**.
