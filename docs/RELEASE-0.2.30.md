# v0.2.30 local delivery candidate

This candidate follows v0.2.29 and includes the accepted ordinary-message and
structured-workflow recovery changes. Local source acceptance does not establish
publication, installation or encrypted operation of the final packaged binary.

## Behavior

- Post-ACK failure retains an unknown business outcome while authenticating the
  exact owner, child, lease, fence and persisted transition. Safe containment can
  release resources and durably abandon prepared output without replaying work.
- Publication and startup consumers share authenticated history. Remaining foreign
  work, live leases, invalid identity and incomplete cleanup still refuse recovery.
- Structured `workflow.v1` ingress uses explicit sender-to-agent role mappings and
  durable queue identity. Ordinary chat remains queue-free. Binding history permits
  authenticated same-session successors while preserving per-delivery identity.
- Exact duplicate workflow events preserve the winning reply context and have no
  additional admission, prompt or reply effect, including after terminal completion.

## Configuration and schema

Workflow access defaults to denied. Configure `transports.matrix.workflow_principals`
only for explicitly authorized senders and declared agents, as described in the
[configuration reference](CONFIGURATION.md). Chat/admin allowlists do not grant
workflow roles. Invalid hot reload retains the previous policy.

The binary embeds 28 migrations. Migration0027 permits authenticated workspace
deletion receipts for recovery-needed claims with exact released-lease evidence.
Migration0028 retains immutable per-delivery binding history while replacing the
lifetime session uniqueness constraint. It guards the old schema and copies rows
within the migration transaction; it does not mark unresolved work completed/reaped.
Dependencies and the original registry matrix-sdk0.13.0 are unchanged.

Schema26-to28 upgrade uses the existing embedded migration path for an eligible
native store. Existing production/test pairs need their exact stopped-owner,
discovery and schema preflight and a matched backup before any authorized upgrade.
Old schema26 binaries must refuse the newer ledger. There is no schema downgrade:
do not restore only an executable or mix business, device and crypto generations.
Never restore an old snapshot to erase or repeat effects accepted after it.

## Evidence and limitations

Accepted focused source checks cover ordinary fault/restart, workflow ingress and
duplicate behavior, queue binding/CAS and both workflow startup fault chains.
The latter demonstrate runtime2/runtime3 Ready, successful fenced successors,
truthful unknown original outcomes and zero-effect original-event redelivery.
Artifact readiness, installed version and actual encrypted use are separate checks.

One full workflow matrix returned6/7 exit101 before fault injection because initial
Ready encountered `previous-capture-expired` under the unchanged30-second owner
evidence window. A separate association recheck and independent application,
association and reader checks passed. The timing cause remains UNKNOWN; a retry
does not establish a clock/scheduling repair or exclude availability impact.
Final-binary startup observation must retain this limitation even if it passes.

Historical aggregate failures and formatting drift remain disclosed; no new
aggregate PASS, production deployment or new-artifact encrypted PASS is claimed.
