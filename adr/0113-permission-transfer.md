# ADR 0113 – Permission transfer for existing accounts

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Extend [offline definitions](0112-topology-definitions.md) with the
[resource and topic permission records](https://github.com/rabbitmq/rabbitmq-server/blob/main/deps/rabbit/src/rabbit_definitions.erl#L799-L814)
used by RabbitMQ. Match accounts and vhosts by exact name. The destination
administrator is responsible for matching identities across installations.
Never select credentials or import users through these sections.

Export source expressions only. Recompile them with the same offline
compiler as the account commands and check that they match the stored
programs before emitting any JSON. Reject a mismatch. Import recompiles
all expressions and rejects unknown fields, including supplied programs.
Budget ten seconds for each document conversion in addition to the stream
and database deadlines. Each compilation retains the bounds in
[ADR 0044](0044-resource-permissions.md).

Lock the destination user and grant in the import transaction. Add missing
resource grants before [topic rules](0045-topic-permissions.md). A topic
rule requires a grant but can precede its exchange. Repeated identical
entries leave the grant revision unchanged. Adding a rule to an existing
grant invokes the normal revision trigger. Reject a conflicting expression
or program, an unknown account or any rule outside the existing limits.
Omitted rules remain in force. Changes become visible together at commit.

## Verification

PostgreSQL tests revoke and restore grants, check stable revisions on
replay and compare exports across failed imports. They check expression
and program divergence, denied channels and links, and successful
delivery over both protocol versions.
