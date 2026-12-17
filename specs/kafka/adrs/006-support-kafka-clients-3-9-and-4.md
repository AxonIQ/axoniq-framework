# ADR-006: The connector supports kafka-clients 3.9 and 4.x

- Name: The connector supports kafka-clients 3.9 and 4.x
- Status: Proposed
- Date: 2026-12-17

## Context

Axon Framework supports Spring Boot 3. Spring Boot 3.5 manages kafka-clients 3.9. Requiring kafka-clients 4.x
would force every Spring Boot 3 user to override the version Boot manages, against the dependency management they
rely on.

The 3.9 and 4.x lines differ in a few APIs: some methods are deprecated in 4.x without a replacement in 3.9, and
the exception hierarchy differs.

## Decision

The connector uses only APIs that exist in both kafka-clients 3.9 and 4.x. A CI job runs the connector's tests
against 3.9, next to the default build against 4.x.

**Not chosen:**

- *Require kafka-clients 4.x.* Every Spring Boot 3 application would have to override the kafka-clients version Boot
  manages.

## Consequences

- The connector calls a few methods that are deprecated in 4.x, such as closing a consumer with a timeout.
- Exception handling names exception types explicitly, because the hierarchy differs between the lines.
- APIs new in 4.x cannot be used.
- Revisit, and drop 3.x, when Axon Framework ends Spring Boot 3 support.
