# ADR-005: A KafkaConnector is a root-level configuration enhancer that owns its Kafka clients

- Name: A KafkaConnector is a root-level configuration enhancer that owns its Kafka clients
- Status: Accepted
- Date: 2026-12-17
- See also: [ADR-004](./004-explicit-sinks-and-transactional-publishing.md) — sinks and exposures

## Context

Axon Framework 5 configures applications through a `ComponentRegistry`. Components can be registered at the root,
or inside a `Module`. A module sees its parent's components, but the parent and sibling modules cannot resolve a
module's components, and no API registers a component from inside a module into its parent. Decorators registered
at the root, such as tracing and event transformations, apply to root components and to components inside modules.
Framework modules that must be usable from elsewhere, such as command handling modules, register into a shared root
component, like the command bus, rather than exposing components of their own.

Event processors find their sources by name, wherever they are configured. Some applications talk to more than one
Kafka cluster.

## Decision

### 1. The connector registers its sinks and sources at the root of the configuration

`KafkaConnector` is a `ConfigurationEnhancer`. It registers each sink and source as a named `EventSink`,
`StreamableEventSource` or `SubscribableEventSource` component at the root. A convenience registration method
replaces an explicit `registerEnhancer` call.

**Not chosen:**

- *Make the connector a `Module`.* Its sinks and sources would be visible only inside the module, so processors and
  handlers configured elsewhere could not find them by name. The framework offers no supported way for a module to
  register components at the root; reaching into the root registry from a module happens after the root's
  decorators have run, so tracing and event transformations would silently not apply.
- *Guide configuration through phases, as modules do.* The inputs a sink or source requires (name, topics, group) are
  already method arguments, so phases would add steps without preventing mistakes.

### 2. Each connector owns its client settings and codec

An application can define several connectors, for example one per cluster, each with its own client settings and
`KafkaEventCodec`. A connector created without settings uses the `KafkaClientFactory` component the application
registers. Sink and source names are unique across all connectors.

### 3. Sink and source configurations use Axon Framework 5's fluent style

Configurations are immutable. Settings use prefix-less methods, such as `confirmationMode(...)`, that validate their
argument and return a modified copy, and the getters of the same names read the settings. They are customized through a
`(Configuration, configuration) -> configuration` function, like event processor configurations. There are no
Axon Framework 4-style builders and no final `build()` step. Invalid configuration raises an
`AxonConfigurationException`.

## Consequences

- Sinks and sources behave like any other root component: any processor can use them, and decorators apply.
- All connectors share one namespace for sink and source names; a clash fails at startup.
- Connectors to different clusters need explicit client settings each.
- Users of event processor configuration recognize the style; users of the Axon Framework 4 builders must adapt.
