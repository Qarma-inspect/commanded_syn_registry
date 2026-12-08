# Changelog

## Unreleased

- The adapter adds the node to each Commanded application's scope with
  `Commanded.Registration.SynRegistry.ConflictResolution` as the scope's syn
  event handler, and sets no other handler in syn.
- Breaking: a Commanded application fails to start with
  `{:scope_options_mismatch, scope, running_options}` when its scope was
  added to syn before the adapter added it, for example through syn's
  `scopes` key.
- Breaking: `ConflictResolution.adapter_scope?/1` is removed. syn no longer
  sends the callbacks of the adapter's scopes to a syn event handler of your
  own. Remove `Commanded.Registration.SynRegistry.ConflictResolution` from
  `config :syn, event_handler:` if you set it there: left there, it applies
  the adapter's rule to your own scopes.
- Requires `syn` 3.6 or later within 3.x. syn 3.6 takes an event handler
  per scope in `:syn.add_node_to_scopes/1`
  ([ostinelli/syn#98](https://github.com/ostinelli/syn/pull/98)).

### Upgrading a running cluster

syn 3.5 changed the protocol its nodes speak, so a node on syn 3.4 and a
node on syn 3.5 or later do not sync (see "Upgrading to 3.5 from an earlier
version" in [syn's README](https://github.com/ostinelli/syn/blob/3.6.0/README.md)).
A cluster upgraded from syn 3.4 node by node runs two registries until its
last node on syn 3.4 stops, and each side runs its own copy of every event
handler and process manager and may run its own process for an aggregate.

With Commanded's adapter for the PostgreSQL EventStore the cluster can still
be upgraded node by node: a duplicate event handler or process manager gets
no events, and the write of a duplicate aggregate fails and is retried, as
the README explains under
[What the PostgreSQL event store does about duplicates](README.md#what-the-postgresql-event-store-does-about-duplicates).
Other event store adapters may differ; with them, stop every node before the
first upgraded node starts.

## v0.1.1

- Requires `commanded` 1.4.12 or later within 1.x. Commanded 1.4.12 leaves a
  dispatching event handler out of the strong consistency wait by name as
  well as by pid. With this adapter, a handler with `consistency: :strong`
  that dispatches a command with `consistency: :strong` to its own
  application from the handler process, in `handle/2` for example, no
  longer waits for its own acknowledgement, which made the dispatch fail
  with `{:error, :consistency_timeout}`.

## v0.1.0

Initial release.

- `Commanded.Registration.SynRegistry`, a Commanded registry adapter that
  keeps the names of aggregates, event handlers and process managers in syn,
  one scope per Commanded application.
- Each event handler and process manager runs on one node of the cluster at
  a time. The other nodes proxy it and take it over when its node stops or
  is lost; its own exits reach the supervisors on every node.
- When a network partition heals and a name turns up on two nodes, the older
  registration keeps it.
- Requires Elixir 1.15 or later, OTP 26 or later, `commanded` 1.4.11 or later
  within 1.x and `syn` 3.4.2 or later within 3.x. Tested on Elixir 1.15 to
  1.20 and OTP 26 to 29.
