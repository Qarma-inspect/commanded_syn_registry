# Changelog

## Unreleased

- The adapter adds the node to each Commanded application's scope with
  `Commanded.Registration.SynRegistry.ConflictResolution` as the scope's syn
  event handler, and sets no other handler in syn.
- Breaking: a Commanded application fails to start with
  `{:scope_options_mismatch, scope, running_options}` when the node is
  already in its scope with another handler or with none, for example
  because syn's `scopes` key lists the scope by name. List the scope as
  `{scope, %{event_handler: Commanded.Registration.SynRegistry.ConflictResolution}}`,
  or leave it out.
- Breaking: `ConflictResolution.adapter_scope?/1` is removed. syn no longer
  sends the adapter's scopes to a syn event handler of your own, so delete
  the branch that passed them back to the adapter. Remove
  `Commanded.Registration.SynRegistry.ConflictResolution` from
  `config :syn, event_handler:` if you set it there. It no longer checks the
  scope, so it would decide conflicts in your own scopes: by the adapter's
  rule when both registrations carry `:started_at` in a metadata map, and
  otherwise by freeing the clashing name on both nodes and stopping both
  processes. `resolve_registry_conflict/4` and
  `on_process_unregistered/5` apply the adapter's rule to whatever scope
  they are called with.
- Requires a syn that takes an event handler per scope in
  `:syn.add_node_to_scopes/1`, merged into syn master as
  [ostinelli/syn#98](https://github.com/ostinelli/syn/pull/98) and not yet
  released. Until it is, this branch takes syn from
  [ostinelli/syn](https://github.com/ostinelli/syn) master at commit
  d772550.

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
