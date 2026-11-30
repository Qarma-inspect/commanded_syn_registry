# Changelog

## Unreleased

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
