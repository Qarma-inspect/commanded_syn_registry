defmodule Commanded.Registration.SynRegistryScopeOptionsTest do
  use ExUnit.Case, async: false

  alias Commanded.Registration.SynRegistry
  alias Commanded.Registration.SynRegistry.ConflictResolution

  @adapter_scope_options %{event_handler: ConflictResolution}

  describe "a scope the host added before the adapter" do
    test "by name alone stops the Commanded application from starting" do
      application = __MODULE__.NamedFirstApp
      peer = start_syn_peer("named_first")
      :ok = :peer.call(peer, :syn, :add_node_to_scopes, [[application]])
      define_application(peer, application)

      assert {:error, reason} = start_application(peer, application)

      assert inspect(reason) =~ "scope_options_mismatch"
      assert inspect(reason) =~ inspect(application)
    end

    test "with another event handler stops the Commanded application from starting" do
      application = __MODULE__.OtherHandlerFirstApp
      host_event_handler = __MODULE__.HostEventHandler
      peer = start_syn_peer("other_handler_first")
      define_host_event_handler(peer, host_event_handler)
      :ok = :peer.call(peer, :syn, :add_node_to_scopes, [[{application, %{event_handler: host_event_handler}}]])
      define_application(peer, application)

      assert {:error, reason} = start_application(peer, application)

      assert inspect(reason) =~ "scope_options_mismatch"
      assert inspect(reason) =~ inspect(host_event_handler)
    end
  end

  describe "syn's scopes configuration key" do
    test "listing the adapter's scope by name makes the adapter raise scope_options_mismatch" do
      scope = __MODULE__.ConfiguredByName
      peer = start_peer("configured_by_name")

      :ok = :peer.call(peer, Application, :put_env, [:syn, :scopes, [scope]])
      {:ok, _started} = :peer.call(peer, Application, :ensure_all_started, [:syn])

      error = assert_raise ErlangError, fn -> :peer.call(peer, SynRegistry, :child_spec, [scope, []]) end

      assert error.original == {:scope_options_mismatch, scope, %{}}
    end

    test "listing the adapter's scope with the adapter's event handler lets the adapter add it" do
      scope = __MODULE__.ConfiguredWithHandler
      peer = start_peer("configured_with_handler")

      :ok = :peer.call(peer, Application, :put_env, [:syn, :scopes, [{scope, @adapter_scope_options}]])
      {:ok, _started} = :peer.call(peer, Application, :ensure_all_started, [:syn])

      assert {:ok, [], _adapter_meta} = :peer.call(peer, SynRegistry, :child_spec, [scope, []])

      assert running_scope_options(peer, scope) == {:ok, @adapter_scope_options}
    end
  end

  describe "a scope the adapter added" do
    test "keeps the adapter's event handler after the syn application restarts" do
      scope = __MODULE__.AddedByAdapter
      peer = start_syn_peer("added_by_adapter")

      {:ok, [], _adapter_meta} = :peer.call(peer, SynRegistry, :child_spec, [scope, []])

      :ok = :peer.call(peer, Application, :stop, [:syn])
      {:ok, _started} = :peer.call(peer, Application, :ensure_all_started, [:syn])

      assert running_scope_options(peer, scope) == {:ok, @adapter_scope_options}
    end
  end

  # The peer is a node of its own, so that a test can start syn on it with the
  # host's configuration and restart syn without touching the test node.
  defp start_peer(suffix) do
    name = :"syn_scope_options_#{suffix}_#{System.unique_integer([:positive])}"
    code_paths = Enum.flat_map(:code.get_path(), fn directory -> [~c"-pa", directory] end)
    peer_options = %{name: name, host: ~c"127.0.0.1", longnames: true, connection: :standard_io, args: code_paths}

    {:ok, peer, _node} = :peer.start_link(peer_options)
    :ok = :peer.call(peer, :logger, :set_primary_config, [:level, :critical])

    peer
  end

  defp start_syn_peer(suffix) do
    peer = start_peer(suffix)
    {:ok, _started} = :peer.call(peer, Application, :ensure_all_started, [:syn])

    peer
  end

  # The modules of the tests exist only on the test node, so a peer compiles its own.
  defp define_host_event_handler(peer, module) do
    quoted =
      quote do
        defmodule unquote(module) do
          @behaviour :syn_event_handler
        end
      end

    define_on_peer(peer, quoted)
  end

  defp define_application(peer, module) do
    quoted =
      quote do
        defmodule unquote(module) do
          use Commanded.Application,
            otp_app: :commanded_syn_registry,
            event_store: [adapter: Commanded.EventStore.Adapters.InMemory],
            registry: [adapter: SynRegistry, failover_delay_range: {0, 0}]
        end
      end

    define_on_peer(peer, quoted)
  end

  # The call runs in a process that the failing application would take down with its exit signal.
  defp start_application(peer, module) do
    {:ok, _started} = :peer.call(peer, Application, :ensure_all_started, [:commanded])

    quoted =
      quote do
        Process.flag(:trap_exit, true)
        unquote(module).start_link()
      end

    {result, _binding} = :peer.call(peer, Code, :eval_quoted, [quoted])

    result
  end

  defp define_on_peer(peer, quoted) do
    {:ok, _started} = :peer.call(peer, Application, :ensure_all_started, [:elixir])

    :peer.call(peer, Code, :eval_quoted, [quoted])
  end

  # syn runs each scope under a child with the id {:syn_scope_sup, scope}, started with the scope's options.
  defp running_scope_options(peer, scope) do
    case :peer.call(peer, :supervisor, :get_childspec, [:syn_sup, {:syn_scope_sup, scope}]) do
      {:ok, %{start: {_module, _function, [^scope, options]}}} -> {:ok, options}
      {:error, :not_found} -> :not_running
    end
  end
end
