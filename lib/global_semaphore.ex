defmodule GlobalSemaphore do
  use GenServer

  @moduledoc """
  Cluster-wide semaphore using Erlang's `:global` module.

  Creates a singleton GenServer per name that limits concurrency across all nodes in the cluster.
  Each semaphore name operates independently, allowing different limits for different resources.

  ## Configuration

      config :global_semaphore, :limits,
        pdf_api: 3,
        email_api: 5,
        payment_api: 2

  ## Usage

      GlobalSemaphore.with_permit(:pdf_api, fn ->
        # Only 3 concurrent executions allowed cluster-wide
      end)

      # Priority (lower number = higher priority, default 5)
      GlobalSemaphore.with_permit({:pdf_api, 1}, fn -> ... end)   # high
      GlobalSemaphore.with_permit({:pdf_api, 5}, fn -> ... end)   # normal (default)
      GlobalSemaphore.with_permit({:pdf_api, 10}, fn -> ... end)  # low

  ## Introspection

      GlobalSemaphore.list_names()
      #=> [:pdf_api]

      GlobalSemaphore.status(:pdf_api)
      #=> %{
      #     name: :pdf_api,
      #     max: 3,
      #     holders: [%{pid: pid, node: :node1, acquired_at: ~U[...]}],
      #     waiters: [%{pid: pid, node: :node2, priority: 5, enqueued_at: ~U[...]}]
      #   }
  """

  # Client API

  def child_spec(name) do
    %{
      id: {__MODULE__, name},
      start: {__MODULE__, :start_link, [name]},
      restart: :transient
    }
  end

  def start_link(name) do
    GenServer.start_link(__MODULE__, name, name: global_name(name))
  end

  @doc """
  Executes the given function with concurrency limit.

  Acquires a permit, executes the function, then releases. Handles exceptions safely.
  """
  @spec with_permit(term() | {term(), integer()}, (-> result)) :: result when result: term()
  def with_permit(name_or_tuple, fun) do
    {name, priority} = parse(name_or_tuple)
    monitor_ref = acquire(name, priority)

    try do
      fun.()
    after
      release(name, monitor_ref)
    end
  end

  @doc """
  Returns the names of all semaphores currently running in the cluster.
  """
  @spec list_names() :: [term()]
  def list_names do
    for {__MODULE__, name} <- :global.registered_names(), do: name
  end

  @doc """
  Returns the current status of the semaphore with the given name.

  Returns `nil` if no semaphore with that name is running.

  Holders are sorted by `acquired_at` and waiters are in grant order.
  """
  @spec status(term()) ::
          %{name: term(), max: non_neg_integer(), holders: [map()], waiters: [map()]} | nil
  def status(name) do
    case :global.whereis_name({__MODULE__, name}) do
      :undefined ->
        nil

      pid ->
        try do
          GenServer.call(pid, :status)
        catch
          # The semaphore may terminate between whereis_name and the call.
          :exit, _reason -> nil
        end
    end
  end

  @doc """
  Returns the status of all semaphores currently running in the cluster.
  """
  @spec status_all() :: [map()]
  def status_all do
    list_names()
    |> Enum.flat_map(fn name ->
      case status(name) do
        nil -> []
        status -> [status]
      end
    end)
  end

  defp acquire(name, priority) do
    ensure_started(name)
    GenServer.call(global_name(name), {:acquire, priority}, :infinity)
  end

  defp release(name, monitor_ref) do
    GenServer.cast(global_name(name), {:release, monitor_ref})
  end

  defp parse({name, priority}), do: {name, priority}
  defp parse(name), do: {name, 5}

  defp global_name(name), do: {:global, {__MODULE__, name}}

  defp ensure_started(name) do
    case :global.whereis_name({__MODULE__, name}) do
      :undefined ->
        case DynamicSupervisor.start_child(GlobalSemaphore.DynamicSupervisor, child_spec(name)) do
          {:ok, _pid} -> :ok
          {:error, {:already_started, _pid}} -> :ok
        end

      _pid ->
        :ok
    end
  end

  defp max_concurrency(name) do
    config = Application.get_env(:global_semaphore, :limits, [])
    Keyword.fetch!(config, name)
  end

  # Server Callbacks

  @impl true
  def init(name) do
    max = max_concurrency(name)

    {:ok,
     %{
       name: name,
       max: max,
       holders: %{},
       waiters: %{},
       waiter_order: :gb_sets.empty(),
       next_seq: 0
     }}
  end

  @impl true
  def handle_call({:acquire, _priority}, from, %{max: max, holders: holders} = state)
      when map_size(holders) < max do
    monitor_ref = monitor_caller(from)
    holders = Map.put(holders, monitor_ref, new_holder(from))

    {:reply, monitor_ref, %{state | holders: holders}}
  end

  def handle_call({:acquire, priority}, from, state) do
    monitor_ref = monitor_caller(from)
    queue_key = {priority, state.next_seq, monitor_ref}

    waiter = %{
      from: from,
      queue_key: queue_key,
      priority: priority,
      enqueued_at: DateTime.utc_now()
    }

    waiters = Map.put(state.waiters, monitor_ref, waiter)
    waiter_order = :gb_sets.add(queue_key, state.waiter_order)

    {:noreply,
     %{state | waiters: waiters, waiter_order: waiter_order, next_seq: state.next_seq + 1}}
  end

  def handle_call(:status, _from, state) do
    holders =
      state.holders
      |> Map.values()
      |> Enum.sort_by(& &1.acquired_at, DateTime)
      |> Enum.map(fn holder -> Map.put(holder, :node, node(holder.pid)) end)

    waiters =
      state.waiter_order
      |> :gb_sets.to_list()
      |> Enum.map(fn {_priority, _seq, monitor_ref} ->
        waiter = Map.fetch!(state.waiters, monitor_ref)
        pid = caller_pid(waiter.from)

        %{pid: pid, node: node(pid), priority: waiter.priority, enqueued_at: waiter.enqueued_at}
      end)

    status = %{name: state.name, max: state.max, holders: holders, waiters: waiters}

    {:reply, status, state}
  end

  @impl true
  def handle_cast({:release, monitor_ref}, state) do
    case Map.pop(state.holders, monitor_ref) do
      {nil, _holders} ->
        {:noreply, state}

      {%{} = _holder, holders} ->
        Process.demonitor(monitor_ref, [:flush])
        {:noreply, grant_next_waiter(%{state | holders: holders})}
    end
  end

  @impl true
  def handle_info({:DOWN, monitor_ref, :process, _pid, _reason}, state) do
    case Map.pop(state.holders, monitor_ref) do
      {nil, _holders} ->
        {:noreply, remove_waiter(state, monitor_ref)}

      {%{} = _holder, holders} ->
        {:noreply, grant_next_waiter(%{state | holders: holders})}
    end
  end

  defp monitor_caller(from), do: from |> caller_pid() |> Process.monitor()
  defp caller_pid({pid, _tag}), do: pid

  defp new_holder(from) do
    %{pid: caller_pid(from), acquired_at: DateTime.utc_now()}
  end

  defp grant_next_waiter(%{waiter_order: waiter_order} = state) do
    case :gb_sets.is_empty(waiter_order) do
      false ->
        {{_priority, _seq, monitor_ref}, waiter_order} =
          :gb_sets.take_smallest(waiter_order)

        {waiter, waiters} = Map.pop!(state.waiters, monitor_ref)
        GenServer.reply(waiter.from, monitor_ref)

        %{
          state
          | holders: Map.put(state.holders, monitor_ref, new_holder(waiter.from)),
            waiters: waiters,
            waiter_order: waiter_order
        }

      true ->
        state
    end
  end

  defp remove_waiter(state, monitor_ref) do
    case Map.pop(state.waiters, monitor_ref) do
      {nil, _waiters} ->
        state

      {%{queue_key: queue_key}, waiters} ->
        %{
          state
          | waiters: waiters,
            waiter_order: :gb_sets.delete(queue_key, state.waiter_order)
        }
    end
  end
end
