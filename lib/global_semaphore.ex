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
  Acquires a permit, blocking until one is available.

  Must be paired with `release/1`. Prefer `with_permit/2` for automatic release.
  """
  def acquire(name_or_tuple) do
    {name, priority} = parse(name_or_tuple)
    ensure_started(name)
    :ok = GenServer.call(global_name(name), {:acquire, priority}, :infinity)
  end

  @doc """
  Releases a permit previously acquired with `acquire/1`.

  Must be called from the process that acquired the permit.
  """
  def release(name_or_tuple) do
    {name, _priority} = parse(name_or_tuple)
    GenServer.cast(global_name(name), {:release, self()})
  end

  @doc """
  Executes the given function with concurrency limit.

  Acquires a permit, executes the function, then releases. Handles exceptions safely.
  """
  def with_permit(name_or_tuple, fun) do
    acquire(name_or_tuple)

    try do
      fun.()
    after
      release(name_or_tuple)
    end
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
    {:ok, %{name: name, max: max, current: 0, holders: %{}, queues: %{}}}
  end

  @impl true
  def handle_call({:acquire, _priority}, from, %{max: max, current: current} = state)
      when current < max do
    monitor_ref = monitor_caller(from)
    holders = Map.put(state.holders, monitor_ref, caller_pid(from))

    {:reply, :ok, %{state | current: current + 1, holders: holders}}
  end

  def handle_call({:acquire, priority}, from, %{queues: queues} = state) do
    queue = Map.get(queues, priority, :queue.new())
    waiter = %{from: from, monitor_ref: monitor_caller(from)}
    new_queues = Map.put(queues, priority, :queue.in(waiter, queue))
    {:noreply, %{state | queues: new_queues}}
  end

  @impl true
  def handle_cast({:release, caller_pid}, state) do
    case pop_holder(state.holders, caller_pid) do
      {{monitor_ref, _holder_pid}, holders} ->
        Process.demonitor(monitor_ref, [:flush])
        {:noreply, release_permit(%{state | holders: holders})}

      :empty ->
        {:noreply, state}
    end
  end

  @impl true
  def handle_info({:DOWN, monitor_ref, :process, _pid, _reason}, state) do
    case Map.pop(state.holders, monitor_ref) do
      {nil, _holders} ->
        {:noreply, remove_waiter(state, monitor_ref)}

      {_holder_pid, holders} ->
        {:noreply, release_permit(%{state | holders: holders})}
    end
  end

  defp monitor_caller(from), do: from |> caller_pid() |> Process.monitor()
  defp caller_pid({pid, _tag}), do: pid

  defp pop_holder(holders, caller_pid) do
    case Enum.find(holders, fn {_monitor_ref, holder_pid} -> holder_pid == caller_pid end) do
      nil ->
        :empty

      holder ->
        {holder, Map.delete(holders, elem(holder, 0))}
    end
  end

  defp release_permit(%{current: current, holders: holders, queues: queues} = state) do
    case dequeue(queues) do
      {waiter, new_queues} ->
        GenServer.reply(waiter.from, :ok)

        %{
          state
          | holders: Map.put(holders, waiter.monitor_ref, caller_pid(waiter.from)),
            queues: new_queues
        }

      :empty ->
        %{state | current: current - 1}
    end
  end

  defp remove_waiter(%{queues: queues} = state, monitor_ref) do
    new_queues =
      queues
      |> Enum.reduce(%{}, fn {priority, queue}, acc ->
        new_queue =
          queue
          |> :queue.to_list()
          |> Enum.reject(&(&1.monitor_ref == monitor_ref))
          |> :queue.from_list()

        if :queue.is_empty(new_queue) do
          acc
        else
          Map.put(acc, priority, new_queue)
        end
      end)

    %{state | queues: new_queues}
  end

  # 낮은 priority 숫자 = 높은 우선순위 (먼저 dequeue)
  defp dequeue(queues) do
    queues
    |> Map.keys()
    |> Enum.sort()
    |> Enum.find_value(:empty, fn priority ->
      case :queue.out(Map.fetch!(queues, priority)) do
        {{:value, waiter}, new_queue} ->
          new_queues =
            if :queue.is_empty(new_queue) do
              Map.delete(queues, priority)
            else
              Map.put(queues, priority, new_queue)
            end

          {waiter, new_queues}

        {:empty, _} ->
          nil
      end
    end)
  end
end
