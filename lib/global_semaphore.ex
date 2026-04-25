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
  """
  def release(name_or_tuple) do
    {name, _priority} = parse(name_or_tuple)
    GenServer.cast(global_name(name), :release)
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
    {:ok, %{name: name, max: max, current: 0, queues: %{}}}
  end

  @impl true
  def handle_call({:acquire, _priority}, _from, %{max: max, current: cur} = state)
      when cur < max do
    {:reply, :ok, %{state | current: cur + 1}}
  end

  def handle_call({:acquire, priority}, from, %{queues: queues} = state) do
    queue = Map.get(queues, priority, :queue.new())
    new_queues = Map.put(queues, priority, :queue.in(from, queue))
    {:noreply, %{state | queues: new_queues}}
  end

  @impl true
  def handle_cast(:release, %{current: cur, queues: queues} = state) do
    case dequeue(queues) do
      {from, new_queues} ->
        GenServer.reply(from, :ok)
        {:noreply, %{state | queues: new_queues}}

      :empty ->
        {:noreply, %{state | current: cur - 1}}
    end
  end

  # 낮은 priority 숫자 = 높은 우선순위 (먼저 dequeue)
  defp dequeue(queues) do
    queues
    |> Map.keys()
    |> Enum.sort()
    |> Enum.find_value(:empty, fn priority ->
      case :queue.out(Map.fetch!(queues, priority)) do
        {{:value, from}, new_queue} ->
          new_queues =
            if :queue.is_empty(new_queue) do
              Map.delete(queues, priority)
            else
              Map.put(queues, priority, new_queue)
            end

          {from, new_queues}

        {:empty, _} ->
          nil
      end
    end)
  end
end
