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
  def acquire(name) do
    ensure_started(name)
    :ok = GenServer.call(global_name(name), :acquire, :infinity)
  end

  @doc """
  Releases a permit previously acquired with `acquire/1`.
  """
  def release(name) do
    GenServer.cast(global_name(name), :release)
  end

  @doc """
  Executes the given function with concurrency limit.

  Acquires a permit, executes the function, then releases. Handles exceptions safely.
  """
  def with_permit(name, fun) do
    acquire(name)

    try do
      fun.()
    after
      release(name)
    end
  end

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
    {:ok, %{name: name, max: max, current: 0, queue: :queue.new()}}
  end

  @impl true
  def handle_call(:acquire, _from, %{max: max, current: cur} = state) when cur < max do
    {:reply, :ok, %{state | current: cur + 1}}
  end

  def handle_call(:acquire, from, state) do
    {:noreply, %{state | queue: :queue.in(from, state.queue)}}
  end

  @impl true
  def handle_cast(:release, %{current: cur, queue: queue} = state) do
    case :queue.out(queue) do
      {{:value, from}, new_queue} ->
        GenServer.reply(from, :ok)
        {:noreply, %{state | queue: new_queue}}

      {:empty, _} ->
        {:noreply, %{state | current: cur - 1}}
    end
  end
end
