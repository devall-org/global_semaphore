defmodule GlobalSemaphoreTest do
  use ExUnit.Case

  @semaphore_name :test_semaphore

  setup do
    Application.put_env(:global_semaphore, :limits, [{@semaphore_name, 2}])

    case :global.whereis_name({GlobalSemaphore, @semaphore_name}) do
      :undefined -> :ok
      pid -> GenServer.stop(pid)
    end

    :ok
  end

  test "executes immediately within concurrency limit" do
    result =
      GlobalSemaphore.with_permit(@semaphore_name, fn ->
        :done
      end)

    assert result == :done
  end

  test "releases the permit after the function returns" do
    GlobalSemaphore.with_permit(@semaphore_name, fn -> :done end)

    semaphore_pid = :global.whereis_name({GlobalSemaphore, @semaphore_name})
    state = :sys.get_state(semaphore_pid)

    assert map_size(state.holders) == 0
  end

  test "waits when no permits are available" do
    test_pid = self()

    holders =
      for holder_num <- 1..2 do
        Task.async(fn ->
          GlobalSemaphore.with_permit(@semaphore_name, fn ->
            send(test_pid, {:holder_started, holder_num})
            receive(do: (:release -> :ok))
          end)
        end)
      end

    assert_receive {:holder_started, _holder_num}, 1000
    assert_receive {:holder_started, _holder_num}, 1000

    waiter =
      Task.async(fn ->
        send(test_pid, :waiting)
        GlobalSemaphore.with_permit(@semaphore_name, fn -> send(test_pid, :acquired) end)
      end)

    assert_receive :waiting, 100
    refute_receive :acquired, 100

    [first_holder, second_holder] = holders
    send(first_holder.pid, :release)
    Task.await(first_holder)

    assert_receive :acquired, 1000
    Task.await(waiter)

    send(second_holder.pid, :release)
    Task.await(second_holder)
  end

  test "limits concurrency to max value" do
    test_pid = self()

    task1 =
      Task.async(fn ->
        GlobalSemaphore.with_permit(@semaphore_name, fn ->
          send(test_pid, {:started, 1})
          receive(do: (:release -> :done))
        end)
      end)

    task2 =
      Task.async(fn ->
        GlobalSemaphore.with_permit(@semaphore_name, fn ->
          send(test_pid, {:started, 2})
          receive(do: (:release -> :done))
        end)
      end)

    assert_receive {:started, _}, 1000
    assert_receive {:started, _}, 1000

    task3 =
      Task.async(fn ->
        GlobalSemaphore.with_permit(@semaphore_name, fn ->
          send(test_pid, {:started, 3})
          :done
        end)
      end)

    refute_receive {:started, 3}, 100

    send(task1.pid, :release)
    Task.await(task1)

    assert_receive {:started, 3}, 1000

    send(task2.pid, :release)
    Task.await(task2)
    Task.await(task3)
  end

  test "priority: higher priority request preempts lower priority in queue" do
    test_pid = self()

    Application.put_env(:global_semaphore, :limits, [{@semaphore_name, 1}])

    case :global.whereis_name({GlobalSemaphore, @semaphore_name}) do
      :undefined -> :ok
      pid -> GenServer.stop(pid)
    end

    blocker =
      Task.async(fn ->
        GlobalSemaphore.with_permit(@semaphore_name, fn ->
          send(test_pid, :blocker_started)
          receive(do: (:release -> :ok))
        end)
      end)

    assert_receive :blocker_started, 1000

    # Enqueue the lower-priority request first
    low =
      Task.async(fn ->
        GlobalSemaphore.with_permit({@semaphore_name, 2}, fn -> :low end)
      end)

    # Enqueue the higher-priority request afterward
    Process.sleep(20)

    high =
      Task.async(fn ->
        GlobalSemaphore.with_permit({@semaphore_name, 1}, fn -> :high end)
      end)

    Process.sleep(20)
    send(blocker.pid, :release)
    Task.await(blocker)

    # Priority 1 should execute first
    assert Task.await(high) == :high
    assert Task.await(low) == :low
  end

  test "priority: same priority is processed in FIFO order" do
    test_pid = self()
    execution_order = :ets.new(:priority_fifo_order, [:ordered_set, :public])

    Application.put_env(:global_semaphore, :limits, [{@semaphore_name, 1}])

    case :global.whereis_name({GlobalSemaphore, @semaphore_name}) do
      :undefined -> :ok
      pid -> GenServer.stop(pid)
    end

    blocker =
      Task.async(fn ->
        GlobalSemaphore.with_permit(@semaphore_name, fn ->
          send(test_pid, :blocker_started)
          receive(do: (:release -> :ok))
        end)
      end)

    assert_receive :blocker_started, 1000

    tasks =
      for i <- 1..3 do
        task =
          Task.async(fn ->
            GlobalSemaphore.with_permit({@semaphore_name, 2}, fn ->
              :ets.insert(execution_order, {System.monotonic_time(), i})
            end)
          end)

        Process.sleep(10)
        task
      end

    send(blocker.pid, :release)
    Task.await(blocker)
    Enum.each(tasks, &Task.await/1)

    order = :ets.tab2list(execution_order) |> Enum.map(&elem(&1, 1))
    assert order == [1, 2, 3]
  end

  test "queued requests are processed in order" do
    test_pid = self()
    execution_order = :ets.new(:execution_order, [:ordered_set, :public])

    Application.put_env(:global_semaphore, :limits, [{@semaphore_name, 1}])

    case :global.whereis_name({GlobalSemaphore, @semaphore_name}) do
      :undefined -> :ok
      pid -> GenServer.stop(pid)
    end

    blocker =
      Task.async(fn ->
        GlobalSemaphore.with_permit(@semaphore_name, fn ->
          send(test_pid, :blocker_started)
          receive(do: (:release -> :ok))
        end)
      end)

    assert_receive :blocker_started, 1000

    tasks =
      for i <- 1..3 do
        Task.async(fn ->
          GlobalSemaphore.with_permit(@semaphore_name, fn ->
            :ets.insert(execution_order, {System.monotonic_time(), i})
            Process.sleep(10)
          end)
        end)
      end

    Process.sleep(50)
    send(blocker.pid, :release)
    Task.await(blocker)

    Enum.each(tasks, &Task.await/1)

    order = :ets.tab2list(execution_order) |> Enum.map(&elem(&1, 1))
    assert order == [1, 2, 3]
  end

  test "reclaims a permit when its holder exits" do
    Application.put_env(:global_semaphore, :limits, [{@semaphore_name, 1}])
    test_pid = self()

    holder_pid =
      spawn(fn ->
        GlobalSemaphore.with_permit(@semaphore_name, fn ->
          send(test_pid, :holder_started)
          Process.sleep(:infinity)
        end)
      end)

    assert_receive :holder_started, 1000

    waiter =
      Task.async(fn ->
        GlobalSemaphore.with_permit(@semaphore_name, fn -> :acquired end)
      end)

    wait_until_queued(1)
    Process.exit(holder_pid, :kill)

    assert Task.await(waiter) == :acquired
  end

  test "removes an exited waiter from the queue" do
    Application.put_env(:global_semaphore, :limits, [{@semaphore_name, 1}])
    test_pid = self()

    holder =
      Task.async(fn ->
        GlobalSemaphore.with_permit(@semaphore_name, fn ->
          send(test_pid, :holder_started)
          receive(do: (:release -> :ok))
        end)
      end)

    assert_receive :holder_started, 1000

    exited_waiter =
      spawn(fn ->
        send(test_pid, :exited_waiter_started)
        GlobalSemaphore.with_permit(@semaphore_name, fn -> :never_runs end)
      end)

    assert_receive :exited_waiter_started, 1000
    wait_until_queued(1)
    Process.exit(exited_waiter, :kill)
    wait_until_queued(0)

    live_waiter =
      Task.async(fn ->
        GlobalSemaphore.with_permit(@semaphore_name, fn -> :acquired end)
      end)

    send(holder.pid, :release)
    Task.await(holder)

    assert Task.await(live_waiter) == :acquired
  end

  test "status returns holders and waiters with pid, node and timestamps" do
    Application.put_env(:global_semaphore, :limits, [{@semaphore_name, 1}])
    test_pid = self()

    holder =
      Task.async(fn ->
        GlobalSemaphore.with_permit(@semaphore_name, fn ->
          send(test_pid, :holder_started)
          receive(do: (:release -> :ok))
        end)
      end)

    assert_receive :holder_started, 1000

    waiter =
      Task.async(fn ->
        GlobalSemaphore.with_permit({@semaphore_name, 3}, fn -> :acquired end)
      end)

    wait_until_queued(1)

    assert @semaphore_name in GlobalSemaphore.list_names()

    status = GlobalSemaphore.status(@semaphore_name)
    assert status.name == @semaphore_name
    assert status.max == 1

    assert [%{pid: holder_pid, node: holder_node, acquired_at: %DateTime{}}] = status.holders
    assert holder_pid == holder.pid
    assert holder_node == node()

    assert [%{pid: waiter_pid, node: waiter_node, priority: 3, enqueued_at: %DateTime{}}] =
             status.waiters

    assert waiter_pid == waiter.pid
    assert waiter_node == node()

    assert status in GlobalSemaphore.status_all()

    send(holder.pid, :release)
    Task.await(holder)
    assert Task.await(waiter) == :acquired

    status = GlobalSemaphore.status(@semaphore_name)
    assert status.holders == []
    assert status.waiters == []
  end

  test "status returns nil for an unknown semaphore" do
    assert GlobalSemaphore.status(:no_such_semaphore) == nil
  end

  defp wait_until_queued(expected_count, attempts \\ 100)

  defp wait_until_queued(expected_count, attempts) when attempts > 0 do
    semaphore_pid = :global.whereis_name({GlobalSemaphore, @semaphore_name})
    state = :sys.get_state(semaphore_pid)
    queued_count = map_size(state.waiters)

    if queued_count == expected_count do
      :ok
    else
      Process.sleep(10)
      wait_until_queued(expected_count, attempts - 1)
    end
  end

  defp wait_until_queued(expected_count, 0) do
    flunk("queue size did not reach #{expected_count}")
  end
end
