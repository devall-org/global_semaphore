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

  test "acquire/release works correctly" do
    assert :ok = GlobalSemaphore.acquire(@semaphore_name)
    assert :ok = GlobalSemaphore.release(@semaphore_name)
  end

  test "acquire blocks when no permits available" do
    test_pid = self()

    # Acquire all permits (limit is 2)
    :ok = GlobalSemaphore.acquire(@semaphore_name)
    :ok = GlobalSemaphore.acquire(@semaphore_name)

    # Third acquire should block
    task =
      Task.async(fn ->
        send(test_pid, :waiting)
        GlobalSemaphore.acquire(@semaphore_name)
        send(test_pid, :acquired)
      end)

    assert_receive :waiting, 100
    refute_receive :acquired, 100

    # Release one permit
    :ok = GlobalSemaphore.release(@semaphore_name)

    assert_receive :acquired, 100
    Task.await(task)

    # Cleanup
    :ok = GlobalSemaphore.release(@semaphore_name)
    :ok = GlobalSemaphore.release(@semaphore_name)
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

    # 낮은 priority(=낮은 우선순위)를 먼저 enqueue
    low =
      Task.async(fn ->
        GlobalSemaphore.with_permit({@semaphore_name, 2}, fn -> :low end)
      end)

    # 잠시 후 높은 priority(=높은 우선순위)를 enqueue
    Process.sleep(20)

    high =
      Task.async(fn ->
        GlobalSemaphore.with_permit({@semaphore_name, 1}, fn -> :high end)
      end)

    Process.sleep(20)
    send(blocker.pid, :release)
    Task.await(blocker)

    # priority 1이 먼저 실행되어야 함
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
end
