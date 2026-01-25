defmodule GlobalSemaphore.DistributedTest do
  use ExUnit.Case

  @semaphore_name :distributed_test_semaphore

  setup do
    # Start current node as distributed if not already
    unless Node.alive?() do
      {:ok, _} = Node.start(:primary@localhost, :shortnames)
    end

    Application.put_env(:global_semaphore, :limits, [{@semaphore_name, 2}])

    # Stop any existing semaphore
    case :global.whereis_name({GlobalSemaphore, @semaphore_name}) do
      :undefined -> :ok
      pid -> GenServer.stop(pid)
    end

    :ok
  end

  defp start_peer(name) do
    paths = :code.get_path() |> Enum.map(&List.to_string/1)

    args =
      paths
      |> Enum.flat_map(fn path -> [~c"-pa", String.to_charlist(path)] end)

    {:ok, pid, node} =
      :peer.start(%{
        name: name,
        connection: :standard_io,
        args: args
      })

    :rpc.call(node, Application, :put_env, [
      :global_semaphore,
      :limits,
      [{@semaphore_name, 2}]
    ])

    :rpc.call(node, Application, :ensure_all_started, [:global_semaphore])

    # Sync global registry across nodes
    :global.sync()

    {pid, node}
  end

  defp stop_peer(pid) do
    :peer.stop(pid)
  end

  test "semaphore is shared across nodes via :global" do
    {peer_pid, peer_node} = start_peer(:peer1)

    try do
      # Acquire on primary - this starts the semaphore
      :ok = GlobalSemaphore.acquire(@semaphore_name)

      # Verify the semaphore is visible from peer via :global
      semaphore_pid = :global.whereis_name({GlobalSemaphore, @semaphore_name})
      peer_semaphore_pid = :rpc.call(peer_node, :global, :whereis_name, [{GlobalSemaphore, @semaphore_name}])

      assert semaphore_pid == peer_semaphore_pid
      assert is_pid(semaphore_pid)

      # Acquire from peer - should work (limit is 2)
      result = :rpc.call(peer_node, GlobalSemaphore, :acquire, [@semaphore_name])
      assert result == :ok

      # Release both
      GlobalSemaphore.release(@semaphore_name)
      :rpc.call(peer_node, GlobalSemaphore, :release, [@semaphore_name])
    after
      stop_peer(peer_pid)
    end
  end

  test "semaphore limits concurrency across nodes" do
    {peer1_pid, node1} = start_peer(:node1)
    {peer2_pid, node2} = start_peer(:node2)

    test_pid = self()

    try do
      # Acquire both permits from peer nodes
      task1 =
        Task.async(fn ->
          result = :rpc.call(node1, GlobalSemaphore, :acquire, [@semaphore_name])
          send(test_pid, {:acquired, :node1, result})
          receive(do: (:release -> :ok))
          :rpc.call(node1, GlobalSemaphore, :release, [@semaphore_name])
        end)

      task2 =
        Task.async(fn ->
          result = :rpc.call(node2, GlobalSemaphore, :acquire, [@semaphore_name])
          send(test_pid, {:acquired, :node2, result})
          receive(do: (:release -> :ok))
          :rpc.call(node2, GlobalSemaphore, :release, [@semaphore_name])
        end)

      # Wait for both to acquire
      assert_receive {:acquired, :node1, :ok}, 1000
      assert_receive {:acquired, :node2, :ok}, 1000

      # Third acquire from primary should block
      task3 =
        Task.async(fn ->
          send(test_pid, :primary_waiting)
          GlobalSemaphore.acquire(@semaphore_name)
          send(test_pid, :primary_acquired)
        end)

      assert_receive :primary_waiting, 100
      refute_receive :primary_acquired, 300

      # Release one permit
      send(task1.pid, :release)
      Task.await(task1)

      # Now primary should acquire
      assert_receive :primary_acquired, 1000
      Task.await(task3)

      # Cleanup
      send(task2.pid, :release)
      Task.await(task2)
      GlobalSemaphore.release(@semaphore_name)
    after
      stop_peer(peer1_pid)
      stop_peer(peer2_pid)
    end
  end
end
