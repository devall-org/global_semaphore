defmodule GlobalSemaphore.DistributedTest do
  use ExUnit.Case

  @semaphore_name :distributed_test_semaphore
  @remote_holder_source """
  defmodule GlobalSemaphore.DistributedTestHolder do
    def hold(test_pid, label, semaphore_name) do
      GlobalSemaphore.with_permit(semaphore_name, fn ->
        send(test_pid, {:acquired, label})
        receive do
          :release -> :ok
        end
      end)
    end
  end
  """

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
    :rpc.call(node, Code, :compile_string, [@remote_holder_source])

    # Sync global registry across nodes
    :global.sync()

    {pid, node}
  end

  defp stop_peer(pid) do
    :peer.stop(pid)
  end

  defp start_remote_holder(node, label) do
    Node.spawn(node, GlobalSemaphore.DistributedTestHolder, :hold, [
      self(),
      label,
      @semaphore_name
    ])
  end

  test "semaphore is shared across nodes via :global" do
    {peer_pid, peer_node} = start_peer(:peer1)
    test_pid = self()

    try do
      # Acquire on primary - this starts the semaphore
      local_holder =
        Task.async(fn ->
          GlobalSemaphore.with_permit(@semaphore_name, fn ->
            send(test_pid, :local_acquired)
            receive(do: (:release -> :ok))
          end)
        end)

      assert_receive :local_acquired, 1000

      # Verify the semaphore is visible from peer via :global
      semaphore_pid = :global.whereis_name({GlobalSemaphore, @semaphore_name})

      peer_semaphore_pid =
        :rpc.call(peer_node, :global, :whereis_name, [{GlobalSemaphore, @semaphore_name}])

      assert semaphore_pid == peer_semaphore_pid
      assert is_pid(semaphore_pid)

      # Acquire from peer - should work (limit is 2)
      peer_holder = start_remote_holder(peer_node, :peer)
      assert_receive {:acquired, :peer}, 1000

      # Release both
      send(local_holder.pid, :release)
      Task.await(local_holder)
      send(peer_holder, :release)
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
      holder1 = start_remote_holder(node1, :node1)
      holder2 = start_remote_holder(node2, :node2)

      # Wait for both to acquire
      assert_receive {:acquired, :node1}, 1000
      assert_receive {:acquired, :node2}, 1000

      # Third acquire from primary should block
      local_waiter =
        Task.async(fn ->
          send(test_pid, :primary_waiting)

          GlobalSemaphore.with_permit(@semaphore_name, fn ->
            send(test_pid, :primary_acquired)
            receive(do: (:release -> :ok))
          end)
        end)

      assert_receive :primary_waiting, 100
      refute_receive :primary_acquired, 300

      # Release one permit
      send(holder1, :release)

      # Now primary should acquire
      assert_receive :primary_acquired, 1000
      send(local_waiter.pid, :release)
      Task.await(local_waiter)

      # Cleanup
      send(holder2, :release)
    after
      stop_peer(peer1_pid)
      stop_peer(peer2_pid)
    end
  end
end
