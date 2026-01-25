defmodule GlobalSemaphore.Application do
  use Application

  @impl true
  def start(_type, _args) do
    children = [
      {DynamicSupervisor, name: GlobalSemaphore.DynamicSupervisor, strategy: :one_for_one}
    ]

    opts = [strategy: :one_for_one, name: GlobalSemaphore.Supervisor]
    Supervisor.start_link(children, opts)
  end
end
