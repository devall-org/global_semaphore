defmodule GlobalSemaphore.MixProject do
  use Mix.Project

  @version "0.4.0"
  @source_url "https://github.com/devall-org/global_semaphore"

  def project do
    [
      app: :global_semaphore,
      version: @version,
      elixir: "~> 1.15",
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      package: package(),
      docs: docs(),
      name: "GlobalSemaphore",
      description: "Cluster-wide semaphore using Erlang's :global module",
      source_url: @source_url
    ]
  end

  def application do
    [
      extra_applications: [:logger],
      mod: {GlobalSemaphore.Application, []}
    ]
  end

  defp deps do
    [
      {:ex_doc, "~> 0.31", only: :dev, runtime: false}
    ]
  end

  defp package do
    [
      licenses: ["MIT"],
      links: %{"GitHub" => @source_url},
      maintainers: ["Jechol Lee"]
    ]
  end

  defp docs do
    [
      main: "GlobalSemaphore",
      source_ref: "v#{@version}",
      source_url: @source_url
    ]
  end
end
