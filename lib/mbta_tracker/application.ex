defmodule MbtaTracker.Application do
  # See https://hexdocs.pm/elixir/Application.html
  # for more information on OTP Applications
  @moduledoc false

  use Application

  @impl true
  def start(_type, _args) do
    children = [
      MbtaTrackerWeb.Telemetry,
      # Repo removed - not needed for this stateless real-time application
      # MbtaTracker.Repo,
      {DNSCluster, query: Application.get_env(:mbta_tracker, :dns_cluster_query) || :ignore},
      {Phoenix.PubSub, name: MbtaTracker.PubSub},
      {Registry, keys: :unique, name: MbtaTracker.Mbta.StreamRegistry},
      {DynamicSupervisor, name: MbtaTracker.Mbta.StreamSupervisor, strategy: :one_for_one},
      # Start to serve requests, typically the last entry
      MbtaTrackerWeb.Endpoint
    ]

    # See https://hexdocs.pm/elixir/Supervisor.html
    # for other strategies and supported options
    opts = [strategy: :one_for_one, name: MbtaTracker.Supervisor]
    Supervisor.start_link(children, opts)
  end

  # Tell Phoenix to update the endpoint configuration
  # whenever the application is updated.
  @impl true
  def config_change(changed, _new, removed) do
    MbtaTrackerWeb.Endpoint.config_change(changed, removed)
    :ok
  end
end
