defmodule MbtaTracker.Mbta.StreamManager do
  @moduledoc """
  Manages MBTA stream workers via DynamicSupervisor.
  Provides functions to start/stop stream workers for routes.
  """

  @supervisor MbtaTracker.Mbta.StreamSupervisor

  @doc """
  Starts a stream worker for the given route if it doesn't already exist.
  """
  def start_stream(route_id) do
    case Registry.lookup(MbtaTracker.Mbta.StreamRegistry, "stream_#{route_id}") do
      [{pid, _}] when is_pid(pid) ->
        {:ok, pid}

      [] ->
        spec = {MbtaTracker.Mbta.StreamWorker, route_id}
        DynamicSupervisor.start_child(@supervisor, spec)
    end
  end

  @doc """
  Stops the stream worker for the given route.
  """
  def stop_stream(route_id) do
    case Registry.lookup(MbtaTracker.Mbta.StreamRegistry, "stream_#{route_id}") do
      [{pid, _}] when is_pid(pid) ->
        DynamicSupervisor.terminate_child(@supervisor, pid)

      [] ->
        {:error, :not_found}
    end
  end

  @doc """
  Checks if a stream worker is running for the given route.
  """
  def stream_running?(route_id) do
    case Registry.lookup(MbtaTracker.Mbta.StreamRegistry, "stream_#{route_id}") do
      [{pid, _}] when is_pid(pid) -> Process.alive?(pid)
      [] -> false
    end
  end
end
