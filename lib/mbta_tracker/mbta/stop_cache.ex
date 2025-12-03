defmodule MbtaTracker.Mbta.StopCache do
  @moduledoc """
  Caches MBTA stop information to avoid repeated API calls.
  """
  use GenServer
  require Logger

  def start_link(_opts) do
    GenServer.start_link(__MODULE__, %{}, name: __MODULE__)
  end

  def get_stop(stop_id) do
    GenServer.call(__MODULE__, {:get_stop, stop_id})
  end

  @impl true
  def init(_) do
    {:ok, %{}}
  end

  @impl true
  def handle_call({:get_stop, stop_id}, _from, cache) do
    case Map.get(cache, stop_id) do
      nil ->
        # Fetch from API
        case fetch_stop(stop_id) do
          {:ok, stop_info} ->
            {:reply, stop_info, Map.put(cache, stop_id, stop_info)}

          {:error, _reason} ->
            # Return a default stop with the ID
            default = %{id: stop_id, name: "Stop #{stop_id}"}
            {:reply, default, Map.put(cache, stop_id, default)}
        end

      cached_stop ->
        {:reply, cached_stop, cache}
    end
  end

  defp fetch_stop(stop_id) do
    url = "#{MbtaTracker.Mbta.Client.api_base_url()}/stops/#{stop_id}"

    query_params =
      case MbtaTracker.Mbta.Client.api_key() do
        nil -> []
        key -> [{"api_key", key}]
      end

    url = if query_params == [], do: url, else: url <> "?" <> URI.encode_query(query_params)

    case Req.get(url) do
      {:ok, %{status: 200, body: body}} ->
        parse_stop_response(body)

      {:error, reason} ->
        Logger.warning("Failed to fetch stop #{stop_id}: #{inspect(reason)}")
        {:error, reason}
    end
  end

  defp parse_stop_response(%{"data" => %{"id" => id, "attributes" => attrs}}) do
    {:ok,
     %{
       id: id,
       name: attrs["name"],
       latitude: attrs["latitude"],
       longitude: attrs["longitude"]
     }}
  end

  defp parse_stop_response(_), do: {:error, :invalid_response}
end
