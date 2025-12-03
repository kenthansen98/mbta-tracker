defmodule MbtaTrackerWeb.PageLive do
  @moduledoc """
  LiveView for displaying real-time MBTA train tracker.
  """

  use MbtaTrackerWeb, :live_view
  require Logger

  @pubsub MbtaTracker.PubSub

  # Available subway routes
  defp routes do
    [
      {:red, "Red Line"},
      {:orange, "Orange Line"},
      {:blue, "Blue Line"},
      {:green_b, "Green Line B"},
      {:green_c, "Green Line C"},
      {:green_d, "Green Line D"},
      {:green_e, "Green Line E"}
    ]
  end

  @impl true
  def mount(_params, _session, socket) do
    if connected?(socket) do
      # Default to Red Line
      route = :red
      topic = "mbta:route:#{MbtaTracker.Mbta.Client.route_id(route)}"

      Logger.info("PageLive mounting - subscribing to topic: #{topic}")

      # Start stream worker if not already running
      case MbtaTracker.Mbta.StreamManager.start_stream(route) do
        {:ok, _pid} ->
          Logger.info("Stream worker started for route: #{route}")

        {:error, reason} ->
          Logger.error("Failed to start stream worker: #{inspect(reason)}")
      end

      # Subscribe to PubSub topic
      Phoenix.PubSub.subscribe(@pubsub, topic)
      Logger.info("Subscribed to PubSub topic: #{topic}")

      {:ok,
       assign(socket,
         route: route,
         route_name: route_name(route),
         vehicles: [],
         predictions: [],
         stations: %{},
         loading: true,
         error: nil
       )}
    else
      Logger.info("PageLive mounting (not connected yet)")

      {:ok,
       assign(socket,
         route: :red,
         route_name: route_name(:red),
         vehicles: [],
         predictions: [],
         stations: %{},
         loading: false,
         error: nil
       )}
    end
  end

  @impl true
  def handle_params(_params, _uri, socket) do
    {:noreply, socket}
  end

  @impl true
  def handle_event("select_route", %{"route" => route_string}, socket) do
    route = String.to_existing_atom(route_string)
    Logger.info("PageLive route selection event - switching to: #{route}")

    # Unsubscribe from old topic
    old_topic = "mbta:route:#{MbtaTracker.Mbta.Client.route_id(socket.assigns.route)}"
    Phoenix.PubSub.unsubscribe(@pubsub, old_topic)
    Logger.info("Unsubscribed from old topic: #{old_topic}")

    # Start stream for new route
    case MbtaTracker.Mbta.StreamManager.start_stream(route) do
      {:ok, _pid} ->
        Logger.info("Stream worker started for route: #{route}")

      {:error, reason} ->
        Logger.error("Failed to start stream worker: #{inspect(reason)}")
    end

    # Subscribe to new topic
    new_topic = "mbta:route:#{MbtaTracker.Mbta.Client.route_id(route)}"
    Phoenix.PubSub.subscribe(@pubsub, new_topic)
    Logger.info("Subscribed to new topic: #{new_topic}")

    # Set loading state first
    socket = assign(socket, loading: true)

    # Fetch initial data for new route
    socket = fetch_initial_data(socket, route)

    {:noreply, socket}
  end

  @impl true
  @spec handle_info({:mbta_update, :prediction | :vehicle, any()}, any()) :: {:noreply, any()}
  def handle_info({:mbta_update, :vehicle, vehicle}, socket) do
    Logger.info(
      "PageLive received vehicle update - vehicle ID: #{vehicle.id}, current vehicles count: #{length(socket.assigns.vehicles)}"
    )

    Logger.debug("Vehicle data: #{inspect(vehicle, limit: :infinity, pretty: true)}")

    vehicles = update_vehicles(socket.assigns.vehicles, vehicle)
    Logger.info("Updated vehicles count: #{length(vehicles)}, loading set to false")

    {:noreply, assign(socket, vehicles: vehicles, loading: false)}
  end

  @impl true
  def handle_info({:mbta_update, :prediction, prediction}, socket) do
    Logger.info(
      "PageLive received prediction update - prediction ID: #{prediction.id}, current predictions count: #{length(socket.assigns.predictions)}"
    )

    Logger.debug("Prediction data: #{inspect(prediction, limit: :infinity, pretty: true)}")

    predictions = update_predictions(socket.assigns.predictions, prediction)
    stations = build_stations_map(predictions)

    Logger.info(
      "Updated predictions count: #{length(predictions)}, stations count: #{map_size(stations)}, loading set to false"
    )

    {:noreply, assign(socket, predictions: predictions, stations: stations, loading: false)}
  end

  # Catch-all handler to see what messages are arriving
  @impl true
  def handle_info(msg, socket) do
    Logger.warning("PageLive received unexpected message: #{inspect(msg)}")

    Logger.debug(
      "Current socket assigns: route=#{socket.assigns.route}, loading=#{socket.assigns.loading}, vehicles=#{length(socket.assigns.vehicles)}, predictions=#{length(socket.assigns.predictions)}"
    )

    {:noreply, socket}
  end

  defp fetch_initial_data(socket, route) do
    # Fetch vehicles
    vehicles =
      case MbtaTracker.Mbta.Client.fetch_vehicles(route) do
        {:ok, vehicles} ->
          Logger.info("Fetched #{length(vehicles)} initial vehicles")
          vehicles

        {:error, reason} ->
          Logger.error("Failed to fetch initial vehicles: #{inspect(reason)}")
          []
      end

    # Fetch predictions
    predictions =
      case MbtaTracker.Mbta.Client.fetch_predictions(route) do
        {:ok, predictions} ->
          Logger.info("Fetched #{length(predictions)} initial predictions")

          predictions
          |> Enum.filter(&has_arrival_time/1)
          |> Enum.sort_by(& &1.arrival_time, DateTime)

        {:error, reason} ->
          Logger.error("Failed to fetch initial predictions: #{inspect(reason)}")
          []
      end

    stations = build_stations_map(predictions)

    assign(socket,
      route: route,
      route_name: route_name(route),
      vehicles: vehicles,
      predictions: predictions,
      stations: stations,
      loading: false,
      error: nil
    )
  end

  @impl true
  def render(assigns) do
    ~H"""
    <div class="min-h-screen bg-gray-900 text-green-400 font-mono">
      <div class="container mx-auto px-4 py-8">
        <h1 class="text-4xl font-bold mb-8 text-center">MBTA Train Tracker</h1>
        
    <!-- Route Selector -->
        <div class="mb-8 flex flex-wrap gap-2 justify-center">
          <%= for {route_key, route_label} <- routes() do %>
            <button
              phx-click="select_route"
              phx-value-route={Atom.to_string(route_key)}
              class={[
                "px-4 py-2 rounded border-2 transition-colors",
                if(@route == route_key,
                  do: "bg-green-500 text-gray-900 border-green-500",
                  else: "bg-gray-800 text-green-400 border-green-400 hover:bg-gray-700"
                )
              ]}
            >
              {route_label}
            </button>
          <% end %>
        </div>
        
    <!-- Loading/Error States -->
        <%= if @loading do %>
          <div class="text-center text-xl mb-8">Connecting to MBTA stream...</div>
        <% end %>

        <%= if @error do %>
          <div class="text-center text-red-400 mb-8">Error: {@error}</div>
        <% end %>
        
    <!-- Departure Board -->
        <div class="bg-gray-800 rounded-lg p-6 shadow-2xl">
          <h2 class="text-2xl font-bold mb-4 text-center">{@route_name}</h2>

          <%= if Enum.empty?(@predictions) and not @loading do %>
            <div class="text-center text-gray-500 py-8">No predictions available at this time.</div>
          <% else %>
            <div class="space-y-4">
              <%= for {station_id, station_data} <- @stations do %>
                <div class="border-b border-gray-700 pb-4 last:border-b-0">
                  <div class="text-xl font-bold mb-2">{station_data.name}</div>
                  <div class="space-y-2">
                    <%= for prediction <- station_data.predictions do %>
                      <div class="flex justify-between items-center">
                        <span class="text-lg">
                          {format_direction(prediction)}
                        </span>
                        <span class="text-2xl font-bold">
                          {format_arrival_time(prediction)}
                        </span>
                      </div>
                    <% end %>
                  </div>
                </div>
              <% end %>
            </div>
          <% end %>
        </div>
        
    <!-- Vehicle Status -->
        <%= if length(@vehicles) > 0 do %>
          <div class="mt-8 bg-gray-800 rounded-lg p-6">
            <h2 class="text-2xl font-bold mb-4">Active Vehicles</h2>
            <div class="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-4">
              <%= for vehicle <- @vehicles do %>
                <div class="bg-gray-700 rounded p-4">
                  <div class="font-bold">Vehicle {vehicle.label || vehicle.id}</div>
                  <div class="text-sm text-gray-400">
                    Status: {format_status(vehicle.current_status)}
                  </div>
                  <%= if vehicle.stop do %>
                    <div class="text-sm text-gray-400">
                      At: {vehicle.stop.name}
                    </div>
                  <% end %>
                </div>
              <% end %>
            </div>
          </div>
        <% end %>
      </div>
    </div>
    """
  end

  ## Private Helpers

  defp route_name(:red), do: "Red Line"
  defp route_name(:orange), do: "Orange Line"
  defp route_name(:blue), do: "Blue Line"
  defp route_name(:green_b), do: "Green Line B"
  defp route_name(:green_c), do: "Green Line C"
  defp route_name(:green_d), do: "Green Line D"
  defp route_name(:green_e), do: "Green Line E"

  defp update_vehicles(vehicles, new_vehicle) do
    vehicles
    |> Enum.reject(&(&1.id == new_vehicle.id))
    |> then(&[new_vehicle | &1])
    # Limit to 50 most recent
    |> Enum.take(50)
  end

  defp update_predictions(predictions, new_prediction) do
    predictions
    |> Enum.reject(&(&1.id == new_prediction.id))
    |> then(&[new_prediction | &1])
    |> Enum.filter(&has_arrival_time/1)
    |> Enum.sort_by(& &1.arrival_time, DateTime)
    # Limit to 100 most recent
    |> Enum.take(100)
  end

  defp has_arrival_time(%{arrival_time: nil}), do: false
  defp has_arrival_time(%{arrival_time: _}), do: true
  defp has_arrival_time(_), do: false

  defp build_stations_map(predictions) do
    predictions
    |> Enum.group_by(&station_id/1)
    |> Enum.map(fn {station_id, preds} ->
      station_name = get_station_name(List.first(preds))
      {station_id, %{id: station_id, name: station_name, predictions: preds}}
    end)
    |> Map.new()
  end

  defp station_id(%{stop: %{id: id}}) when not is_nil(id), do: id
  defp station_id(_), do: "unknown"

  defp get_station_name(%{stop: %{name: name}}) when not is_nil(name), do: name
  defp get_station_name(_), do: "Unknown Station"

  defp format_arrival_time(%{arrival_time: nil}), do: "N/A"

  defp format_arrival_time(%{arrival_time: arrival_time}) do
    now = DateTime.utc_now()
    diff_seconds = DateTime.diff(arrival_time, now, :second)

    cond do
      diff_seconds < 60 -> "Now"
      diff_seconds < 3600 -> "#{div(diff_seconds, 60)} min"
      true -> DateTime.to_time(arrival_time) |> Time.to_string() |> String.slice(0, 5)
    end
  end

  defp format_arrival_time(_), do: "N/A"

  defp format_direction(%{trip: %{headsign: headsign}}) when not is_nil(headsign), do: headsign
  defp format_direction(%{trip: %{name: name}}) when not is_nil(name), do: name
  defp format_direction(%{direction_id: 0}), do: "Inbound"
  defp format_direction(%{direction_id: 1}), do: "Outbound"
  defp format_direction(%{trip: %{direction_id: 0}}), do: "Inbound"
  defp format_direction(%{trip: %{direction_id: 1}}), do: "Outbound"
  defp format_direction(_), do: "Unknown Direction"
  defp format_status("IN_TRANSIT_TO"), do: "In Transit"
  defp format_status("STOPPED_AT"), do: "Stopped"
  defp format_status(status) when is_binary(status), do: status
  defp format_status(_), do: "Unknown"
end
