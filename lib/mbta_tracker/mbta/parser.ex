defmodule MbtaTracker.Mbta.Parser do
  @moduledoc """
  Parser for MBTA JSON:API formatted responses.
  Extracts vehicles, predictions, and related entities from API responses.
  """

  @doc """
  Parses a JSON:API response and extracts vehicles.
  Returns a list of vehicle maps with normalized structure.
  """
  def parse_vehicles(json_response) when is_binary(json_response) do
    case Jason.decode(json_response) do
      {:ok, decoded} -> parse_vehicles(decoded)
      error -> error
    end
  end

  def parse_vehicles(%{"data" => data, "included" => included}) do
    included_map = build_included_map(included)
    Enum.map(data, &parse_vehicle(&1, included_map))
  end

  def parse_vehicles(%{"data" => data}) do
    Enum.map(data, &parse_vehicle(&1, %{}))
  end

  def parse_vehicles(_), do: []

  @doc """
  Parses a JSON:API response and extracts predictions.
  Returns a list of prediction maps with normalized structure.
  """
  def parse_predictions(json_response) when is_binary(json_response) do
    case Jason.decode(json_response) do
      {:ok, decoded} -> parse_predictions(decoded)
      error -> error
    end
  end

  def parse_predictions(%{"data" => data, "included" => included}) do
    included_map = build_included_map(included)
    Enum.map(data, &parse_prediction(&1, included_map))
  end

  def parse_predictions(%{"data" => data}) do
    Enum.map(data, &parse_prediction(&1, %{}))
  end

  def parse_predictions(_), do: []

  @doc """
  Parses a single SSE event data payload.
  Handles both vehicle and prediction updates from the stream.
  Also handles reset events which contain arrays of data.
  """
  def parse_sse_event(event_data) when is_binary(event_data) do
    case Jason.decode(event_data) do
      {:ok, decoded} -> parse_sse_event(decoded)
      error -> error
    end
  end

  # Handle arrays (from reset events)
  def parse_sse_event(data) when is_list(data) do
    {:reset, data}
  end

  # Handle JSON:API format with data and included
  def parse_sse_event(%{"data" => data, "included" => included}) when is_map(data) do
    included_map = build_included_map(included)

    case data do
      %{"type" => "vehicle"} = vehicle_data ->
        {:vehicle, parse_vehicle(vehicle_data, included_map)}

      %{"type" => "prediction"} = prediction_data ->
        prediction = parse_prediction(prediction_data, included_map)
        # Enrich with stop data if stop is nil but we have a stop relationship
        prediction = maybe_enrich_stop(prediction, prediction_data)
        {:prediction, prediction}

      _ ->
        {:unknown, data}
    end
  end

  def parse_sse_event(%{"type" => "vehicle"} = vehicle_data) do
    vehicle = parse_vehicle(vehicle_data, %{})
    # Enrich with stop data if stop is nil but we have a stop relationship
    vehicle = maybe_enrich_vehicle_stop(vehicle, vehicle_data)
    {:vehicle, vehicle}
  end

  def parse_sse_event(%{"type" => "prediction"} = prediction_data) do
    prediction = parse_prediction(prediction_data, %{})
    # Enrich with stop data if stop is nil but we have a stop relationship
    prediction = maybe_enrich_stop(prediction, prediction_data)
    {:prediction, prediction}
  end

  def parse_sse_event(_), do: {:unknown, nil}

  defp maybe_enrich_stop(prediction, prediction_data) do
    case prediction do
      %{stop: nil} ->
        # Try to get stop ID from relationships
        case get_in(prediction_data, ["relationships", "stop", "data", "id"]) do
          nil ->
            prediction

          stop_id ->
            # Fetch stop info from cache
            stop_info = MbtaTracker.Mbta.StopCache.get_stop(stop_id)
            %{prediction | stop: stop_info}
        end

      _ ->
        prediction
    end
  end

  defp maybe_enrich_vehicle_stop(vehicle, vehicle_data) do
    case vehicle do
      %{stop: nil} ->
        case get_in(vehicle_data, ["relationships", "stop", "data", "id"]) do
          nil ->
            vehicle

          stop_id ->
            stop_info = MbtaTracker.Mbta.StopCache.get_stop(stop_id)
            %{vehicle | stop: stop_info}
        end

      _ ->
        vehicle
    end
  end

  # Private helper functions

  defp parse_prediction(%{"id" => id, "attributes" => attrs} = data, included_map) do
    # Safely get relationships - they might not exist
    rels = Map.get(data, "relationships", %{})

    trip = get_relationship(rels, "trip", included_map)
    vehicle = get_relationship(rels, "vehicle", included_map)
    stop = get_relationship(rels, "stop", included_map)

    %{
      id: id,
      arrival_time: parse_datetime(attrs["arrival_time"]),
      departure_time: parse_datetime(attrs["departure_time"]),
      schedule_relationship: attrs["schedule_relationship"],
      status: attrs["status"],
      stop_sequence: attrs["stop_sequence"],
      # Add this line
      direction_id: attrs["direction_id"],
      trip: trip,
      vehicle: vehicle,
      stop: stop
    }
  end

  # Also update parse_vehicle similarly
  defp parse_vehicle(%{"id" => id, "attributes" => attrs} = data, included_map) do
    # Safely get relationships - they might not exist
    rels = Map.get(data, "relationships", %{})

    trip = get_relationship(rels, "trip", included_map)
    stop = get_relationship(rels, "stop", included_map)

    %{
      id: id,
      label: attrs["label"],
      latitude: attrs["latitude"],
      longitude: attrs["longitude"],
      bearing: attrs["bearing"],
      current_status: attrs["current_status"],
      current_stop_sequence: attrs["current_stop_sequence"],
      occupancy_status: attrs["occupancy_status"],
      speed: attrs["speed"],
      updated_at: parse_datetime(attrs["updated_at"]),
      trip: trip,
      stop: stop
    }
  end

  defp get_relationship(relationships, key, included_map) do
    case Map.get(relationships, key) do
      %{"data" => %{"id" => id, "type" => type}} ->
        included_map[{type, id}]

      %{"data" => nil} ->
        nil

      _ ->
        nil
    end
  end

  defp build_included_map(included) when is_list(included) do
    included
    |> Enum.map(fn item ->
      type = Map.get(item, "type")
      id = Map.get(item, "id")
      key = {type, id}

      parsed_item =
        case type do
          "trip" -> parse_trip(item)
          "stop" -> parse_stop(item)
          "vehicle" -> parse_vehicle(item, %{})
          "route" -> parse_route(item)
          _ -> item
        end

      {key, parsed_item}
    end)
    |> Map.new()
  end

  defp build_included_map(_), do: %{}

  defp parse_trip(%{"id" => id, "attributes" => attrs}) do
    %{
      id: id,
      name: attrs["name"],
      headsign: attrs["headsign"],
      direction_id: attrs["direction_id"]
    }
  end

  defp parse_stop(%{"id" => id, "attributes" => attrs}) do
    %{
      id: id,
      name: attrs["name"],
      latitude: attrs["latitude"],
      longitude: attrs["longitude"],
      wheelchair_boarding: attrs["wheelchair_boarding"]
    }
  end

  defp parse_route(%{"id" => id, "attributes" => attrs}) do
    %{
      id: id,
      long_name: attrs["long_name"],
      short_name: attrs["short_name"],
      color: attrs["color"],
      text_color: attrs["text_color"]
    }
  end

  defp parse_datetime(nil), do: nil

  defp parse_datetime(datetime_string) when is_binary(datetime_string) do
    case DateTime.from_iso8601(datetime_string) do
      {:ok, datetime, _} -> datetime
      _ -> nil
    end
  end

  defp parse_datetime(_), do: nil
end
