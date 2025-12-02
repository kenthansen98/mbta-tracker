defmodule MbtaTracker.Mbta.Client do
  @moduledoc """
  MBTA API client for constructing URLs and handling API requests.
  Supports SSE streaming with proper headers and optional API key authentication.
  """

  @api_base_url Application.compile_env(
                  :mbta_tracker,
                  [:mbta, :api_base_url],
                  "https://api-v3.mbta.com"
                )

  # MBTA Subway Route IDs
  @route_ids %{
    red: "Red",
    orange: "Orange",
    blue: "Blue",
    green_b: "Green-B",
    green_c: "Green-C",
    green_d: "Green-D",
    green_e: "Green-E"
  }

  @doc """
  Returns a map of available subway route IDs.
  """
  def route_ids, do: @route_ids

  @doc """
  Gets the route ID string for a given route atom.
  """
  def route_id(:red), do: @route_ids.red
  def route_id(:orange), do: @route_ids.orange
  def route_id(:blue), do: @route_ids.blue
  def route_id(:green_b), do: @route_ids.green_b
  def route_id(:green_c), do: @route_ids.green_c
  def route_id(:green_d), do: @route_ids.green_d
  def route_id(:green_e), do: @route_ids.green_e
  def route_id(route_string) when is_binary(route_string), do: route_string

  @doc """
  Constructs the SSE stream URL for vehicles on a given route.
  """
  def vehicles_stream_url(route_id) do
    base_url = @api_base_url
    route_id_string = route_id(route_id)

    query_params = [
      {"filter[route]", route_id_string},
      {"include", "trip,stop"}
    ]

    # Add API key if available
    query_params =
      case api_key() do
        nil -> query_params
        key -> [{"api_key", key} | query_params]
      end

    query_string = URI.encode_query(query_params)
    "#{base_url}/vehicles?#{query_string}"
  end

  @doc """
  Constructs the URL for predictions on a given route.
  """
  def predictions_url(route_id, opts \\ []) do
    base_url = @api_base_url
    route_id_string = route_id(route_id)

    query_params = [
      {"filter[route]", route_id_string},
      {"include", "trip,vehicle,stop"}
    ]

    # Add stop filter if provided
    query_params =
      case Keyword.get(opts, :stop_id) do
        nil -> query_params
        stop_id -> [{"filter[stop]", stop_id} | query_params]
      end

    # Add API key if available
    query_params =
      case api_key() do
        nil -> query_params
        key -> [{"api_key", key} | query_params]
      end

    query_string = URI.encode_query(query_params)
    "#{base_url}/predictions?#{query_string}"
  end

  @doc """
  Returns headers for SSE streaming requests.
  """
  def sse_headers do
    [
      {"Accept", "text/event-stream"},
      {"Cache-Control", "no-cache"}
    ]
  end

  @doc """
  Returns headers for regular JSON API requests.
  """
  def json_headers do
    [
      {"Accept", "application/vnd.api+json"},
      {"Content-Type", "application/vnd.api+json"}
    ]
  end

  @doc """
  Gets the API key from configuration (if set).
  """
  def api_key do
    Application.get_env(:mbta_tracker, :mbta)
    |> Keyword.get(:api_key)
  end

  @doc """
  Gets the base API URL.
  """
  def api_base_url, do: @api_base_url
end
