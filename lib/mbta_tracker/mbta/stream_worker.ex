defmodule MbtaTracker.Mbta.StreamWorker do
  @moduledoc """
  GenServer that maintains persistent SSE connections to the MBTA API
  for both vehicles and predictions, broadcasting updates via Phoenix.PubSub.
  """

  use GenServer
  require Logger

  @pubsub MbtaTracker.PubSub
  @reconnect_initial_delay Application.compile_env(
                             :mbta_tracker,
                             [:mbta, :reconnect_initial_delay],
                             1_000
                           )
  @reconnect_max_delay Application.compile_env(
                         :mbta_tracker,
                         [:mbta, :reconnect_max_delay],
                         30_000
                       )
  @reconnect_max_retries Application.compile_env(
                           :mbta_tracker,
                           [:mbta, :reconnect_max_retries],
                           :infinity
                         )

  defstruct [
    :route_id,
    :vehicle_stream_task,
    :prediction_stream_task,
    :vehicle_buffer,
    :prediction_buffer,
    :reconnect_attempt,
    :reconnect_timer,
    :last_update
  ]

  ## Client API

  @doc """
  Starts the stream worker for a given route.
  """
  def start_link(route_id) do
    GenServer.start_link(__MODULE__, route_id, name: via_tuple(route_id))
  end

  @doc """
  Stops the stream worker for a given route.
  """
  def stop(route_id) do
    GenServer.stop(via_tuple(route_id))
  end

  defp via_tuple(route_id) do
    {:via, Registry, {MbtaTracker.Mbta.StreamRegistry, "stream_#{route_id}"}}
  end

  @doc false
  def child_spec(route_id) do
    %{
      id: {__MODULE__, route_id},
      start: {__MODULE__, :start_link, [route_id]},
      restart: :transient
    }
  end

  ## GenServer Callbacks

  @impl true
  def init(route_id) do
    gen_server_pid = self()

    Logger.info(
      "Starting MBTA stream worker for route: #{route_id}, GenServer PID: #{inspect(gen_server_pid)}"
    )

    send(self(), :connect_vehicles)
    send(self(), :connect_predictions)

    {:ok,
     %__MODULE__{
       route_id: route_id,
       vehicle_buffer: "",
       prediction_buffer: "",
       reconnect_attempt: 0
     }}
  end

  @impl true
  def handle_info(:connect_vehicles, state) do
    task_ref = make_ref()
    gen_server_pid = self()

    task =
      Task.async(fn -> stream_loop(:vehicles, state.route_id, gen_server_pid, task_ref) end)

    Logger.info(
      "Starting MBTA vehicle stream task for route: #{state.route_id}, task PID: #{inspect(task.pid)}"
    )

    {:noreply, %{state | vehicle_stream_task: task, reconnect_attempt: 0}}
  end

  @impl true
  def handle_info(:connect_predictions, state) do
    task_ref = make_ref()
    gen_server_pid = self()

    task =
      Task.async(fn -> stream_loop(:predictions, state.route_id, gen_server_pid, task_ref) end)

    Logger.info(
      "Starting MBTA prediction stream task for route: #{state.route_id}, task PID: #{inspect(task.pid)}"
    )

    {:noreply, %{state | prediction_stream_task: task}}
  end

  @impl true
  def handle_info({:stream_connected, :vehicles, task_ref}, state) do
    if state.vehicle_stream_task && task_ref == state.vehicle_stream_task.ref do
      Logger.info("Connected to MBTA vehicle stream for route: #{state.route_id}")
      {:noreply, state}
    else
      {:noreply, state}
    end
  end

  @impl true
  def handle_info({:stream_connected, :predictions, task_ref}, state) do
    if state.prediction_stream_task && task_ref == state.prediction_stream_task.ref do
      Logger.info("Connected to MBTA prediction stream for route: #{state.route_id}")
      {:noreply, state}
    else
      {:noreply, state}
    end
  end

  @impl true
  def handle_info({:stream_error, stream_type, task_ref, reason}, state) do
    task_matches =
      case stream_type do
        :vehicles ->
          state.vehicle_stream_task && task_ref == state.vehicle_stream_task.ref

        :predictions ->
          state.prediction_stream_task && task_ref == state.prediction_stream_task.ref
      end

    if task_matches do
      Logger.error("#{stream_type} stream error for route #{state.route_id}: #{inspect(reason)}")
      schedule_reconnect(stream_type, state)
    else
      {:noreply, state}
    end
  end

  @impl true
  def handle_info({:stream_closed, stream_type, task_ref}, state) do
    task_matches =
      case stream_type do
        :vehicles ->
          state.vehicle_stream_task && task_ref == state.vehicle_stream_task.ref

        :predictions ->
          state.prediction_stream_task && task_ref == state.prediction_stream_task.ref
      end

    if task_matches do
      Logger.warning("MBTA #{stream_type} stream connection closed for route: #{state.route_id}")
      schedule_reconnect(stream_type, state)
    else
      {:noreply, state}
    end
  end

  @impl true
  def handle_info({:stream_message, task_ref, msg}, state) do
    if state.vehicle_stream_task && task_ref == state.vehicle_stream_task.ref do
      Logger.debug("Vehicle stream message for route #{state.route_id}: #{inspect(msg)}")
      {:noreply, state}
    else
      {:noreply, state}
    end
  end

  @impl true
  def handle_info({:DOWN, ref, :process, _pid, reason}, state) do
    cond do
      state.vehicle_stream_task && ref == state.vehicle_stream_task.ref ->
        Logger.warning("Vehicle stream task died for route #{state.route_id}: #{inspect(reason)}")
        schedule_reconnect(:vehicles, state)

      state.prediction_stream_task && ref == state.prediction_stream_task.ref ->
        Logger.warning(
          "Prediction stream task died for route #{state.route_id}: #{inspect(reason)}"
        )

        schedule_reconnect(:predictions, state)

      true ->
        {:noreply, state}
    end
  end

  @impl true
  def handle_info({:sse_data, :vehicles, data}, state) do
    Logger.debug("StreamWorker received vehicle SSE data - #{byte_size(data)} bytes")

    new_buffer = state.vehicle_buffer <> data
    {events, remaining_buffer} = parse_sse_events(new_buffer)

    Enum.each(events, fn event -> process_sse_event(:vehicles, event, state.route_id) end)

    {:noreply, %{state | vehicle_buffer: remaining_buffer, last_update: DateTime.utc_now()}}
  end

  @impl true
  def handle_info({:sse_data, :predictions, data}, state) do
    Logger.debug("StreamWorker received prediction SSE data - #{byte_size(data)} bytes")

    new_buffer = state.prediction_buffer <> data
    {events, remaining_buffer} = parse_sse_events(new_buffer)

    Enum.each(events, fn event -> process_sse_event(:predictions, event, state.route_id) end)

    {:noreply, %{state | prediction_buffer: remaining_buffer, last_update: DateTime.utc_now()}}
  end

  @impl true
  def handle_info({:reconnect, :vehicles}, state) do
    if state.vehicle_stream_task do
      Task.shutdown(state.vehicle_stream_task, :brutal_kill)
    end

    send(self(), :connect_vehicles)
    {:noreply, %{state | vehicle_stream_task: nil}}
  end

  @impl true
  def handle_info({:reconnect, :predictions}, state) do
    if state.prediction_stream_task do
      Task.shutdown(state.prediction_stream_task, :brutal_kill)
    end

    send(self(), :connect_predictions)
    {:noreply, %{state | prediction_stream_task: nil}}
  end

  @impl true
  def handle_info(msg, state) do
    Logger.warning(
      "StreamWorker GenServer received unexpected message: #{inspect(msg, limit: 5)}"
    )

    Logger.debug(
      "Current state: route_id=#{state.route_id}, has_vehicle_stream_task=#{not is_nil(state.vehicle_stream_task)}, has_prediction_stream_task=#{not is_nil(state.prediction_stream_task)}"
    )

    {:noreply, state}
  end

  @impl true
  def terminate(reason, state) do
    Logger.info("Stream worker terminating for route #{state.route_id}: #{inspect(reason)}")
    cancel_reconnect_timer(state)

    if state.vehicle_stream_task do
      Task.shutdown(state.vehicle_stream_task, :brutal_kill)
    end

    if state.prediction_stream_task do
      Task.shutdown(state.prediction_stream_task, :brutal_kill)
    end

    :ok
  end

  ## Private Functions

  defp stream_loop(stream_type, route_id, parent_pid, task_ref) do
    Logger.info(
      "#{stream_type} stream task started, parent_pid: #{inspect(parent_pid)}, task_pid: #{inspect(self())}"
    )

    url =
      case stream_type do
        :vehicles -> MbtaTracker.Mbta.Client.vehicles_stream_url(route_id)
        :predictions -> MbtaTracker.Mbta.Client.predictions_stream_url(route_id)
      end

    headers = MbtaTracker.Mbta.Client.sse_headers()

    # Convert headers to charlists for :httpc
    httpc_headers = Enum.map(headers, fn {k, v} -> {to_charlist(k), to_charlist(v)} end)
    url_charlist = to_charlist(url)

    # Use :httpc with proper streaming options
    # The key is to use stream: :self in the http_options, not request_options
    http_options = [
      timeout: :infinity,
      connect_timeout: :infinity,
      autoredirect: false
    ]

    request_options = [
      stream: :self,
      sync: false
    ]

    case :httpc.request(:get, {url_charlist, httpc_headers}, http_options, request_options) do
      {:ok, request_id} ->
        send(parent_pid, {:stream_connected, stream_type, task_ref})
        receive_http_stream(stream_type, request_id, parent_pid, task_ref)

      {:error, reason} ->
        send(parent_pid, {:stream_error, stream_type, task_ref, reason})
    end
  end

  defp receive_http_stream(stream_type, request_id, parent_pid, task_ref) do
    receive do
      {:http, ^request_id, {:status, status_code, _headers}} ->
        if status_code == 200 do
          receive_http_stream(stream_type, request_id, parent_pid, task_ref)
        else
          send(parent_pid, {:stream_error, stream_type, task_ref, {:status, status_code}})
        end

      {:http, ^request_id, {:headers, _headers}} ->
        receive_http_stream(stream_type, request_id, parent_pid, task_ref)

      {:http, ^request_id, {:data, data}} ->
        # Convert data to binary string
        data_str = if is_binary(data), do: data, else: :erlang.list_to_binary(data)
        send(parent_pid, {:sse_data, stream_type, data_str})
        receive_http_stream(stream_type, request_id, parent_pid, task_ref)

      # Handle :httpc stream format: {:http, {ref, :stream, data}}
      {:http, {ref, :stream, data}} when is_reference(ref) ->
        # Convert data to binary string
        data_str = if is_binary(data), do: data, else: :erlang.list_to_binary(data)
        send(parent_pid, {:sse_data, stream_type, data_str})
        receive_http_stream(stream_type, request_id, parent_pid, task_ref)

      # Handle :httpc stream_start message (new format)
      {:http, {ref, :stream_start, _headers}} when is_reference(ref) ->
        # Stream started, continue receiving
        receive_http_stream(stream_type, request_id, parent_pid, task_ref)

      {:http, ^request_id, :done} ->
        send(parent_pid, {:stream_closed, stream_type, task_ref})

      {:http, ^request_id, {:error, reason}} ->
        send(parent_pid, {:stream_error, stream_type, task_ref, reason})

      # Ignore messages sent to parent (they shouldn't come back here, but just in case)
      {:sse_data, _, _data} ->
        receive_http_stream(stream_type, request_id, parent_pid, task_ref)

      {:stream_connected, _, _ref} ->
        receive_http_stream(stream_type, request_id, parent_pid, task_ref)

      other ->
        Logger.debug("Unexpected httpc message in stream task: #{inspect(other, limit: 3)}")
        receive_http_stream(stream_type, request_id, parent_pid, task_ref)
    end
  end

  defp parse_sse_events(buffer) do
    # Parse SSE format: "event: <type>\ndata: <json>\n\n"
    # Split by double newline which marks the end of an SSE event
    parts = String.split(buffer, "\n\n")

    # The last part might be incomplete, so we keep it in the buffer
    {complete_parts, incomplete} =
      case parts do
        [] ->
          {[], ""}

        parts_list ->
          {Enum.slice(parts_list, 0..-2//1), List.last(parts_list)}
      end

    # Parse complete events
    events =
      complete_parts
      |> Enum.map(&parse_sse_chunk/1)
      |> Enum.filter(fn result -> match?({:ok, _}, result) end)
      |> Enum.map(fn {:ok, event} -> event end)

    {events, incomplete}
  end

  defp parse_sse_chunk(chunk) do
    lines = String.split(chunk, "\n")

    event_data =
      Enum.reduce(lines, %{}, fn line, acc ->
        case String.split(line, ":", parts: 2) do
          ["event", event_type] ->
            Map.put(acc, :event_type, String.trim(event_type))

          ["data", data] ->
            Map.put(acc, :data, String.trim(data))

          _ ->
            acc
        end
      end)

    case event_data do
      %{data: data} when data != "" ->
        {:ok, event_data}

      _ ->
        :error
    end
  end

  defp process_sse_event(stream_type, %{data: json_data}, route_id) do
    case MbtaTracker.Mbta.Parser.parse_sse_event(json_data) do
      {:vehicle, vehicle} ->
        # Use route_id function to get the correct capitalized route name
        route_name = MbtaTracker.Mbta.Client.route_id(route_id)
        topic = "mbta:route:#{route_name}"
        Phoenix.PubSub.broadcast(@pubsub, topic, {:mbta_update, :vehicle, vehicle})

        Logger.debug(
          "StreamWorker broadcasted vehicle update for route #{route_id} (#{route_name}) - vehicle ID: #{vehicle.id}"
        )

      {:prediction, prediction} ->
        # Use route_id function to get the correct capitalized route name
        route_name = MbtaTracker.Mbta.Client.route_id(route_id)
        topic = "mbta:route:#{route_name}"

        Phoenix.PubSub.broadcast(@pubsub, topic, {:mbta_update, :prediction, prediction})

        stop_name = if prediction.stop, do: prediction.stop.name, else: "nil"

        Logger.debug(
          "StreamWorker broadcasted prediction update for route #{route_id} (#{route_name}) - prediction ID: #{prediction.id}, stop: #{stop_name}"
        )

      {:reset, items} when is_list(items) ->
        # Reset events contain arrays of initial state - skip for now
        # These are usually sent at the start of the stream
        Logger.debug(
          "StreamWorker (#{stream_type}) received reset event with #{length(items)} items (skipping)"
        )

      {:error, %Jason.DecodeError{} = _error} ->
        # Don't log full error for every chunk - it's too noisy
        Logger.debug(
          "StreamWorker (#{stream_type}) JSON parse error - possibly incomplete data in buffer"
        )

      {:error, reason} ->
        Logger.error("StreamWorker (#{stream_type}) parse error: #{inspect(reason)}")

      {:unknown, _} ->
        Logger.debug("StreamWorker (#{stream_type}) received unknown SSE event type")
    end
  end

  defp schedule_reconnect(stream_type, state) do
    cancel_reconnect_timer(state)

    if should_reconnect?(state.reconnect_attempt) do
      delay = calculate_reconnect_delay(state.reconnect_attempt)

      Logger.info(
        "Scheduling #{stream_type} reconnect in #{delay}ms (attempt #{state.reconnect_attempt + 1})"
      )

      timer = Process.send_after(self(), {:reconnect, stream_type}, delay)

      {:noreply,
       %{state | reconnect_attempt: state.reconnect_attempt + 1, reconnect_timer: timer}}
    else
      Logger.error("Max reconnection attempts reached for route #{state.route_id}")
      {:stop, :max_retries_exceeded, state}
    end
  end

  defp should_reconnect?(:infinity), do: true

  defp should_reconnect?(attempt) when is_integer(attempt) do
    attempt < @reconnect_max_retries
  end

  defp calculate_reconnect_delay(attempt) do
    delay = trunc(@reconnect_initial_delay * :math.pow(2, attempt))
    min(delay, @reconnect_max_delay)
  end

  defp cancel_reconnect_timer(%{reconnect_timer: nil}), do: :ok

  defp cancel_reconnect_timer(%{reconnect_timer: timer}) do
    Process.cancel_timer(timer)
    :ok
  end

  defp cancel_reconnect_timer(_), do: :ok
end
