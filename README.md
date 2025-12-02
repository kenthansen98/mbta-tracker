# MBTA Real-Time Train Tracker

A real-time MBTA (Massachusetts Bay Transportation Authority) train tracker built with Phoenix LiveView. This web application displays live vehicle positions and arrival predictions for MBTA subway lines using Server-Sent Events (SSE) streaming from the MBTA V3 API.

## Features

- **Real-time Updates**: Uses SSE streaming from MBTA API for live data (no polling)
- **Multiple Subway Lines**: Support for Red, Orange, Blue, and Green Line branches
- **Live Vehicle Tracking**: Shows active vehicles with current status and location
- **Arrival Predictions**: Displays upcoming arrivals at stations along selected routes
- **Departure Board UI**: Clean, monospace-styled interface resembling transit departure boards
- **Automatic Reconnection**: Exponential backoff reconnection logic for stream failures
- **PubSub Architecture**: Efficient broadcasting of updates to connected LiveView clients

## Architecture

- **GenServer Stream Workers**: Maintain persistent SSE connections to MBTA API
- **Phoenix.PubSub**: Broadcasts updates from stream workers to LiveView clients
- **DynamicSupervisor**: Manages stream worker lifecycle per route
- **LiveView**: Real-time UI that subscribes to PubSub topics and renders updates
- **JSON:API Parser**: Handles MBTA's JSON:API formatted responses

## Prerequisites

- Elixir 1.15+ and Erlang/OTP 26+
- Phoenix 1.8+
- PostgreSQL (for Ecto, though not required for core functionality)
- MBTA API Key (optional but recommended for higher rate limits)

## Setup

### 1. Install Dependencies

```bash
mix deps.get
```

### 2. Configure Database (Optional)

If you want to use Ecto features:

```bash
mix ecto.create
mix ecto.migrate
```

### 3. Configure MBTA API Key (Optional)

The application works without an API key, but MBTA recommends using one for higher rate limits.

Get your API key from: https://api-v3.mbta.com/developers/v3-api

Set it as an environment variable:

```bash
export MBTA_API_KEY=your_api_key_here
```

Or add it to your shell profile (`~/.zshrc` or `~/.bashrc`):

```bash
echo 'export MBTA_API_KEY=your_api_key_here' >> ~/.zshrc
source ~/.zshrc
```

### 4. Build Assets

```bash
mix assets.build
```

### 5. Start the Server

```bash
mix phx.server
```

Or start with IEx for interactive debugging:

```bash
iex -S mix phx.server
```

Visit [`http://localhost:4000`](http://localhost:4000) in your browser.

## Usage

1. **Select a Route**: Click on any subway line button (Red, Orange, Blue, or Green Line branches)
2. **View Predictions**: See upcoming arrivals at stations along the selected route
3. **Monitor Vehicles**: View active vehicles and their current status
4. **Real-time Updates**: Data updates automatically as new information arrives from MBTA

## Configuration

### Environment Variables

- `MBTA_API_KEY`: (Optional) Your MBTA API key for higher rate limits
- `PORT`: (Optional) Port to run the server on (default: 4000)

### Application Configuration

Edit `config/config.exs` to customize:

- `api_base_url`: MBTA API base URL (default: "https://api-v3.mbta.com")
- `reconnect_initial_delay`: Initial reconnection delay in ms (default: 1000)
- `reconnect_max_delay`: Maximum reconnection delay in ms (default: 30000)
- `reconnect_max_retries`: Maximum reconnection attempts (default: :infinity)

## Project Structure

```
lib/
├── mbta_tracker/
│   ├── application.ex              # Supervision tree
│   └── mbta/
│       ├── client.ex               # MBTA API client
│       ├── parser.ex                # JSON:API parser
│       ├── stream_worker.ex         # SSE stream GenServer
│       ├── stream_manager.ex        # Stream worker manager
│       └── stream_registry.ex       # Registry for stream workers
└── mbta_tracker_web/
    ├── live/
    │   └── page_live.ex             # Main LiveView
    └── router.ex                    # Routes
```

## How It Works

1. **Stream Connection**: When a route is selected, a `StreamWorker` GenServer starts and establishes an SSE connection to the MBTA API
2. **Event Parsing**: Incoming SSE events are parsed and converted to structured data
3. **PubSub Broadcasting**: Parsed data is broadcast to a route-specific PubSub topic
4. **LiveView Subscription**: The LiveView subscribes to the topic and receives updates
5. **UI Rendering**: The LiveView renders the latest vehicle positions and predictions
6. **Reconnection**: If the stream disconnects, the worker automatically reconnects with exponential backoff

## API Endpoints Used

- `GET /vehicles?filter[route]={route_id}` - SSE stream of vehicle positions
- Supports filtering by route and including related entities (trips, stops)

## Development

### Running Tests

```bash
mix test
```

### Code Formatting

```bash
mix format
```

### Interactive Development

Start the server with IEx:

```bash
iex -S mix phx.server
```

You can interact with the stream workers:

```elixir
# Start a stream for Red Line
MbtaTracker.Mbta.StreamManager.start_stream(:red)

# Check if stream is running
MbtaTracker.Mbta.StreamManager.stream_running?(:red)

# Stop a stream
MbtaTracker.Mbta.StreamManager.stop_stream(:red)
```

## Troubleshooting

### Stream Not Connecting

- Check your internet connection
- Verify MBTA API is accessible: `curl https://api-v3.mbta.com/vehicles?filter[route]=Red`
- Check logs for connection errors
- Ensure API key is valid (if using one)

### No Data Appearing

- Wait a few seconds for the stream to establish
- Check that vehicles are active on the selected route
- Verify PubSub is working: check logs for broadcast messages
- Try selecting a different route

### High Memory Usage

- Stream workers maintain connections and buffers
- Limit the number of active routes
- Adjust buffer limits in `stream_worker.ex` if needed

## License

This project is open source and available under the MIT License.

## Acknowledgments

- Built with [Phoenix LiveView](https://hexdocs.pm/phoenix_live_view/)
- Data provided by [MBTA V3 API](https://www.mbta.com/developers/v3-api)
- Uses [Tailwind CSS](https://tailwindcss.com/) for styling
