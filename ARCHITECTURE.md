# MBTA Tracker Architecture Guide

## For TypeScript/React Developers New to Elixir/Phoenix

This guide explains the application structure using concepts you're familiar with from TypeScript/React.

---

## High-Level Architecture

### TypeScript/React Equivalent
```
React App
  ├── Components (UI)
  ├── Hooks (State Management)
  ├── Services (API Calls)
  └── Context/Redux (Global State)
```

### Elixir/Phoenix Structure
```
Phoenix Application
  ├── LiveView (UI + State - like React Components)
  ├── GenServer (Background Processes - like Services/Workers)
  ├── PubSub (Message Broadcasting - like EventEmitter/Context)
  └── Supervision Tree (Process Management - like Service Workers)
```

---

## Key Concepts Comparison

### 1. **Modules vs Classes/Interfaces**

**TypeScript:**
```typescript
class StreamWorker {
  private state: State;
  async start() { ... }
}
```

**Elixir:**
```elixir
defmodule MbtaTracker.Mbta.StreamWorker do
  defstruct [:route_id, :stream_task, :buffer]
  
  def start_link(route_id) do
    GenServer.start_link(__MODULE__, route_id)
  end
end
```

**Key Differences:**
- Elixir uses **modules** (collections of functions) instead of classes
- **Pattern matching** replaces if/else chains
- **Immutability** - data structures are never mutated, new ones are created
- Functions are **first-class** and can be passed around easily

---

### 2. **State Management: React Hooks vs LiveView**

**React with Hooks:**
```typescript
function PageLive() {
  const [route, setRoute] = useState('red');
  const [vehicles, setVehicles] = useState([]);
  
  useEffect(() => {
    subscribeToUpdates(route, (data) => {
      setVehicles(data);
    });
  }, [route]);
  
  return <div>...</div>;
}
```

**Phoenix LiveView:**
```elixir
defmodule MbtaTrackerWeb.PageLive do
  def mount(_params, _session, socket) do
    # Like useState - sets initial state
    {:ok, assign(socket, route: :red, vehicles: [])}
  end
  
  def handle_info({:mbta_update, :vehicle, vehicle}, socket) do
    # Like setState - updates state
    vehicles = update_vehicles(socket.assigns.vehicles, vehicle)
    {:noreply, assign(socket, vehicles: vehicles)}
  end
  
  def render(assigns) do
    # Like JSX - renders template
    ~H"""
    <div>...</div>
    """
  end
end
```

**Key Differences:**
- **Server-side state** - state lives on the server, not the browser
- **Message passing** - updates come via `handle_info` messages (like events)
- **Templates** - HEEx templates (like JSX) but rendered on the server
- **Automatic diffing** - Phoenix sends only the changed HTML to the browser

---

### 3. **Background Processes: GenServer vs Web Workers/Services**

**TypeScript Service:**
```typescript
class StreamService {
  private connection: WebSocket;
  
  async connect() {
    this.connection = new WebSocket(url);
    this.connection.onmessage = (event) => {
      this.broadcast(event.data);
    };
  }
}
```

**Elixir GenServer:**
```elixir
defmodule MbtaTracker.Mbta.StreamWorker do
  use GenServer  # Like a class that runs as a separate process
  
  def init(route_id) do
    # Like constructor - runs when process starts
    send(self(), :connect)  # Schedule async work
    {:ok, %{route_id: route_id, buffer: ""}}
  end
  
  def handle_info(:connect, state) do
    # Like an event handler - handles async messages
    # Start streaming connection
    {:noreply, new_state}
  end
  
  def handle_info({:sse_data, data}, state) do
    # Process incoming data
    process_data(data)
    {:noreply, state}
  end
end
```

**Key Differences:**
- **Process-based** - each GenServer runs as a separate OS process (lightweight)
- **Message passing** - processes communicate via messages (like actors)
- **Fault tolerance** - if a process crashes, supervisor restarts it
- **No shared state** - processes are isolated (like microservices)

---

### 4. **Event Broadcasting: PubSub vs Context/EventEmitter**

**React Context:**
```typescript
const MBTAContext = createContext();

function Provider({ children }) {
  const [data, setData] = useState({});
  
  useEffect(() => {
    eventEmitter.on('mbta:update', (data) => {
      setData(data);
    });
  }, []);
  
  return <Context.Provider value={data}>{children}</Context.Provider>;
}
```

**Phoenix PubSub:**
```elixir
# In StreamWorker (Publisher)
Phoenix.PubSub.broadcast(
  MbtaTracker.PubSub,           # Like the event bus
  "mbta:route:Red",             # Topic (like event name)
  {:mbta_update, :vehicle, data} # Message (like event payload)
)

# In LiveView (Subscriber)
def mount(_params, _session, socket) do
  Phoenix.PubSub.subscribe(MbtaTracker.PubSub, "mbta:route:Red")
  {:ok, socket}
end

def handle_info({:mbta_update, :vehicle, vehicle}, socket) do
  # Automatically called when message is broadcast
  {:noreply, assign(socket, vehicles: [vehicle | socket.assigns.vehicles])}
end
```

**Key Differences:**
- **Topic-based** - subscribe to topics (like channels)
- **Automatic delivery** - messages automatically delivered to subscribers
- **Distributed** - works across multiple servers (like Redis pub/sub)

---

## Application Flow

### 1. **Application Startup** (`application.ex`)

**Like: `main.tsx` or `index.ts`**

```elixir
defmodule MbtaTracker.Application do
  def start(_type, _args) do
    children = [
      Phoenix.PubSub,              # Message bus (like Context Provider)
      StreamRegistry,              # Process registry (like Service Registry)
      DynamicSupervisor,           # Process manager (like Service Worker)
      MbtaTrackerWeb.Endpoint     # HTTP server (like Express/Fastify)
    ]
    
    Supervisor.start_link(children)  # Start all processes
  end
end
```

**What happens:**
1. Application starts → Supervisor starts all child processes
2. Each process runs independently (like microservices)
3. If a process crashes, supervisor restarts it automatically

---

### 2. **Routing** (`router.ex`)

**Like: React Router or Express routes**

```elixir
defmodule MbtaTrackerWeb.Router do
  scope "/", MbtaTrackerWeb do
    pipe_through :browser  # Middleware pipeline (like Express middleware)
    
    live "/", PageLive, :index  # Route to LiveView (like component route)
  end
end
```

**Pipeline (like middleware):**
- `:accepts` - Content negotiation
- `:fetch_session` - Get session data
- `:protect_from_forgery` - CSRF protection

---

### 3. **LiveView Component** (`page_live.ex`)

**Like: React Component with Hooks**

#### Mount (like `useEffect` on mount)
```elixir
def mount(_params, _session, socket) do
  if connected?(socket) do  # Only when WebSocket connected
    # Subscribe to updates (like useEffect subscription)
    Phoenix.PubSub.subscribe(@pubsub, "mbta:route:Red")
    
    # Start background worker (like starting a service)
    StreamManager.start_stream(:red)
    
    # Set initial state (like useState)
    {:ok, assign(socket, route: :red, vehicles: [])}
  end
end
```

#### Event Handlers (like event handlers)
```elixir
def handle_event("select_route", %{"route" => route}, socket) do
  # Like onClick handler
  # Update state and return new socket
  {:noreply, assign(socket, route: route)}
end
```

#### Message Handlers (like subscription callbacks)
```elixir
def handle_info({:mbta_update, :vehicle, vehicle}, socket) do
  # Like event listener callback
  # Automatically called when PubSub message arrives
  vehicles = [vehicle | socket.assigns.vehicles]
  {:noreply, assign(socket, vehicles: vehicles)}
end
```

#### Render (like JSX)
```elixir
def render(assigns) do
  ~H"""
  <div>
    <button phx-click="select_route">Select Route</button>
    <div :for={vehicle <- @vehicles}>
      {vehicle.label}
    </div>
  </div>
  """
end
```

**Key Attributes:**
- `phx-click` - Like `onClick` (sends event to server)
- `:for` - Like `.map()` (loops over list)
- `@vehicles` - Like `{vehicles}` (accesses state)

---

### 4. **Background Worker** (`stream_worker.ex`)

**Like: Web Worker or Background Service**

```elixir
defmodule MbtaTracker.Mbta.StreamWorker do
  use GenServer  # Makes this a long-running process
  
  def init(route_id) do
    # Runs when process starts (like constructor)
    send(self(), :connect)  # Schedule async work
    {:ok, %{route_id: route_id}}
  end
  
  def handle_info(:connect, state) do
    # Like async function - handles messages
    task = Task.async(fn -> 
      # Start SSE connection (like WebSocket)
      stream_loop(state.route_id)
    end)
    {:noreply, %{state | stream_task: task}}
  end
  
  def handle_info({:sse_data, data}, state) do
    # Process incoming stream data
    parse_and_broadcast(data)
    {:noreply, state}
  end
end
```

**Process Lifecycle:**
1. **Start** - Supervisor starts the GenServer
2. **Init** - Sets up initial state
3. **Receive Messages** - Handles async messages via `handle_info`
4. **Crash** - Supervisor automatically restarts it

---

### 5. **Data Flow**

```
┌─────────────────┐
│   MBTA API      │
│  (SSE Stream)   │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│  StreamWorker   │  ← GenServer (background process)
│  (GenServer)     │     - Maintains SSE connection
└────────┬────────┘     - Parses SSE events
         │              - Broadcasts to PubSub
         │ broadcast
         ▼
┌─────────────────┐
│    PubSub       │  ← Message bus
│  (Topic-based)  │     - Routes messages to subscribers
└────────┬────────┘
         │
         │ subscribe
         ▼
┌─────────────────┐
│   PageLive      │  ← LiveView (UI component)
│  (LiveView)     │     - Subscribes to topic
└────────┬────────┘     - Receives updates via handle_info
         │              - Updates state (assign)
         │              - Renders template
         ▼
┌─────────────────┐
│    Browser      │  ← WebSocket connection
│   (WebSocket)   │     - Receives HTML diffs
└─────────────────┘     - Updates DOM automatically
```

---

## Key Elixir Concepts

### Pattern Matching (like destructuring, but more powerful)

```elixir
# Like destructuring
{:ok, data} = fetch_data()  # Matches only if first element is :ok

# Like switch/case, but more powerful
case result do
  {:ok, data} -> process(data)
  {:error, reason} -> handle_error(reason)
end

# In function definitions (like overloads)
def process({:vehicle, vehicle}), do: handle_vehicle(vehicle)
def process({:prediction, pred}), do: handle_prediction(pred)
```

### Immutability

```elixir
# In TypeScript (mutable)
vehicles.push(newVehicle);  # Modifies array

# In Elixir (immutable)
vehicles = [newVehicle | vehicles]  # Creates new list
# or
vehicles = vehicles ++ [newVehicle]  # Creates new list
```

### Pipe Operator (like method chaining)

```elixir
# TypeScript
const result = data
  .filter(x => x > 0)
  .map(x => x * 2)
  .reduce((a, b) => a + b);

# Elixir
result = data
  |> Enum.filter(&(&1 > 0))
  |> Enum.map(&(&1 * 2))
  |> Enum.reduce(0, &(&1 + &2))
```

### Atoms (like string constants, but more efficient)

```elixir
# Like TypeScript enums or const
:red        # Atom (like "red" but interned)
:orange     # Atom
:blue       # Atom

# Used for status, types, etc.
{:ok, data}      # Success tuple
{:error, reason} # Error tuple
```

---

## File Structure

```
lib/
├── mbta_tracker/
│   ├── application.ex          # App startup (like main.ts)
│   └── mbta/
│       ├── client.ex           # API client (like api.ts)
│       ├── parser.ex           # Data parser (like transformers.ts)
│       ├── stream_worker.ex     # Background worker (like service.ts)
│       └── stream_manager.ex    # Worker manager (like service registry)
│
└── mbta_tracker_web/
    ├── router.ex               # Routes (like routes.tsx)
    ├── endpoint.ex             # HTTP server config
    └── live/
        └── page_live.ex        # LiveView component (like Page.tsx)
```

---

## Common Patterns

### 1. **State Updates**

**React:**
```typescript
setVehicles([...vehicles, newVehicle]);
```

**Elixir:**
```elixir
vehicles = [newVehicle | socket.assigns.vehicles]
assign(socket, vehicles: vehicles)
```

### 2. **Conditional Rendering**

**React:**
```tsx
{loading && <div>Loading...</div>}
```

**Elixir:**
```elixir
<%= if @loading do %>
  <div>Loading...</div>
<% end %>
```

### 3. **Lists**

**React:**
```tsx
{vehicles.map(v => <div key={v.id}>{v.label}</div>)}
```

**Elixir:**
```elixir
<div :for={vehicle <- @vehicles} id={vehicle.id}>
  {vehicle.label}
</div>
```

### 4. **Event Handlers**

**React:**
```tsx
<button onClick={() => selectRoute('red')}>Red</button>
```

**Elixir:**
```elixir
<button phx-click="select_route" phx-value-route="red">Red</button>
```

---

## Summary

**Elixir/Phoenix is like:**
- **React** - Components (LiveView) with state management
- **Node.js Services** - Background processes (GenServer)
- **Redis Pub/Sub** - Message broadcasting (PubSub)
- **Kubernetes** - Process supervision and restart (Supervisor)
- **WebSockets** - Real-time updates (built into LiveView)

**Key Advantages:**
- **Fault-tolerant** - Processes crash and restart automatically
- **Concurrent** - Thousands of lightweight processes
- **Real-time** - Built-in WebSocket support
- **Type-safe** - Pattern matching catches errors at runtime
- **Functional** - Immutable data prevents bugs

The main difference: **Everything runs on the server**, and the browser receives HTML diffs via WebSocket. This means less JavaScript, better SEO, and simpler state management.

