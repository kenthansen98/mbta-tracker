# Debugging Guide: "Connecting to MBTA stream..." Issue

## What I Added

I've added comprehensive logging to help debug why the UI shows "Connecting to MBTA stream...". Here's what to look for:

## Log Messages to Watch For

### 1. On Page Load (mount)

Look for:

```
[info] PageLive mounting - subscribing to topic: mbta:route:Red
[info] Stream worker started for route: red
[info] Subscribed to PubSub topic: mbta:route:Red
```

### 2. When Messages Arrive

You should see:

```
[info] PageLive received vehicle update - vehicle ID: R-5486B267, current vehicles count: 0
[info] Updated vehicles count: 1, loading set to false
```

OR

```
[info] PageLive received prediction update - prediction ID: ..., current predictions count: 0
[info] Updated predictions count: 1, stations count: 1, loading set to false
```

### 3. If Messages Don't Match

You'll see:

```
[warning] PageLive received unexpected message: {:some_other_message, ...}
[debug] Current socket assigns: route=red, loading=true, vehicles=0, predictions=0
```

## How to Debug

### Step 1: Check if StreamWorker is Broadcasting

Look in the logs for messages from `StreamWorker`:

```
[debug] Broadcasted vehicle update for route Red
[debug] Broadcasted prediction update for route Red
```

If you DON'T see these, the StreamWorker isn't receiving/processing data.

### Step 2: Check if PubSub Subscription Works

After mount, you should see:

```
[info] Subscribed to PubSub topic: mbta:route:Red
```

### Step 3: Check if Messages Arrive

Watch for `handle_info` calls. If you see the "unexpected message" warning, the message format might be wrong.

### Step 4: Check Socket State

The debug logs will show:

```
Current socket assigns: route=red, loading=true, vehicles=0, predictions=0
```

If `loading` stays `true`, `handle_info` isn't being called or isn't setting `loading: false`.

## Common Issues

### Issue 1: No messages arriving

**Symptoms:** No `handle_info` logs at all
**Possible causes:**

- StreamWorker not broadcasting (check StreamWorker logs)
- Topic mismatch (check topic names match exactly)
- PubSub not working

### Issue 2: Unexpected messages

**Symptoms:** See "unexpected message" warnings
**Possible causes:**

- Message format changed
- Wrong message structure

### Issue 3: Messages arrive but loading stays true

**Symptoms:** See `handle_info` logs but UI still shows "Connecting..."
**Possible causes:**

- `assign` not working
- Template not reading `@loading` correctly

## Quick Test

Add this to your IEx console (if running `iex -S mix phx.server`):

```elixir
# Manually send a test message
Phoenix.PubSub.broadcast(
  MbtaTracker.PubSub,
  "mbta:route:Red",
  {:mbta_update, :vehicle, %{id: "test", label: "Test Vehicle"}}
)
```

If the UI updates, PubSub is working and the issue is with StreamWorker.
If the UI doesn't update, check the LiveView logs to see if the message arrived.

## Log Levels

- `Logger.info` - Important events (subscriptions, updates)
- `Logger.debug` - Detailed data (full vehicle/prediction objects)
- `Logger.warning` - Unexpected but handled situations

To see debug logs, make sure your log level includes `:debug` in `config/dev.exs`.
