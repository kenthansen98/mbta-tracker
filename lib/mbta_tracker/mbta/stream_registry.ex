defmodule MbtaTracker.Mbta.StreamRegistry do
  @moduledoc """
  Registry for managing MBTA stream workers by route ID.
  """

  def child_spec(_) do
    Registry.child_spec(
      keys: :unique,
      name: __MODULE__
    )
  end
end
