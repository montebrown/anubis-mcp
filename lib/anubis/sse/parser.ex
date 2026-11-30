defmodule Anubis.SSE.Parser do
  @moduledoc false

  alias Anubis.SSE.Event

  @doc """
  Parses a string containing one or more SSE events.

  Each event is separated by an empty line (two consecutive newlines).
  Returns a list of `%SSE.Event{}` structs.
  """
  def run(sse_data) when is_binary(sse_data) do
    sse_data
    |> String.split(~r/\r?\n\r?\n/, trim: true)
    |> Enum.map(&parse_event/1)
    |> Enum.reject(&(&1.data == ""))
  end

  @doc """
  Parses SSE data that arrives in pieces from a streaming response.

  `buffer` is the incomplete text left over from the previous piece. Returns the
  complete events and the new leftover text, which the caller passes back with
  the next piece.
  """
  def run(buffer, data) when is_binary(buffer) and is_binary(data) do
    # Searches only the new piece, and returns `text` itself as the leftover so
    # the next `<>` appends to it in place: a large event then costs time in
    # proportion to its size, not its size squared. Regex is not used because
    # passing `text` to it makes the next `<>` copy it. Every separator
    # (\r?\n\r?\n) ends in "\n\n" or "\n\r\n" and the buffer holds neither, so a
    # separator that ends in `data` starts at most 2 bytes before it.
    text = buffer <> data
    search_from = max(byte_size(buffer) - 2, 0)
    scope = {search_from, byte_size(text) - search_from}

    case :binary.matches(text, ["\n\n", "\n\r\n"], scope: scope) do
      [] ->
        {[], text}

      separator_ends ->
        {start, length} = List.last(separator_ends)
        complete_size = start + length

        {run(binary_part(text, 0, complete_size)), binary_part(text, complete_size, byte_size(text) - complete_size)}
    end
  end

  defp parse_event(event_block) do
    event_block
    |> String.split(~r/\r?\n/)
    |> Enum.reduce(%Event{}, &parse_event_line/2)
  end

  defp parse_event_line("", event), do: event
  # ignore SSE comments
  defp parse_event_line(<<":", _rest::binary>>, event), do: event

  defp parse_event_line(line, event) do
    case String.split(line, ":", parts: 2) do
      ["id", value] -> %{event | id: String.trim_leading(value)}
      ["event", value] -> %{event | event: String.trim_leading(value)}
      ["data", value] -> handle_data(event, String.trim_leading(value))
      ["retry", value] -> handle_retry(event, String.trim_leading(value))
      [_, _] -> event
      [_] -> event
    end
  end

  defp handle_data(%Event{data: ""} = event, data) do
    %{event | data: data}
  end

  defp handle_data(%Event{data: current_data} = event, data) do
    %{event | data: current_data <> "\n" <> data}
  end

  defp handle_retry(%Event{retry: _} = event, value) do
    case Integer.parse(value) do
      {retry, _} -> %{event | retry: retry}
      :error -> event
    end
  end
end
