defmodule Anubis.SSE.ParserTest do
  use ExUnit.Case, async: true

  alias Anubis.MCP.Message
  alias Anubis.SSE.Parser

  @moduletag capture_log: true

  test "parses a simple event with only data" do
    sse = "data: hello world\n\n"
    assert [event] = Parser.run(sse)

    assert event.data == "hello world"
    # default event type
    assert event.event == "message"
    assert event.id == nil
    assert event.retry == nil
  end

  test "parses event with multiple data lines" do
    sse = "data: first line\ndata: second line\n\n"
    assert [event] = Parser.run(sse)
    assert event.data == "first line\nsecond line"
  end

  test "parses event with id and custom event type" do
    sse = "id: 42\nevent: custom\ndata: sample event\n\n"
    assert [event] = Parser.run(sse)

    assert event.id == "42"
    assert event.event == "custom"
    assert event.data == "sample event"
  end

  test "parses event with retry value" do
    sse = "retry: 3000\ndata: test retry\n\n"
    assert [event] = Parser.run(sse)

    assert event.retry == 3000
    assert event.data == "test retry"
  end

  test "ignores comment lines" do
    sse = ": this is a comment\ndata: real data\n\n"
    assert [event] = Parser.run(sse)

    assert event.data == "real data"
  end

  test "parses multiple events" do
    sse = """
    data: first event

    data: second event
    """

    events = Parser.run(sse)

    assert length(events) == 2
    assert Enum.at(events, 0).data == "first event"
    assert Enum.at(events, 1).data == "second event"
  end

  test "handles fields with no colon value" do
    sse = "data\n\n"
    assert Enum.empty?(Parser.run(sse))
  end

  describe "handles MCP message event correctly" do
    test "handles MCP endpoint event correctly" do
      sse = "event: endpoint\r\ndata: /messages/?session_id=123\r\n\r\n"

      assert [event] = Parser.run(sse)
      assert event.event == "endpoint"
      assert event.data == "/messages/?session_id=123"
    end

    test "handles MCP request correctly" do
      assert {:ok, msg} = Message.encode_request(%{"method" => "ping"}, "req-123")
      sse = "event: message\r\ndata: #{msg}\r\n\r\n"

      assert [event] = Parser.run(sse)
      assert event.event == "message"

      assert {:ok, [req]} = Message.decode(event.data)
      assert req["id"] == "req-123"
      assert req["method"] == "ping"
    end

    test "handles MCP notification correctly" do
      assert {:ok, msg} =
               Message.encode_notification(%{
                 "method" => "notifications/cancelled",
                 "params" => %{"requestId" => 123, "reason" => "user_cancelled"}
               })

      sse = "event: message\r\ndata: #{msg}\r\n\r\n"

      assert [event] = Parser.run(sse)
      assert event.event == "message"

      assert {:ok, [notif]} = Message.decode(event.data)
      assert notif["method"] == "notifications/cancelled"
      assert notif["params"]["requestId"] == 123
      assert notif["params"]["reason"] == "user_cancelled"
    end

    test "handles MCP response correctly" do
      assert {:ok, msg} = Message.encode_response(%{"result" => "pong"}, "req-123")

      sse = "event: message\r\ndata: #{msg}\r\n\r\n"

      assert [event] = Parser.run(sse)
      assert event.event == "message"

      assert {:ok, [res]} = Message.decode(event.data)
      assert res["id"] == "req-123"
      assert res["result"] == "pong"
    end

    test "handles multiple MCP events correctly" do
      sse = """
      event: endpoint
      data: /messages/?session_id=123

      event: message
      data: {"jsonrpc":"2.0","method":"ping","params":{},"id":1}

      event: message
      data: {"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":123,"reason":"user_cancelled"}}

      event: message
      data: {"jsonrpc":"2.0","result":"pong","id":1}
      """

      events = Parser.run(sse)

      assert length(events) == 4
      assert Enum.at(events, 0).event == "endpoint"
      assert Enum.at(events, 1).event == "message"
      assert Enum.at(events, 2).event == "message"
      assert Enum.at(events, 3).event == "message"
    end
  end

  describe "run/2 with streamed pieces" do
    test "buffers an event split in the middle of its JSON" do
      json = tools_list_json()
      sse = "event: message\ndata: " <> json <> "\n\n"
      split_at = div(byte_size(sse), 2)
      <<first::binary-size(split_at), second::binary>> = sse

      assert {[], ^first} = Parser.run("", first)
      assert {[event], ""} = Parser.run(first, second)

      assert event.event == "message"
      assert event.data == json
      assert {:ok, %{"result" => %{"tools" => [_, _, _]}}} = JSON.decode(event.data)
    end

    test "handles a separator split across pieces" do
      assert {[], rest} = Parser.run("", "data: a\r\n\r")
      assert {[a, b], ""} = Parser.run(rest, "\ndata: b\n\n")

      assert a.data == "a"
      assert b.data == "b"
    end

    test "gives the same events as parsing the whole stream, wherever it is split" do
      stream =
        "data: one\r\n\r\nevent: custom\r\ndata: two\n\n\n\n: comment\n\nid: 3\ndata: three\r\n\n" <>
          "data: four\n\r\ndata: five\r\n\r\n"

      whole = Parser.run(stream)

      for first_cut <- 0..byte_size(stream), second_cut <- first_cut..byte_size(stream) do
        pieces = [
          binary_part(stream, 0, first_cut),
          binary_part(stream, first_cut, second_cut - first_cut),
          binary_part(stream, second_cut, byte_size(stream) - second_cut)
        ]

        {events, rest} =
          Enum.reduce(pieces, {[], ""}, fn piece, {events, buffer} ->
            {new_events, rest} = Parser.run(buffer, piece)
            {events ++ new_events, rest}
          end)

        assert {events, rest} == {whole, ""}, "split at #{first_cut} and #{second_cut}"
      end
    end

    test "returns complete events and keeps a trailing partial event" do
      piece = "data: one\n\nevent: message\ndata: two\n\ndata: {\"par"

      assert {[one, two], "data: {\"par"} = Parser.run("", piece)
      assert one.data == "one"
      assert two.data == "two"
    end
  end

  defp tools_list_json do
    tools =
      for name <- ["browser_navigate", "browser_click", "browser_type"] do
        %{
          "name" => name,
          "description" => "Performs #{name} in the current page",
          "inputSchema" => %{
            "type" => "object",
            "properties" => %{
              "url" => %{"type" => "string", "description" => "The URL to navigate to"},
              "element" => %{"type" => "string", "description" => "Human-readable element description"},
              "ref" => %{"type" => "string", "description" => "Exact target element reference"},
              "text" => %{"type" => "string", "description" => "Text to type into the element"}
            },
            "required" => ["element", "ref"],
            "additionalProperties" => false
          }
        }
      end

    JSON.encode!(%{"jsonrpc" => "2.0", "id" => "req_1", "result" => %{"tools" => tools}})
  end
end
