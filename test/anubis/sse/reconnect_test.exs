defmodule Anubis.SSE.ReconnectTest do
  use ExUnit.Case, async: false

  @moduletag capture_log: true

  setup do
    bypass = Bypass.open()
    {:ok, bypass: bypass}
  end

  describe "clean close reconnect" do
    test "resets attempt counter after successful reconnection", %{bypass: bypass} do
      url = "http://localhost:#{bypass.port}/sse"
      test_pid = self()
      connection_count = :counters.new(1, [:atomics])

      Bypass.expect(bypass, "GET", "/sse", fn conn ->
        count = :counters.get(connection_count, 1) + 1
        :counters.put(connection_count, 1, count)
        send(test_pid, {:connection, count})

        conn = Plug.Conn.put_resp_header(conn, "content-type", "text/event-stream")
        conn = Plug.Conn.send_chunked(conn, 200)

        {:ok, conn} =
          Plug.Conn.chunk(conn, "event: message\ndata: msg-#{count}\n\n")

        conn
      end)

      # max_reconnections: 2 means if the bug exists (attempt increments on
      # clean close), the stream halts after 2 total clean disconnects.
      # With the fix (reset to 1), it reconnects indefinitely.
      task =
        Task.async(fn ->
          Anubis.SSE.connect(url, %{},
            max_reconnections: 2,
            default_backoff: 10,
            max_backoff: 10
          )
          |> Stream.take_while(fn
            {:error, :halted} -> false
            _ -> true
          end)
          |> Enum.reduce(0, fn _event, acc -> acc + 1 end)
        end)

      target_connections = 4

      for i <- 1..target_connections do
        assert_receive {:connection, ^i}, 5_000
      end

      Task.shutdown(task, :brutal_kill)

      final_count = :counters.get(connection_count, 1)
      assert final_count >= target_connections
    end

    test "error reconnects still exhaust max_reconnections", %{bypass: bypass} do
      url = "http://localhost:#{bypass.port}/sse"

      Bypass.down(bypass)

      task =
        Task.async(fn ->
          Anubis.SSE.connect(url, %{},
            max_reconnections: 3,
            default_backoff: 10,
            max_backoff: 10
          )
          |> Enum.find(fn
            {:error, :halted} -> true
            _ -> false
          end)
        end)

      result = Task.await(task, 15_000)
      assert result == {:error, :halted}
    end
  end
end
