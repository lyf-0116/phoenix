defmodule Phoenix.Transports.LongPoll do
  @moduledoc false
  @behaviour Plug

  # The maximum is 10MB but read_body will cap the whole request at ~8MB,
  # so this acts as a secondary protection mechanism.
  @max_base64_size 10_000_000
  @max_poll_batch_size 100
  @connect_info_opts [:check_csrf]
  @token_header "x-phoenix-longpoll-token"

  import Plug.Conn
  alias Phoenix.Socket.{V1, V2, Transport}

  def default_config() do
    [
      window_ms: 10_000,
      path: "/longpoll",
      pubsub_timeout_ms: 2_000,
      serializer: [{V1.JSONSerializer, "~> 1.0.0"}, {V2.JSONSerializer, "~> 2.0.0"}],
      transport_log: false,
      crypto: [max_age: 1_209_600]
    ]
  end

  def init(opts), do: opts

  def call(conn, {endpoint, handler, opts}) do
    conn
    |> fetch_query_params()
    |> put_resp_header("access-control-allow-origin", "*")
    |> Transport.code_reload(endpoint, opts)
    |> Transport.transport_log(opts[:transport_log])
    |> Transport.check_origin(handler, endpoint, opts, &status_json/1)
    |> dispatch(endpoint, handler, opts)
  end

  defp dispatch(%{halted: true} = conn, _, _, _) do
    conn
  end

  # Responds to pre-flight CORS requests with Allow-Origin-* headers.
  # We allow cross-origin requests as we always validate the Origin header.
  defp dispatch(%{method: "OPTIONS"} = conn, _, _, _) do
    headers = get_req_header(conn, "access-control-request-headers") |> Enum.join(", ")

    conn
    |> put_resp_header("access-control-allow-headers", headers)
    |> put_resp_header("access-control-allow-methods", "get, post, options")
    |> put_resp_header("access-control-max-age", "3600")
    |> send_resp(:ok, "")
  end

  # Starts a new session or listen to a message if one already exists.
  defp dispatch(%{method: "GET"} = conn, endpoint, handler, opts) do
    case resume_session(conn, endpoint, opts) do
      {:ok, new_conn, server_ref, token} ->
        listen(new_conn, server_ref, token, endpoint, opts)

      :error ->
        new_session(conn, endpoint, handler, opts)
    end
  end

  # Publish the message.
  defp dispatch(%{method: "POST"} = conn, endpoint, _, opts) do
    case resume_session(conn, endpoint, opts) do
      {:ok, new_conn, server_ref, _token} ->
        publish(new_conn, server_ref, endpoint, opts)

      :error ->
        conn |> put_status(:gone) |> status_json()
    end
  end

  # All other requests should fail.
  defp dispatch(conn, _, _, _) do
    send_resp(conn, :bad_request, "")
  end

  defp publish(conn, server_ref, endpoint, opts) do
    case read_body(conn, []) do
      {:ok, body, conn} ->
        seq = int_param(conn, "seq") || int_param(conn, "phx:seq")

        # We need to match on both v1 and v2 protocol, as well as wrap for backwards compat
        messages =
          case get_req_header(conn, "content-type") do
            ["application/x-ndjson"] ->
              body
              |> String.splitter(["\n", "\r\n"])
              |> Stream.take(@max_poll_batch_size)
              |> Enum.map(fn part ->
                case part do
                  "[" <> _ = txt -> {txt, :text}
                  base64 -> {safe_decode64!(base64), :binary}
                end
              end)

            _ ->
              [{body, :text}]
          end

        if seq do
          {outcomes, ack} =
            dispatch_batch(messages, seq, endpoint, server_ref, opts)

          extra = %{
            "seq" => seq,
            "ack" => ack,
            "statuses" => Enum.map(outcomes, &outcome_status/1),
            "outcomes" => Enum.map(outcomes, &Atom.to_string/1),
            "results" => results(outcomes, seq),
            "retry" => retry_seqs(outcomes, seq)
          }

          conn
          |> put_status(:ok)
          |> status_json(extra)
        else
          status =
            Enum.find_value(messages, fn msg ->
              transport_dispatch(endpoint, server_ref, msg, opts)
            end)

          conn |> put_status(status || :ok) |> status_json()
        end

      _ ->
        raise Plug.BadRequestError
    end
  end

  defp safe_decode64!(base64) do
    if byte_size(base64) <= @max_base64_size do
      Base.decode64!(base64)
    else
      raise Plug.BadRequestError
    end
  end

  defp dispatch_batch(messages, seq, endpoint, server_ref, opts) do
    deadline = now_ms() + opts[:window_ms]

    messages
    |> Enum.with_index(seq)
    |> Enum.reduce_while({[], seq - 1}, fn {msg, msg_seq}, {outcomes, ack} ->
      remaining = deadline - now_ms()

      if remaining <= 0 do
        not_attempted =
          List.duplicate(:not_attempted, length(messages) - length(outcomes))

        {:halt, {outcomes ++ not_attempted, ack}}
      else
        case transport_dispatch(endpoint, server_ref, msg, msg_seq, remaining) do
          {:executed, acked_seq} ->
            {:cont, {outcomes ++ [:executed], max(ack, acked_seq)}}

          :unknown ->
            rest = length(messages) - length(outcomes) - 1
            {:halt, {outcomes ++ [:unknown | List.duplicate(:not_attempted, rest)], ack}}
        end
      end
    end)
  end

  defp transport_dispatch(endpoint, server_ref, body, opts) do
    ref = make_ref()
    broadcast_from!(endpoint, server_ref, {:dispatch, client_ref(server_ref), body, ref})

    receive do
      {:ok, ^ref} -> nil
      {:error, ^ref} -> nil
    after
      opts[:window_ms] -> :request_timeout
    end
  end

  defp transport_dispatch(endpoint, server_ref, body, seq, timeout) do
    ref = make_ref()
    broadcast_from!(endpoint, server_ref, {:dispatch, client_ref(server_ref), body, ref, seq})

    receive do
      # The sequence makes sure that a late reply for an older dispatch is never
      # mistaken for the reply of the message we are waiting for.
      {:ok, ^ref, ^seq} -> {:executed, seq}
      {:error, ^ref, ^seq} -> {:executed, seq}
      {:gap, ^ref, ^seq} -> :unknown
    after
      timeout -> :unknown
    end
  end

  defp outcome_status(:executed), do: "ok"
  defp outcome_status(:unknown), do: "unknown"
  defp outcome_status(:not_attempted), do: "not_attempted"

  defp results(outcomes, seq) do
    outcomes
    |> Enum.with_index(seq)
    |> Enum.map(fn {outcome, msg_seq} ->
      %{
        "seq" => msg_seq,
        "status" => outcome_status(outcome),
        "outcome" => Atom.to_string(outcome)
      }
    end)
  end

  defp retry_seqs(outcomes, seq) do
    outcomes
    |> Enum.with_index(seq)
    |> Enum.flat_map(fn
      {:executed, _msg_seq} -> []
      {_outcome, msg_seq} -> [msg_seq]
    end)
  end

  ## Session handling

  defp new_session(conn, endpoint, handler, opts) do
    priv_topic =
      "phx:lp:" <>
        Base.encode64(:crypto.strong_rand_bytes(16)) <>
        (System.system_time(:millisecond) |> Integer.to_string())

    keys = Keyword.get(opts, :connect_info, [])

    conn = maybe_auth_token_from_header(conn, opts[:auth_token])

    connect_info =
      Transport.connect_info(conn, endpoint, keys, Keyword.take(opts, @connect_info_opts))

    arg = {endpoint, handler, opts, conn.params, priv_topic, connect_info}
    spec = {Phoenix.Transports.LongPoll.Server, arg}

    case DynamicSupervisor.start_child(Phoenix.Transports.LongPoll.Supervisor, spec) do
      :ignore ->
        conn |> put_status(:forbidden) |> status_json()

      {:ok, server_pid} ->
        data = {:v1, endpoint.config(:endpoint_id), server_pid, priv_topic}
        token = sign_token(endpoint, data, opts)
        conn |> put_status(:gone) |> status_token_messages_json(token, [])
    end
  end

  defp listen(conn, server_ref, token, endpoint, opts) do
    ref = make_ref()
    client_ref = client_ref(server_ref)
    broadcast_from!(endpoint, server_ref, {:flush, client_ref, ref})

    {status, messages} =
      receive do
        {:messages, messages, ^ref} ->
          {:ok, messages}

        {:now_available, ^ref} ->
          broadcast_from!(endpoint, server_ref, {:flush, client_ref, ref})

          receive do
            {:messages, messages, ^ref} -> {:ok, messages}
          after
            opts[:window_ms] ->
              broadcast_from!(endpoint, server_ref, {:expired, client_ref, ref})
              {:no_content, []}
          end
      after
        opts[:window_ms] ->
          broadcast_from!(endpoint, server_ref, {:expired, client_ref, ref})
          {:no_content, []}
      end

    conn
    |> put_status(status)
    |> status_token_messages_json(token, messages)
  end

  # Accept the token from either location so that newer clients can use the
  # header while older clients continue to use params.
  defp fetch_token(conn) do
    case get_req_header(conn, @token_header) do
      [token | _] -> token
      [] -> conn.params["token"]
    end
  end

  # Retrieves the serialized `Phoenix.LongPoll.Server` pid
  # by publishing a message in the encrypted private topic.
  defp resume_session(%Plug.Conn{} = conn, endpoint, opts) do
    with token when is_binary(token) <- fetch_token(conn),
         {:ok, {:v1, id, pid, priv_topic}} <- verify_token(endpoint, token, opts) do
      server_ref = server_ref(endpoint.config(:endpoint_id), id, pid, priv_topic)

      new_conn =
        Plug.Conn.register_before_send(conn, fn conn ->
          unsubscribe(endpoint, server_ref)
          conn
        end)

      ref = make_ref()
      :ok = subscribe(endpoint, server_ref)
      broadcast_from!(endpoint, server_ref, {:subscribe, client_ref(server_ref), ref})

      receive do
        {:subscribe, ^ref} -> {:ok, new_conn, server_ref, token}
      after
        opts[:pubsub_timeout_ms] -> :error
      end
    else
      _ -> :error
    end
  end

  ## Helpers

  defp server_ref(endpoint_id, id, pid, topic) when is_pid(pid) do
    cond do
      node(pid) in Node.list() -> pid
      endpoint_id == id and Process.alive?(pid) -> pid
      true -> topic
    end
  end

  defp client_ref(topic) when is_binary(topic), do: topic
  defp client_ref(pid) when is_pid(pid), do: self()

  defp subscribe(endpoint, topic) when is_binary(topic),
    do: Phoenix.PubSub.subscribe(endpoint.config(:pubsub_server), topic)

  defp subscribe(_endpoint, pid) when is_pid(pid),
    do: :ok

  defp unsubscribe(endpoint, topic) when is_binary(topic),
    do: Phoenix.PubSub.unsubscribe(endpoint.config(:pubsub_server), topic)

  defp unsubscribe(_endpoint, pid) when is_pid(pid),
    do: :ok

  defp broadcast_from!(endpoint, topic, msg) when is_binary(topic),
    do: Phoenix.PubSub.broadcast_from!(endpoint.config(:pubsub_server), self(), topic, msg)

  defp broadcast_from!(_endpoint, pid, msg) when is_pid(pid),
    do: send(pid, msg)

  defp sign_token(endpoint, data, opts) do
    Phoenix.Token.sign(
      endpoint,
      Atom.to_string(endpoint.config(:pubsub_server)),
      data,
      opts[:crypto]
    )
  end

  defp verify_token(endpoint, signed, opts) do
    Phoenix.Token.verify(
      endpoint,
      Atom.to_string(endpoint.config(:pubsub_server)),
      signed,
      opts[:crypto]
    )
  end

  defp maybe_auth_token_from_header(conn, true) do
    case Plug.Conn.get_req_header(conn, "x-phoenix-authtoken") do
      [] ->
        conn

      [token | _] ->
        Plug.Conn.put_private(conn, :phoenix_transport_auth_token, token)
    end
  end

  defp maybe_auth_token_from_header(conn, _), do: conn

  defp status_json(conn) do
    send_json(conn, %{"status" => conn.status || 200})
  end

  defp status_json(conn, extra) do
    send_json(conn, Map.put(extra, "status", conn.status || 200))
  end

  defp status_token_messages_json(conn, token, messages) do
    send_json(conn, %{"status" => conn.status || 200, "token" => token, "messages" => messages})
  end

  defp int_param(conn, key) do
    with value when is_binary(value) <- conn.params[key],
         {int, ""} <- Integer.parse(value) do
      int
    else
      _ -> nil
    end
  end

  defp now_ms, do: System.monotonic_time(:millisecond)

  defp send_json(conn, data) do
    conn
    |> put_resp_header("content-type", "application/json; charset=utf-8")
    # When the token travels in a header, the poll URL is identical for every
    # session, so responses must never be stored or shared by a cache.
    |> put_resp_header("cache-control", "no-store")
    |> send_resp(200, Phoenix.json_library().encode_to_iodata!(data))
  end
end
