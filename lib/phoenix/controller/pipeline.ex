defmodule Phoenix.Controller.Pipeline do
  @moduledoc false

  @doc false
  defmacro __using__(_) do
    quote do
      @behaviour Plug

      require Phoenix.Endpoint
      import Phoenix.Controller.Pipeline

      Module.register_attribute(__MODULE__, :plugs, accumulate: true)
      @before_compile Phoenix.Controller.Pipeline
      @phoenix_fallback :unregistered

      @doc false
      def init(opts), do: opts

      @doc false
      def call(conn, action) when is_atom(action) do
        conn
        |> merge_private(
          phoenix_controller: __MODULE__,
          phoenix_action: action
        )
        |> phoenix_controller_pipeline(action)
      end

      @doc false
      def action(%Plug.Conn{private: %{phoenix_action: action}} = conn, _options) do
        apply(__MODULE__, action, [conn, conn.params])
      end

      defoverridable init: 1, call: 2, action: 2
    end
  end

  @doc false
  def __action_fallback__(plug, caller) do
    plug = Macro.expand(plug, %{caller | function: {:init, 1}})

    quote bind_quoted: [plug: plug] do
      @phoenix_fallback Phoenix.Controller.Pipeline.validate_fallback(
                          plug,
                          __MODULE__,
                          Module.get_attribute(__MODULE__, :phoenix_fallback)
                        )
    end
  end

  @doc false
  def validate_fallback(plug, module, fallback) do
    cond do
      fallback == nil ->
        raise """
        action_fallback can only be called when using Phoenix.Controller.
        Add `use Phoenix.Controller` to #{inspect(module)}
        """

      fallback != :unregistered ->
        raise "action_fallback can only be called a single time per controller."

      not is_atom(plug) ->
        raise ArgumentError,
              "expected action_fallback to be a module or function plug, got #{inspect(plug)}"

      fallback == :unregistered ->
        case Atom.to_charlist(plug) do
          ~c"Elixir." ++ _ -> {:module, plug}
          _ -> {:function, plug}
        end
    end
  end

  @doc false
  defmacro __before_compile__(env) do
    action = {:action, [], true}
    plugs = [action | Module.get_attribute(env.module, :plugs)]

    {conn, body} =
      Plug.Builder.compile(env, plugs,
        log_on_halt: :debug,
        init_mode: Phoenix.plug_init_mode()
      )

    fallback = Module.get_attribute(env.module, :phoenix_fallback)
    fallback_fun = build_fallback(fallback)
    catch_clause = build_catch(fallback)

    quote do
      defoverridable action: 2

      unquote(fallback_fun)

      def action(var!(conn_before), opts) do
        try do
          __phoenix_fallback__(var!(conn_before), super(var!(conn_before), opts))
        catch
          unquote(catch_clause)
        end
      end

      defp phoenix_controller_pipeline(unquote(conn), var!(action)) do
        var!(conn) = unquote(conn)
        var!(controller) = __MODULE__
        _ = var!(conn)
        _ = var!(controller)
        _ = var!(action)

        unquote(body)
      end
    end
  end

  defp build_fallback(:unregistered) do
    quote do
      defp __phoenix_fallback__(_conn_before, conn_after), do: conn_after
    end
  end

  defp build_fallback({:module, plug}) do
    quote do
      defp __phoenix_fallback__(conn_before, conn_after) do
        case conn_after do
          %Plug.Conn{} = conn_after ->
            conn_after

          val ->
            {conn, val} = Phoenix.Controller.Pipeline.__fallback__(conn_before, val)

            unquote(plug).call(conn, unquote(plug).init(val))
        end
      end
    end
  end

  defp build_fallback({:function, plug}) do
    quote do
      defp __phoenix_fallback__(conn_before, conn_after) do
        case conn_after do
          %Plug.Conn{} = conn_after ->
            conn_after

          val ->
            {conn, val} = Phoenix.Controller.Pipeline.__fallback__(conn_before, val)

            unquote(plug)(conn, val)
        end
      end
    end
  end

  defp build_catch(:unregistered) do
    quote do
      :error, reason ->
        Phoenix.Controller.Pipeline.__catch__(
          var!(conn_before),
          reason,
          __MODULE__,
          var!(conn_before).private.phoenix_action,
          __STACKTRACE__
        )
    end
  end

  defp build_catch({_, _}) do
    quote do
      kind, reason ->
        conn_error =
          Phoenix.Controller.Pipeline.__catch_error__(
            var!(conn_before),
            kind,
            reason,
            __MODULE__,
            var!(conn_before).private.phoenix_action,
            __STACKTRACE__
          )

        var!(conn_before)
        |> __phoenix_fallback__(conn_error)
        |> Phoenix.Controller.Pipeline.__fallback_handled__()
    end
  end

  @doc false
  def __fallback__(%Plug.Conn{} = conn, value) do
    case value do
      {kind, reason, %Plug.Conn{} = fallback_conn} when kind in [:error, :throw, :exit] ->
        {fallback_conn, {kind, reason}}

      {:error, %Plug.Conn{} = fallback_conn, reason} ->
        {fallback_conn, {:error, reason}}

      {%Plug.Conn{} = fallback_conn, {kind, reason}} when kind in [:error, :throw, :exit] ->
        {fallback_conn, {kind, reason}}

      _ ->
        {conn, value}
    end
  end

  @doc false
  def __fallback_handled__(%Plug.Conn{} = conn) do
    Plug.Conn.put_private(conn, :phoenix_fallback_handled, true)
  end

  def __fallback_handled__(other), do: other

  @doc false
  def __catch_error__(%Plug.Conn{} = conn, :error, :function_clause, controller, action, stack) do
    case stack do
      [{^controller, ^action, [%Plug.Conn{} | _] = action_args, _loc} | _] ->
        args = [
          module: controller,
          function: action,
          arity: length(action_args),
          args: action_args
        ]

        reraise Phoenix.ActionClauseError, args, stack

      _ ->
        {exception_conn(conn, :function_clause), {:error, :function_clause}}
    end
  end

  def __catch_error__(%Plug.Conn{} = conn, kind, reason, _controller, _action, _stack) do
    {exception_conn(conn, reason), {kind, reason}}
  end

  defp exception_conn(_conn, %Plug.Conn.WrapperError{conn: %Plug.Conn{} = wrapped}), do: wrapped
  defp exception_conn(_conn, %{conn: %Plug.Conn{} = wrapped}), do: wrapped
  defp exception_conn(conn, _reason), do: conn

  @doc false
  def __catch__(
        %Plug.Conn{},
        :function_clause,
        controller,
        action,
        [{controller, action, [%Plug.Conn{} | _] = action_args, _loc} | _] = stack
      ) do
    args = [module: controller, function: action, arity: length(action_args), args: action_args]
    reraise Phoenix.ActionClauseError, args, stack
  end

  def __catch__(%Plug.Conn{} = conn, reason, _controller, _action, stack) do
    Plug.Conn.WrapperError.reraise(conn, :error, reason, stack)
  end

  @doc """
  Stores a plug to be executed as part of the plug pipeline.
  """
  defmacro plug(plug)

  defmacro plug({:when, _, [plug, guards]}), do: plug(plug, [], guards, __CALLER__)

  defmacro plug(plug), do: plug(plug, [], true, __CALLER__)

  @doc """
  Stores a plug with the given options to be executed as part of
  the plug pipeline.
  """
  defmacro plug(plug, opts)

  defmacro plug(plug, {:when, _, [opts, guards]}), do: plug(plug, opts, guards, __CALLER__)

  defmacro plug(plug, opts), do: plug(plug, opts, true, __CALLER__)

  defp plug(plug, opts, guards, caller) do
    runtime? = Phoenix.plug_init_mode() == :runtime

    plug =
      if runtime? do
        expand_alias(plug, caller)
      else
        plug
      end

    opts =
      if runtime? and Macro.quoted_literal?(opts) do
        Macro.prewalk(opts, &expand_alias(&1, caller))
      else
        opts
      end

    quote do
      @plugs {unquote(plug), unquote(opts), unquote(escape_guards(guards))}
    end
  end

  defp expand_alias({:__aliases__, _, _} = alias, env),
    do: Macro.expand(alias, %{env | function: {:init, 1}})

  defp expand_alias(other, _env), do: other

  defp escape_guards({pre_expanded, _, [_ | _]} = node)
       when pre_expanded in [:@, :__aliases__],
       do: node

  defp escape_guards({left, meta, right}),
    do: {:{}, [], [escape_guards(left), meta, escape_guards(right)]}

  defp escape_guards({left, right}),
    do: {escape_guards(left), escape_guards(right)}

  defp escape_guards([_ | _] = list),
    do: Enum.map(list, &escape_guards/1)

  defp escape_guards(node),
    do: node
end
