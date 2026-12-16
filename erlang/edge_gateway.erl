-module(edge_gateway).
-export([start/0, router_init/0, router_loop/1, loop_acceptor/1, handle_client/1]).

start() ->
    RouterPid = spawn(fun router_init/0),
    register(telemetry_router, RouterPid),
    {ok, ListenSocket} = gen_tcp:listen(9000, [binary, {packet, line}, {active, false}, {reuseaddr, true}]),
    loop_acceptor(ListenSocket).

router_init() ->
    net_kernel:monitor_nodes(true),
    lists:foreach(fun(W) -> net_adm:ping(W) end, ['worker1@vm-worker-01.local', 'worker2@vm-worker-02.local']),
    router_loop(none).

router_loop(ActiveWorker) ->
    Workers = [N || N <- nodes(), string:find(atom_to_list(N), "worker") =/= nomatch],
    Current = case lists:member(ActiveWorker, Workers) of
        true -> ActiveWorker;
        false -> case Workers of [W | _] -> W; [] -> none end
    end,
    receive
        {route, DeviceId, Payload} when Current =/= none ->
            {redis_writer, Current} ! {telemetry, node(), DeviceId, Payload},
            router_loop(Current);
        {route, _DeviceId, _Payload} ->
            router_loop(none);
        {nodeup, _N} ->
            router_loop(Current);
        {nodedown, _N} ->
            router_loop(none)
    end.

loop_acceptor(ListenSocket) ->
    {ok, Socket} = gen_tcp:accept(ListenSocket),
    spawn(fun() -> handle_client(Socket) end),
    loop_acceptor(ListenSocket).

handle_client(Socket) ->
    case gen_tcp:recv(Socket, 0) of
        {ok, Data} ->
            CleanData = string:trim(binary_to_list(Data)),
            DeviceId = case re:run(CleanData, "\"device_id\"\\s*:\\s*\"([^\"]+)\"", [{capture, [1], list}]) of
                {match, [Id]} -> Id;
                nomatch -> "unknown-device"
            end,
            telemetry_router ! {route, DeviceId, CleanData},
            handle_client(Socket);
        {error, closed} -> ok
    end.
