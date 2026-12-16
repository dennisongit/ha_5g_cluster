-module(redis_worker).
-export([start/1, loop/0]).

start(Gateways) ->
    ets:new(slot_cache, [named_table, public, set]),
    Pid = spawn(fun loop/0),
    register(redis_writer, Pid),
    lists:foreach(fun(G) -> net_adm:ping(G) end, Gateways),
    loop_keepalive(Gateways).

loop_keepalive(Gateways) ->
    timer:sleep(3000),
    lists:foreach(fun(G) -> net_adm:ping(G) end, Gateways),
    loop_keepalive(Gateways).

loop() ->
    receive
        {telemetry, _FromNode, DeviceId, Payload} ->
            spawn(fun() -> write_stream(DeviceId, Payload) end),
            loop()
    end.

write_stream(DeviceId, Payload) ->
    Key = "iot:5g:telemetry:" ++ DeviceId,
    Seeds = [
        {"10.97.0.67", 7000}, {"10.97.0.67", 7001},
        {"10.97.0.229", 7000}, {"10.97.0.229", 7001},
        {"10.97.0.71", 7000}, {"10.97.0.71", 7001}
    ],
    Candidates = case ets:lookup(slot_cache, DeviceId) of
        [{DeviceId, Cached}] -> [Cached | lists:delete(Cached, Seeds)];
        [] -> Seeds
    end,
    try_nodes(Candidates, DeviceId, Key, Payload).

try_nodes([], _DeviceId, _Key, _Payload) -> failed;
try_nodes([{Host, Port} | Rest], DeviceId, Key, Payload) ->
    case send_xadd(Host, Port, Key, Payload) of
        ok ->
            ets:insert(slot_cache, {DeviceId, {Host, Port}}),
            ok;
        {moved, NewHost, NewPort} ->
            case send_xadd(NewHost, NewPort, Key, Payload) of
                ok ->
                    ets:insert(slot_cache, {DeviceId, {NewHost, NewPort}}),
                    ok;
                _ ->
                    try_nodes(Rest, DeviceId, Key, Payload)
            end;
        error ->
            try_nodes(Rest, DeviceId, Key, Payload)
    end.

send_xadd(Host, Port, Key, Payload) ->
    case gen_tcp:connect(Host, Port, [binary, {active, false}], 150) of
        {ok, Sock} ->
            Cmd = [
                "*8\r\n",
                "$4\r\nXADD\r\n",
                "$", integer_to_list(length(Key)), "\r\n", Key, "\r\n",
                "$6\r\nMAXLEN\r\n",
                "$1\r\n~\r\n",
                "$5\r\n10000\r\n",
                "$1\r\n*\r\n",
                "$7\r\npayload\r\n",
                "$", integer_to_list(length(Payload)), "\r\n", Payload, "\r\n"
            ],
            ok = gen_tcp:send(Sock, Cmd),
            Res = case gen_tcp:recv(Sock, 0, 200) of
                {ok, <<C, _/binary>>} when C =/= $- -> ok;
                {ok, <<"-MOVED ", Rest/binary>>} ->
                    [FirstLine | _] = binary:split(Rest, <<"\r\n">>),
                    [_, Addr | _] = binary:split(string:trim(FirstLine), <<" ">>, [global]),
                    [H, P] = binary:split(Addr, <<":">>),
                    {moved, binary_to_list(H), binary_to_integer(P)};
                _ -> error
            end,
            gen_tcp:close(Sock),
            Res;
        {error, _} ->
            error
    end.
