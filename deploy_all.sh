#!/usr/bin/env bash
set -e

get_ip() {
  multipass exec "$1" -- ip -o -4 addr show | awk '/10\.97\.0\./ {split($4,a,"/"); print a[1]; exit}'
}

echo "=== 1. Configuring Cross-VM 6-Node Redis Cluster (vm-redis-01..03) ==="
for i in 01 02 03; do
  VM="vm-redis-$i"
  IP=$(get_ip "$VM")
  echo "Starting Redis nodes 7000 & 7001 on $VM ($IP)..."
  multipass exec "$VM" -- bash -c "
    sudo mkdir -p /opt/redis-cluster/{7000,7001}
    sudo chown -R ubuntu:ubuntu /opt/redis-cluster
    for port in 7000 7001; do
      cat << CONF > /opt/redis-cluster/\$port/redis.conf
port \$port
bind 0.0.0.0
protected-mode no
cluster-enabled yes
cluster-config-file nodes.conf
cluster-node-timeout 5000
cluster-announce-ip $IP
cluster-announce-port \$port
cluster-announce-bus-port 1\$port
appendonly yes
dir /opt/redis-cluster/\$port
daemonize yes
logfile /opt/redis-cluster/\$port/redis.log
CONF
      redis-server /opt/redis-cluster/\$port/redis.conf
    done
  "
done

sleep 2
R1=$(get_ip vm-redis-01)
R2=$(get_ip vm-redis-02)
R3=$(get_ip vm-redis-03)

echo "Joining 3 Masters ($R1:7000, $R2:7000, $R3:7000) + 3 Cross-VM Replicas..."
yes yes | redis-cli --cluster create \
  $R1:7000 $R2:7000 $R3:7000 \
  $R2:7001 $R3:7001 $R1:7001 \
  --cluster-replicas 1

echo "=== 2. Preparing Erlang Folders & Shared Cookie Across Erlang VMs ==="
for vm in vm-worker-01 vm-worker-02 vm-edge-01 vm-edge-02; do
  multipass exec "$vm" -- bash -c "
    sudo mkdir -p /opt/iot5g && sudo chown -R ubuntu:ubuntu /opt/iot5g
    echo -n 'IOT5GSECRETCOOKIE' > ~/.erlang.cookie
    chmod 400 ~/.erlang.cookie
  "
done

echo "=== 3. Deploying Self-Healing Erlang Workers (vm-worker-01..02) ==="
cat << 'ERL' > erlang/redis_worker.erl
-module(redis_worker).
-export([start/1, loop/0]).

start(Gateways) ->
    Pid = spawn(fun loop/0),
    register(redis_writer, Pid),
    lists:foreach(fun(G) -> net_adm:ping(G) end, Gateways),
    io:format("[WORKER ~p] Ready & linked to gateways: ~p~n", [node(), nodes()]).

loop() ->
    receive
        {telemetry, _FromNode, DeviceId, Payload} ->
            StreamKey = "iot:5g:telemetry:" ++ DeviceId,
            Cmd = io_lib:format("redis-cli -c -h vm-redis-01.local -p 7000 XADD ~s MAXLEN '~~' 10000 '*' payload '~s'", [StreamKey, Payload]),
            os:cmd(lists:flatten(Cmd)),
            loop()
    end.
ERL

for i in 01 02; do
  VM="vm-worker-$i"
  multipass transfer erlang/redis_worker.erl "$VM:/opt/iot5g/redis_worker.erl"
  multipass exec "$VM" -- bash -c "cd /opt/iot5g && erlc redis_worker.erl"
done

echo "=== 4. Deploying Active-Active Erlang Edge Gateways (vm-edge-01..02) ==="
cat << 'ERL' > erlang/edge_gateway.erl
-module(edge_gateway).
-export([start/0, router_init/0, router_loop/1, loop_acceptor/1, handle_client/1]).

start() ->
    RouterPid = spawn(fun router_init/0),
    register(telemetry_router, RouterPid),
    {ok, ListenSocket} = gen_tcp:listen(9000, [binary, {packet, line}, {active, false}, {reuseaddr, true}]),
    io:format("[GATEWAY ~p] Listening on port 9000...~n", [node()]),
    loop_acceptor(ListenSocket).

router_init() ->
    net_kernel:monitor_nodes(true),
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
        {nodeup, N} ->
            io:format("[CLUSTER] Node joined: ~p~n", [N]),
            router_loop(Current);
        {nodedown, N} ->
            io:format("[FAILOVER] Node left: ~p~n", [N]),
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
ERL

for i in 01 02; do
  VM="vm-edge-$i"
  multipass transfer erlang/edge_gateway.erl "$VM:/opt/iot5g/edge_gateway.erl"
  multipass exec "$VM" -- bash -c "cd /opt/iot5g && erlc edge_gateway.erl"
done

echo "=== 5. Starting Erlang Edge & Worker Daemons Across VMs ==="
multipass exec vm-edge-01 -- bash -c "cd /opt/iot5g && erl -name gateway1@vm-edge-01.local -detached -s edge_gateway start"
multipass exec vm-edge-02 -- bash -c "cd /opt/iot5g && erl -name gateway2@vm-edge-02.local -detached -s edge_gateway start"
sleep 1
multipass exec vm-worker-01 -- bash -c "cd /opt/iot5g && erl -name worker1@vm-worker-01.local -detached -eval \"redis_worker:start(['gateway1@vm-edge-01.local', 'gateway2@vm-edge-02.local']).\""
multipass exec vm-worker-02 -- bash -c "cd /opt/iot5g && erl -name worker2@vm-worker-02.local -detached -eval \"redis_worker:start(['gateway1@vm-edge-01.local', 'gateway2@vm-edge-02.local']).\""

echo "=== DEPLOYMENT COMPLETE ==="
