%% -------------------------------------------------------------------
%%
%% Copyright (c) 2007-2012 Basho Technologies, Inc.  All Rights Reserved.
%%
%% This file is provided to you under the Apache License,
%% Version 2.0 (the "License"); you may not use this file
%% except in compliance with the License.  You may obtain
%% a copy of the License at
%%
%%   http://www.apache.org/licenses/LICENSE-2.0
%%
%% Unless required by applicable law or agreed to in writing,
%% software distributed under the License is distributed on an
%% "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
%% KIND, either express or implied.  See the License for the
%% specific language governing permissions and limitations
%% under the License.
%%
%% -------------------------------------------------------------------

%% @doc incoming data handler for TCP-based handoff

-module(riak_core_handoff_receiver_ip).
-behaviour(gen_server).

-export(
    [
        start_link/0,                          % Don't use SSL
        start_link/1,                          % SSL options list, empty=no SSL
        set_socket/2,
        supports_batching/0,
        get_handoff_timeout/0
    ]
).
-export(
    [
        init/1,
        handle_call/3,
        handle_cast/2,
        handle_info/2,
        terminate/2,
        code_change/3
    ]
).

-include_lib("kernel/include/logger.hrl").

%% set the TCP receive timeout to five minutes to be conservative.
-define(RECV_TIMEOUT, 300000).

-record(listener_state,
    {
        ssl_opts = [] :: list(ssl:tls_option()),
        tcp_mod :: atom(),
        recv_timeout_ms = ?RECV_TIMEOUT :: non_neg_integer(),
        process_state ::
            riak_core_handoff_processor:process_state() | undefined
    }
).

ssl_handshake(Socket, SslOpts, Timeout) ->
    ssl:handshake(Socket, SslOpts, Timeout).

start_link() ->
    start_link([]).

start_link(SslOpts) ->
    gen_server:start_link(?MODULE, [SslOpts], []).

set_socket(Pid, Socket) ->
    gen_server:call(Pid, {set_socket, Socket}).

supports_batching() ->
    true.

init([SslOpts]) ->
    {ok, 
        #listener_state{
            ssl_opts = SslOpts,
            tcp_mod  =
                if SslOpts /= [] ->
                        ssl;
                    true ->
                        gen_tcp
                end,
            recv_timeout_ms = get_handoff_timeout()
        }
    }.

handle_call(
    {set_socket, Socket0},
    _From,
    State = #listener_state{ssl_opts = SslOpts, tcp_mod = TcpMod}
) ->
    SockOpts = [{active, once}, {packet, 4}, {header, 1}],
    {Socket, Peer} = 
        if SslOpts /= [] ->
                {ok, Skt} = ssl_handshake(Socket0, SslOpts, 30*1000),
                ok = ssl:setopts(Skt, SockOpts),
                {Skt, safe_peername(Skt, ssl)};
            true ->
                ok = inet:setopts(Socket0, SockOpts),
                {Socket0, safe_peername(Socket0, inet)}
        end,
    ReplyFun =
        fun(Msg) when is_binary(Msg) ->
            TcpMod:send(Socket, Msg)
        end,
    {
        reply,
        ok,
        State#listener_state {
            process_state =
                riak_core_handoff_processor:init_state(Peer, ReplyFun)
            }
    }.

handle_info({tcp_closed,_Socket}, State) ->
    {Partition, Count, Peer} =
        riak_core_handoff_processor:get_log_info(
            State#listener_state.process_state
        ),
    ?LOG_INFO(
        "Handoff receiver for partition ~p exited after processing ~p"
        " objects from ~p",
        [Partition, Count, Peer]),
    {stop, normal, State};
handle_info({tcp_error, _Socket, Reason}, State) ->
    {Partition, Count, Peer} =
        riak_core_handoff_processor:get_log_info(
            State#listener_state.process_state
        ),
    ?LOG_INFO(
        "Handoff receiver for partition ~p exited after processing ~p"
        " objects from ~p: TCP error ~p",
        [Partition, Count, Peer, Reason]),
    {stop, normal, State};
handle_info({tcp, Socket, Data}, State) ->
    [MsgType|MsgData] = Data,
    try
        UpdProcessState =
            riak_core_handoff_processor:process_message(
                MsgType,
                MsgData,
                State#listener_state.process_state
            ),
        InetMod = 
            if State#listener_state.ssl_opts /= [] ->
                    ssl;
                true ->
                    inet
            end,
        InetMod:setopts(Socket, [{active, once}]),
        {
            noreply,
            State#listener_state{process_state = UpdProcessState},
            State#listener_state.recv_timeout_ms
        }
    catch
        _ : Reason ->
            {Partition, Count, Peer} =
                riak_core_handoff_processor:get_log_info(
                    State#listener_state.process_state
                ),
            ?LOG_ERROR(
                "Handoff receiver for partition ~p exited abnormally after "
                "processing ~p objects from ~p: ~p",
                [Partition, Count, Peer, Reason]
            ),
            {stop, normal, State}
    end;
handle_info({ssl_closed, Socket}, State) ->
    handle_info({tcp_closed, Socket}, State);
handle_info({ssl_error, Socket, Reason}, State) ->
    handle_info({tcp_error, Socket, Reason}, State);
handle_info({ssl, Socket, Data}, State) ->
    handle_info({tcp, Socket, Data}, State);
handle_info(timeout, State) ->
    {Partition, Count, Peer} =
        riak_core_handoff_processor:get_log_info(
            State#listener_state.process_state
        ),
    ?LOG_ERROR(
        "Handoff receiver for partition ~p timed out after "
        "processing ~p objects from ~p.",
        [Partition, Count, Peer]),
    {stop, normal, State}.

handle_cast(_Msg, State) ->
    {noreply, State}.

terminate(_Reason, _State) ->
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

safe_peername(Skt, Mod) ->
    case Mod:peername(Skt) of
        {ok, {Host, Port}} ->
            {inet_parse:ntoa(Host), Port};
        _ ->
            {unknown, unknown} % Real info is {Addr, Port}
    end.

get_handoff_timeout() ->
    app_helper:get_env(riak_core, handoff_receive_timeout, ?RECV_TIMEOUT).

