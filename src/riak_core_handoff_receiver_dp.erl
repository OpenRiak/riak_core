%% -------------------------------------------------------------------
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

%% @doc incoming data handler over Erlang distribution protocol

-module(riak_core_handoff_receiver_dp).
-behaviour(gen_server).

-export(
    [
        new_connection/1,
        start_link/1,
        cast_message/3,
        call_message/4,
        complete/1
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

-record(state,
    {
        recv_timeout_ms = ?RECV_TIMEOUT :: non_neg_integer(),
        process_state :: riak_core_handoff_processor:process_state()
    }
).

-spec new_connection(node()) -> {ok, pid()} | {error, term()}.
new_connection(Peer) ->
    case riak_core_handoff_manager:add_inbound({dp, Peer}) of
        {ok, Pid} ->
            {ok, Pid};
        {error, Reason} ->
            riak_core_stat:update(rejected_handoffs),
            ?LOG_ERROR("Failure to add inbound receiver ~0p", [Reason]),
            {error, Reason}
    end.

start_link(Peer) ->
    gen_server:start_link(?MODULE, [Peer], []).

cast_message(Pid, MsgCode, Msg) ->
    gen_server:cast(Pid, {MsgCode, Msg}).

call_message(Pid, MsgCode, Msg, Timeout) ->
    gen_server:call(Pid, {MsgCode, Msg}, Timeout).

complete(Pid) ->
    gen_server:call(Pid, complete, infinity).


init([Peer]) ->
    ReplyFun = fun(Msg) when is_binary(Msg) -> ok end,
    ProcessState = riak_core_handoff_processor:init_state(Peer, ReplyFun),
    Timeout = get_handoff_timeout(),
    {
        ok,
        #state{
            recv_timeout_ms = get_handoff_timeout(),
            process_state = ProcessState
        },
        Timeout
    }.

handle_call({MsgCode, Msg}, _From, State) ->
    UpdPS =
        riak_core_handoff_processor:process_message(
            MsgCode,
            Msg,
            State#state.process_state
        ),
    {
        reply,
        ok,
        State#state{process_state = UpdPS},
        State#state.recv_timeout_ms
    };
handle_call(complete, _From, State) ->
    {Partition, Count, Peer} =
        riak_core_handoff_processor:get_log_info(State#state.process_state),
    ?LOG_INFO(
        "Handoff receiver for partition ~p closed normally after "
        "processing ~p objects from ~p.",
        [Partition, Count, Peer]),
    {stop, normal, ok, State}.

handle_cast({MsgCode, Msg}, State) ->
    UpdPS =
        riak_core_handoff_processor:process_message(
            MsgCode,
            Msg,
            State#state.process_state
        ),
    {noreply, State#state{process_state = UpdPS}, State#state.recv_timeout_ms}.


handle_info(timeout, State) ->
    {Partition, Count, Peer} =
        riak_core_handoff_processor:get_log_info(State#state.process_state),
    ?LOG_ERROR(
        "Handoff receiver for partition ~p timed out after "
        "processing ~p objects from ~p.",
        [Partition, Count, Peer]),
    {stop, normal, State}.


terminate(_Reason, _State) ->
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

get_handoff_timeout() ->
    app_helper:get_env(riak_core, handoff_receive_timeout, ?RECV_TIMEOUT).