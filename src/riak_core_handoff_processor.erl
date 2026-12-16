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
%%
%% Process messages from the handoff receiver

-module(riak_core_handoff_processor).

-compile(
    {
        nowarn_deprecated_function, 
        [{gen_fsm, sync_send_all_state_event, 3}]
    }
).

-export(
    [
        init_state/2,
        get_log_info/1,
        process_message/3
    ]
).

-include_lib("kernel/include/logger.hrl").

-include("riak_core_handoff.hrl").

%% set the timeout for the vnode to process the handoff_data msg to 60s
-define(VNODE_TIMEOUT, 60000).


-record(process_state,
    {
        peer :: term(),
        vnode_timeout_ms = ?VNODE_TIMEOUT :: pos_integer(),
        reply_fun :: fun((binary()) -> ok),
        partition :: riak_core_ring:partition_id() | undefined,
        vnode_mod :: module() | undefined,
        vnode :: pid() | undefined,
        count = 0 :: non_neg_integer()
    }
).

-type process_state() :: #process_state{}.
-type message_code() ::
    ?PT_MSG_CONFIGURE |
    ?PT_MSG_INIT |
    ?PT_MSG_BATCH |
    ?PT_MSG_OBJ |
    ?PT_MSG_SYNC.

-export_type([process_state/0]).

-spec init_state(term(), fun((binary()) -> ok)) -> process_state().
init_state(Peer, ReplyFun) ->
    VnodeTimeoutMS =
        app_helper:get_env(
            riak_core,
            handoff_receive_vnode_timeout,
            ?VNODE_TIMEOUT
        ),
    #process_state{
        vnode_timeout_ms = VnodeTimeoutMS,
        peer = Peer,
        reply_fun = ReplyFun
    }.

-spec get_log_info(
    process_state()
) -> 
    {riak_core_ring:partition_id(), non_neg_integer(), term()}.
get_log_info(ProcessState) ->
    {
        ProcessState#process_state.partition,
        ProcessState#process_state.count,
        ProcessState#process_state.peer
    }.

-spec process_message(
    message_code() | term(),
    binary(),
    process_state()
) -> 
    process_state().
process_message(
        ?PT_MSG_CONFIGURE,
        <<131:8/integer, 108:8/integer, _Bin/binary>> = MsgData,
        State
    ) ->
    ConfProps = binary_to_term(MsgData, [safe]),
    % Partition used will be over-written by ?PT_MSG_INIT
    State#process_state{
        vnode_mod = proplists:get_value(vnode_mod, ConfProps),
        partition = proplists:get_value(partition, ConfProps)
    };
process_message(
        ?PT_MSG_INIT,
        MsgData,
        State=#process_state{vnode_mod=VNodeMod, peer=Peer}) ->
    <<Partition:160/integer>> = MsgData,
    ?LOG_INFO(
        "Receiving handoff data for partition ~p:~p from ~p",
        [VNodeMod, Partition, Peer]),
    {ok, VNode} = riak_core_vnode_master:get_vnode_pid(Partition, VNodeMod),
    Data =
        [{mod_src_tgt, {VNodeMod, undefined, Partition}}, {vnode_pid, VNode}],
    riak_core_handoff_manager:set_recv_data(self(), Data),
    State#process_state{partition=Partition, vnode=VNode};
process_message(
        ?PT_MSG_BATCH,
        <<131:8/integer, 108:8/integer, _Bin/binary>> = MsgData,
        State
    ) ->
    lists:foldl(
        fun(Obj, StateAcc) when is_binary(Obj) ->
            process_message(?PT_MSG_OBJ, Obj, StateAcc)
        end,
        State,
        binary_to_term(MsgData, [safe]));
process_message(
        ?PT_MSG_OBJ,
        MsgData,
        State =
            #process_state{
                vnode = VNode,
                count = Count,
                vnode_timeout_ms = VNodeTimeout
            }
    )  when is_binary(MsgData) ->
    Msg = {handoff_data, MsgData},
    try gen_fsm:sync_send_all_state_event(VNode, Msg, VNodeTimeout) of
        ok ->
            State#process_state{count=Count+1};
        E={error, _} ->
            exit(E)
    catch
        exit:{timeout, _} ->
            exit({error, {vnode_timeout, VNodeTimeout, size(MsgData)}})
    end;
process_message(
        ?PT_MSG_SYNC,
        _MsgData,
        State = #process_state{reply_fun = ReplyFun}) ->
    ReplyFun(<<?PT_MSG_SYNC:8, "sync">>),
    State;
process_message(MsgRef, MsgData, State=#process_state{reply_fun = ReplyFun}) ->
    ?LOG_INFO(
        "Unknown message with reference ~0p length ~w",
        [MsgRef, byte_size(MsgData)]
    ),
    ReplyFun(<<255:8, "unknown_msg">>),
    State.

