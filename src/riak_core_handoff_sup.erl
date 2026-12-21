%% -------------------------------------------------------------------
%%
%% Copyright (c) 2011 Basho Technologies, Inc.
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

-module(riak_core_handoff_sup).
-behaviour(supervisor).

-export(
    [
        start_link/0,
        init/1
    ]
).

-define(CHILD(I,Type), {I,{I,start_link,[]},permanent,brutal_kill,Type,[I]}).

start_link () ->
    supervisor:start_link({local,?MODULE},?MODULE,[]).

init ([]) ->
    Listeners =
        case riak_core_handoff_listener:listener_enabled() of
            true ->
                [?CHILD(riak_core_handoff_listener_sup,supervisor)];
            false ->
                %% If the listener is disabled, then all nodes must prefer the
                %% use of dp-based handoffs (i.e. handoffs via the distribution
                %% protocol)
                []
        end,
    {
        ok,
        {
            {one_for_all,10,10},
            [
                ?CHILD(riak_core_handoff_receiver_ip_sup,supervisor),
                ?CHILD(riak_core_handoff_receiver_dp_sup,supervisor),
                ?CHILD(riak_core_handoff_sender_sup,supervisor),
                ?CHILD(riak_core_handoff_manager,worker)
            ] ++ 
            Listeners
        }
    }.


