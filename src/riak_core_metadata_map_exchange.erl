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
-module(riak_core_metadata_map_exchange).

-include_lib("kernel/include/logger.hrl").
-include("riak_core_metadata.hrl").

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").
-endif.

-export([start/2, start/3, start/4, exchange/4]).

-define(LOCAL_FUNCTIONS,
    {
        fun(FullKey, Obj) ->
            riak_core_metadata_manager:merge({FullKey, undefined}, Obj)
        end,
        fun(Prefix, Key) ->
            riak_core_metadata_manager:get({Prefix, Key})
        end,
        fun() ->
            riak_core_metadata_manager:get_aae(local)
        end,
        fun(Prefix) ->
            riak_core_metadata_manager:get_aae_prefix(local, Prefix)
        end
    }
).
-define(REMOTE_FUNCTIONS(Node),
    {
        fun(FullKey, Obj) ->
            riak_core_metadata_manager:merge(Node, {FullKey, undefined}, Obj)
        end,
        fun(Prefix, Key) ->
            riak_core_metadata_manager:get(Node, {Prefix, Key})
        end,
        fun() ->
            riak_core_metadata_manager:get_aae(Node)
        end,
        fun(Prefix) ->
            riak_core_metadata_manager:get_aae_prefix(Node, Prefix)
        end
    }
).

-type merge_fun() ::
    fun((metadata_pkey(),metadata_object()) -> boolean()).
-type get_fun() ::
    fun((metadata_prefix(), metadata_key()) -> metadata_object()|undefined).
-type get_hash_fun() ::
    fun(() -> {ok, list({metadata_prefix(), non_neg_integer()})}|locked).
-type get_prefix_hash_fun() ::
    fun((metadata_prefix()) -> riak_core_metadata_manager:prefix_aae_map()).
-type peer_functions() ::
    {
        merge_fun(),
        get_fun(),
        get_hash_fun(),
        get_prefix_hash_fun()
    }.

%%%===================================================================
%%% API
%%%===================================================================

%% @doc Start an exchange of metadata AAE information.
-spec start(
    node(),
    pos_integer()
) ->
    {ok, pid()} | ignore | {error, term()}.
start(Peer, Timeout) ->
    start(Peer, undefined, Timeout).

-spec start(
    node(),
    pid()|undefined,
    pos_integer()
) ->
    {ok, pid()} | ignore | {error, term()}.
start(Peer, Inform, Timeout) ->
    P =
        spawn(
            ?MODULE,
            exchange,
            [Peer, ?REMOTE_FUNCTIONS(Peer), Inform, Timeout]
        ),
    {ok, P}.

-spec start(
    node()|pid(),
    peer_functions(),
    pid()|undefined,
    pos_integer()
) ->
    {ok, pid()} | ignore | {error, term()}.
start(Peer, RemoteFunctions, Inform, Timeout) ->
    P = spawn(?MODULE, exchange, [Peer, RemoteFunctions, Inform, Timeout]),
    {ok, P}.

%%%===================================================================
%%% Exchange functions
%%%===================================================================

-spec exchange(
    node()|pid(),
    peer_functions(),
    undefined|pid(),
    pos_integer()
) -> 
    ok | {error, locked}.
exchange(Peer, RemoteFunctions, Inform, _Timeout) ->
    riak_core_stat:update(metadata_map_exchange_started),
    case root_compare(RemoteFunctions) of
        {LHL1, RHL1} when LHL1 == RHL1 ->
            reply(Inform, Peer, in_sync);
        {LHL1, RHL1} ->
            LocalFixes =
                exchange_by_prefix(
                    LHL1,
                    RHL1,
                    ?LOCAL_FUNCTIONS,
                    RemoteFunctions,
                    0
                ),
            case root_compare(RemoteFunctions) of
                {LHL2, RHL2} when LHL2 == RHL2 ->
                    reply(Inform, Peer, {LocalFixes, 0});
                {LHL2, RHL2} ->
                    RemoteFixes =
                        exchange_by_prefix(
                            RHL2,
                            LHL2,
                            RemoteFunctions,
                            ?LOCAL_FUNCTIONS,
                            0
                        ),
                    reply(Inform, Peer, {LocalFixes, RemoteFixes})
            end;
        remote_locked ->
            {error, locked}
    end.

-spec root_compare(
    peer_functions()
) -> 
    {
        list({metadata_prefix(), non_neg_integer()}),
        list({metadata_prefix(), non_neg_integer()})
    } | 
    remote_locked.
root_compare(RemoteFunctions) ->
    LocalGHFun = element(3, ?LOCAL_FUNCTIONS),
    RemoteGHFun = element(3, RemoteFunctions),
    {ok, LocalHashes} = LocalGHFun(),
    case RemoteGHFun() of
        {ok, RemoteHashes} ->
            {lists:sort(LocalHashes), lists:sort(RemoteHashes)};
        locked ->
            remote_locked
    end.

-spec exchange_by_prefix(
    list({metadata_prefix(), non_neg_integer()}),
    list({metadata_prefix(), non_neg_integer()}),
    peer_functions(),
    peer_functions(),
    non_neg_integer()
) ->
    non_neg_integer().
exchange_by_prefix([], [], _LocalFuns, _RemoteFuns, FCnt) ->
    FCnt;
exchange_by_prefix([], [{RP, _RH}|RestRP], LocalFuns, RemoteFuns, FCnt) ->
    %% Remote has a prefix, which isn't present in local map of prefix => hash
    %% Need to repair all in local from remote
    LMFun = element(1, LocalFuns),
    {_, RGFun, _, RGPHFun} = RemoteFuns,
    RepairList =
        lists:map(
            fun({K, _H}) ->
                RObj = RGFun(RP, K),
                case LMFun({RP, K}, RObj) of true -> 1; false -> 0 end
            end,
            maps:to_list(RGPHFun(RP))
        ),
    exchange_by_prefix(
        [],
        RestRP,
        LocalFuns,
        RemoteFuns,
        FCnt + lists:sum(RepairList)
    );
exchange_by_prefix([{LP, LH}|RestLP], RL, LocalFuns, RemoteFuns, FCnt) ->
    case lists:keyfind(LP, 1, RL) of
        {RP, RH} when LH == RH ->
            %% All match for prefix RP/LP
            exchange_by_prefix(
                RestLP,
                RL -- [{RP, RH}],
                LocalFuns,
                RemoteFuns,
                FCnt
            );
        {RP, RH} when LH =/= RH ->
            %% Mismatch between prefixes
            exchange_by_prefix(
                RestLP,
                RL -- [{RP, RH}],
                LocalFuns,
                RemoteFuns,
                exchange_for_prefix(LP, LocalFuns, RemoteFuns, FCnt)
            );
        false ->
            %% Local has a prefix not present remotely
            exchange_by_prefix(
                RestLP,
                RL,
                LocalFuns,
                RemoteFuns,
                FCnt
            )
    end.

-spec exchange_for_prefix(
    metadata_prefix(),
    peer_functions(),
    peer_functions(),
    non_neg_integer()
) -> 
    non_neg_integer().
exchange_for_prefix(PF, LocalFuns, RemoteFuns, FCnt) ->
    {LMFun, _, _, LGPHFun} = LocalFuns,
    {_, RGFun, _, RGPHFun} = RemoteFuns, 
    LocalMap = LGPHFun(PF),
    Fixed =
        lists:map(
            fun({K, H}) ->
                case maps:get(K, LocalMap, undefined) of
                    LH when LH == H ->
                        0;
                    _ ->
                        RObj = RGFun(PF, K),
                        case LMFun({PF, K}, RObj) of
                            true ->
                                1;
                            _ ->
                                0
                        end
                end
            end,
            maps:to_list(RGPHFun(PF))
        ),
    FCnt + lists:sum(Fixed).

-spec reply(
    pid()|undefined,
    pid()|node(),
    in_sync|{non_neg_integer(), non_neg_integer()}
) -> 
    ok.
reply(undefined, Peer, in_sync) ->
    riak_core_stat:update(metadata_map_exchange_insync),
    ?LOG_DEBUG(
        "Metadata exchange from ~w with peer ~w was in sync",
        [node(), Peer]
    ),
    ok;
reply(undefined, Peer, {LF, RF}) ->
    riak_core_stat:update({metadata_map_exchange_local_repair, LF}),
    riak_core_stat:update({metadata_map_exchange_remote_repair, RF}),
    ?LOG_INFO(
        "Metadata exchange from ~w with peer ~w was resulted in "
        "local_fixes=~w remote_fixes=~w",
        [node(), Peer, LF, RF]
    ),
    ok;
reply(Initiator, Peer, Result) when is_pid(Initiator) ->
    Initiator ! complete,
    reply(undefined, Peer, Result).


%% ===================================================================
%% Unit tests
%% ===================================================================

-ifdef(TEST).

-define(PF1, {<<"test">>, <<"pf1">>}).
-define(PF2, {<<"test">>, <<"pf2">>}).
-define(K1, <<"key1">>).
-define(K2, <<"key2">>).
-define(V1, {metadata, dvvset:update(dvvset:new(v1),[a])}).
-define(V2, {metadata, dvvset:update(dvvset:new(v2),[b])}).
-define(V3, {metadata, dvvset:update(dvvset:new(v3),[a])}).
-define(V4, {metadata, dvvset:update(dvvset:new(v4),[b])}).

-define(SPOOF_FUNS(Pid),
    {
        fun(FullKey, Obj) -> send(Pid, {merge, FullKey, Obj}) end,
        fun(Prefix, Key) -> send(Pid, {get, {Prefix, Key}}) end,
        fun() -> send(Pid, get_aae) end,
        fun(Prefix) -> send(Pid, {get_prefix_hash, Prefix}) end
    }
).

start_manager(Node) ->
    logger:set_module_level(riak_core_metadata_map_exchange, info),
    Dir = atom_to_list(Node),
    case length(Dir) of
        0 -> exit(no_dir); %% make sure we don't do something stupid below
        _ -> ok
    end,
    application:set_env(
        riak_core,
        metadata_exchange_module,
        riak_core_metadata_map_exchange
    ),
    os:cmd("mkdir " ++ Dir),
    os:cmd("rm -rf " ++ Dir ++ "/"),
    {ok, Mgr} =
        riak_core_metadata_manager:start_link(
                [{data_dir, Dir}, {node_name, Node}]
        ),
    TreeDir = Dir ++ "/trees",
    {ok, Tree} = riak_core_metadata_hashtree:start_link(TreeDir),
    {ok, Bcst} = riak_core_broadcast:start_link([node()], [], [], []),
    unlink(Bcst),
    unlink(Tree),
    unlink(Mgr),

    {Mgr, Tree, Bcst}.

stop_manager({Mgr, Tree, Bcst}) ->
    catch exit(Mgr, kill),
    catch exit(Tree, kill),
    catch exit(Bcst, kill),
    ok.

%% TODO
%% Remote with more advanced clock than local
%% Timing test when there are 1K entries different
basic_metadata_exchange_test_() ->
    {
        foreach,
        fun() ->
                start_manager(node())
        end,
        fun(S) ->
                stop_manager(S)
        end,
        [
            {
                timeout,
                10,
                { 
                    "test empty manager",
                    fun() ->
                        verify_local_empty(),
                        Remote = spawn(fun start_spoof_manager/0),
                        verify_remote_empty(Remote),
                        {ok, _Mgr} =
                            start(Remote, ?SPOOF_FUNS(Remote), self(), 10000),
                        ?assertMatch(complete, receive R -> R end),
                        verify_local_empty(),
                        verify_remote_empty(Remote),
                        {_, _, _} = send(Remote, close),
                        ok

                    end
                }
            },
            {
                timeout,
                10,
                { 
                    "test remote ahead",
                    fun() ->
                        verify_local_empty(),
                        Remote = spawn(fun start_spoof_manager/0),
                        verify_remote_empty(Remote),
                        ?assert(send(Remote, {merge, {?PF1, ?K1}, ?V1})),
                        ?assert(send(Remote, {merge, {?PF1, ?K2}, ?V2})),
                        {ok, _Ex1} =
                            start(Remote, ?SPOOF_FUNS(Remote), self(), 10000),
                        ?assertMatch(complete, receive R -> R end),
                        verify_local_state1(),
                        {ok, _Ex2} =
                            start(Remote, ?SPOOF_FUNS(Remote), self(), 10000),
                        ?assertMatch(complete, receive R -> R end),
                        verify_local_state1(),
                        {_, _, _} = send(Remote, close),
                        ok

                    end
                }
            },
            {
                timeout,
                10,
                { 
                    "test local ahead",
                    fun() ->
                        verify_local_empty(),
                        Remote = spawn(fun start_spoof_manager/0),
                        verify_remote_empty(Remote),
                        Obj1 =
                            riak_core_metadata_manager:put(
                                {?PF1, ?K1},
                                [],
                                v1
                            ),
                        Obj2 =
                            riak_core_metadata_manager:put(
                                {?PF2, ?K1},
                                [],
                                v3
                            ),
                        {ok, _Ex1} =
                            start(Remote, ?SPOOF_FUNS(Remote), self(), 10000),
                        ?assertMatch(complete, receive R -> R end),
                        verify_remote_state2(Remote, Obj1, Obj2),
                        {ok, _Ex2} =
                            start(Remote, ?SPOOF_FUNS(Remote), self(), 10000),
                        ?assertMatch(complete, receive R -> R end),
                        verify_remote_state2(Remote, Obj1, Obj2),
                        {_, _, _} = send(Remote, close),
                        ok

                    end
                }
            },
            {
                timeout,
                10,
                { 
                    "test mixed states",
                    fun() ->
                        verify_local_empty(),
                        Remote = spawn(fun start_spoof_manager/0),
                        verify_remote_empty(Remote),
                        Obj1 =
                            riak_core_metadata_manager:put(
                                {?PF1, ?K1},
                                [],
                                v1
                            ),
                        Obj2 =
                            riak_core_metadata_manager:put(
                                {?PF2, ?K1},
                                [],
                                v3
                            ),
                        {ok, _Ex1} =
                            start(Remote, ?SPOOF_FUNS(Remote), self(), 10000),
                        ?assertMatch(complete, receive R -> R end),
                        verify_remote_state2(Remote, Obj1, Obj2),
                        Ctx1 = riak_core_metadata_object:context(Obj1),
                        Ctx2 = riak_core_metadata_object:context(Obj2),
                        Obj1A =
                            riak_core_metadata_manager:put(
                                {?PF1, ?K1},
                                Ctx1,
                                v1a
                            ),
                        Obj2A =
                            riak_core_metadata_manager:put(
                                {?PF2, ?K1},
                                Ctx2,
                                v3a
                            ),
                        ?assert(send(Remote, {merge, {?PF1, ?K2}, ?V2})),
                        ?assert(send(Remote, {merge, {?PF2, ?K2}, ?V4})),
                        {ok, _Ex2} =
                            start(Remote, ?SPOOF_FUNS(Remote), self(), 10000),
                        ?assertMatch(complete, receive R -> R end),
                        verify_remote_state3(Remote, Obj1A, Obj2A),
                        verify_local_state3(Obj1A, Obj2A),
                        
                        {ok, _Ex3} =
                            start(Remote, ?SPOOF_FUNS(Remote), self(), 10000),
                        ?assertMatch(complete, receive R -> R end),
                        verify_remote_state3(Remote, Obj1A, Obj2A),
                        verify_local_state3(Obj1A, Obj2A),

                        {_, _, _} = send(Remote, close),
                        ok

                    end
                }
            }
        ]
    }.

verify_local_empty() ->
    ?assertMatch(undefined, riak_core_metadata_manager:get({?PF1, ?K1})),
    ?assertMatch(undefined, riak_core_metadata_manager:get({?PF1, ?K2})),
    ?assertMatch(undefined, riak_core_metadata_manager:get({?PF2, ?K1})),
    ?assertMatch(undefined, riak_core_metadata_manager:get({?PF2, ?K2})),
    ?assertMatch({ok, []}, riak_core_metadata_manager:get_aae(local)).

verify_local_state1() ->
    ?assert(?V1 == riak_core_metadata_manager:get({?PF1, ?K1})),
    ?assert(?V2 == riak_core_metadata_manager:get({?PF1, ?K2})),
    ?assertMatch(undefined, riak_core_metadata_manager:get({?PF2, ?K1})),
    ?assertMatch(undefined, riak_core_metadata_manager:get({?PF2, ?K2})).

verify_local_state3(Obj1A, Obj2A) ->
    ?assertMatch(Obj1A, riak_core_metadata_manager:get({?PF1, ?K1})),
    ?assert(?V2 == riak_core_metadata_manager:get({?PF1, ?K2})),
    ?assertMatch(Obj2A, riak_core_metadata_manager:get({?PF2, ?K1})),
    ?assert(?V4 == riak_core_metadata_manager:get({?PF2, ?K2})).


verify_remote_empty(RemotePid) ->
    ?assertMatch(undefined, send(RemotePid, {get, {?PF1, ?K1}})),
    ?assertMatch(undefined, send(RemotePid, {get, {?PF1, ?K2}})),
    ?assertMatch(undefined, send(RemotePid, {get, {?PF2, ?K1}})),
    ?assertMatch(undefined, send(RemotePid, {get, {?PF2, ?K2}})),
    ?assertMatch({ok, []}, send(RemotePid, get_aae)).

verify_remote_state2(RemotePid, Obj1, Obj2) ->
    ?assertMatch(Obj1, send(RemotePid, {get, {?PF1, ?K1}})),
    ?assertMatch(undefined, send(RemotePid, {get, {?PF1, ?K2}})),
    ?assertMatch(Obj2, send(RemotePid, {get, {?PF2, ?K1}})),
    ?assertMatch(undefined, send(RemotePid, {get, {?PF2, ?K2}})).

verify_remote_state3(RemotePid, Obj1A, Obj2A) ->
    ?assertMatch(Obj1A, send(RemotePid, {get, {?PF1, ?K1}})),
    ?assert(?V2 == send(RemotePid, {get, {?PF1, ?K2}})),
    ?assertMatch(Obj2A, send(RemotePid, {get, {?PF2, ?K1}})),
    ?assert(?V4 == send(RemotePid, {get, {?PF2, ?K2}})).

send(P, Msg) ->
    % io:format(user, "Sending to spoof ~w ~0p~n", [P, Msg]),
    P ! {self(), Msg},
    receive
        R ->
            % io:format(user, "Received from spoof ~w ~0p~n", [P, R]),
            R
    end.

start_spoof_manager() ->
    spoof_remote_manager(maps:new(), maps:new(), maps:new()).

spoof_remote_manager(ObjectMap, P1Map, P2Map) ->
    receive
        {Pid, {merge, {Prefix, Key}, {metadata, DVV} = Obj}} ->
            case maps:get({Prefix, Key}, ObjectMap, undefined) of
                undefined ->
                    Pid ! true,
                    update_spoof_maps(
                        ObjectMap,
                        P1Map,
                        P2Map,
                        {Prefix, Key},
                        Obj
                    );
                {metadata, CurrDVV} ->
                    case dvvset:values(DVV) > dvvset:values(CurrDVV) of
                        %% TODO
                        %% This isn't the correct way to compare
                        %% but OK for test of spoofed remote?
                        true ->
                            Pid ! true,
                            update_spoof_maps(
                                ObjectMap,
                                P1Map,
                                P2Map,
                                {Prefix, Key},
                                Obj
                            );
                        false ->
                            Pid ! false,
                            spoof_remote_manager(ObjectMap, P1Map, P2Map)

                   end
            end;
        {Pid, {merge, _FullKey, undefined}} ->
            Pid ! false,
            spoof_remote_manager(ObjectMap, P1Map, P2Map);
        {Pid, {get, {Prefix, Key}}} ->
            Pid ! maps:get({Prefix, Key}, ObjectMap, undefined),
            spoof_remote_manager(ObjectMap, P1Map, P2Map);
        {Pid, get_aae} ->
            P1 =
                case P1Map of
                    M1 when M1 == #{} ->
                        [];
                    M1 ->
                        [{?PF1, erlang:phash2(M1, 1 bsl 32)}]
                end,
            P2 =
                case P2Map of
                    M2 when M2 == #{} ->
                        [];
                    M2 ->
                        [{?PF2, erlang:phash2(M2, 1 bsl 32)}]
                end,
            Pid ! {ok, P1 ++ P2},
            spoof_remote_manager(ObjectMap, P1Map, P2Map);
        {Pid, {get_prefix_hash, PF}} when PF == ?PF1 ->
            Pid ! P1Map,
            spoof_remote_manager(ObjectMap, P1Map, P2Map);
        {Pid, {get_prefix_hash, PF}} when PF == ?PF2 ->
            Pid ! P2Map,
            spoof_remote_manager(ObjectMap, P1Map, P2Map);
        {Pid, close} ->
            Pid ! {ObjectMap, P1Map, P2Map},
            ok
    end.


update_spoof_maps(ObjectMap, P1Map, P2Map, {Prefix, Key}, Obj) ->
    UpdObjMap = maps:put({Prefix, Key}, Obj, ObjectMap),
    <<H:32/integer, _Rest/binary>> = riak_core_metadata_object:hash(Obj),
    case Prefix of
        PF when PF == ?PF1 ->
            UpdP1Map = maps:put(Key, H, P1Map),
            spoof_remote_manager(UpdObjMap, UpdP1Map, P2Map);
        PF when PF == ?PF2 ->
            UpdP2Map = maps:put(Key, H, P2Map),
            spoof_remote_manager(UpdObjMap, P1Map, UpdP2Map)
    end.

-endif.
