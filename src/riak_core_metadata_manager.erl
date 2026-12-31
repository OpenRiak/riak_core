%% -------------------------------------------------------------------
%%
%% Copyright (c) 2013 Basho Technologies, Inc.  All Rights Reserved.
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
-module(riak_core_metadata_manager).

-behaviour(gen_server).
-behaviour(riak_core_broadcast_handler).

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").
-endif.

%% API
-export([start_link/0,
         start_link/1,
         get/1,
         get/2,
         iterator/0,
         iterator/1,
         iterator/2,
         remote_iterator/1,
         remote_iterator/2,
         iterate/1,
         iterator_prefix/1,
         iterator_value/1,
         iterator_done/1,
         iterator_close/1,
         put/3,
         merge/3,
         get_aae/1,
         get_aae_prefix/2,
         attempt_exchange/1]).

%% riak_core_broadcast_handler callbacks
-export([broadcast_data/1,
         merge/2,
         is_stale/1,
         graft/1,
         exchange/1]).

%% gen_server callbacks
-export(
    [
        init/1,
        handle_call/3,
        handle_cast/2,
        handle_info/2,
        terminate/2
    ]
).

-include_lib("kernel/include/logger.hrl").

-export_type([metadata_iterator/0]).
-export_type([metadata_prefix/0, prefix_aae_map/0]).

-include("riak_core_metadata.hrl").

-define(MANIFEST, cluster_meta_manifest).
-define(MANIFEST_FILENAME, "manifest.dets").
-define(ETS, metadata_manager_prefixes_ets).
    % Persistent term used to store prefix -> table references
    % this is required for backwards compatibility with hashtree-based
    % exchanges

-record(state, {
          %% identifier used in logical clocks
          serverid   :: term(),

          %% where data files are stored
          data_root  :: file:filename(),

          %% an ets table to hold iterators opened
          %% by other nodes
          iterators  :: ets:tab(),

          %% A map of prefixes to maps of hashes
          aae_map = maps:new() :: master_aae_map()
         }).

-record(metadata_iterator, {
          prefix :: metadata_prefix() | undefined,
          match  :: term() | undefined,
          pos    :: term() |undefined,
          obj    :: {metadata_key(), metadata_object()} | undefined,
          done   :: boolean(),
          tab    :: ets:tab()
         }).

-record(remote_iterator, {
          node   :: node(),
          ref    :: reference(),
          prefix :: metadata_prefix() | atom() | binary()
         }).

-type master_aae_map() :: #{metadata_prefix() => prefix_aae_map()}.
-type prefix_aae_map() :: #{metadata_key() => non_neg_integer()}.
-type state() :: #state{}.

-opaque metadata_iterator() :: #metadata_iterator{}.
-type remote_iterator()     :: #remote_iterator{}.

-type mm_path_opt()     :: {data_dir, file:name_all()}.
-type mm_nodename_opt() :: {nodename, term()}.
-type mm_opt()          :: mm_path_opt() | mm_nodename_opt().
-type mm_opts()         :: [mm_opt()].

%%%===================================================================
%%% API
%%%===================================================================

%% @doc Same as start_link([]).
-spec start_link() -> {ok, pid()} | ignore | {error, term()}.
start_link() ->
    start_link([]).

%% @doc Start riak_core_metadadata_manager and link to calling process.
%%
%% The following options can be provided:
%%    * data_dir: the root directory to place cluster metadata files.
%%                if not provided this defaults to the `cluster_meta' directory in
%%                riak_core's `platform_data_dir'.
%%    * nodename: the node identifier (for use in logical clocks). defaults to node()
-spec start_link(mm_opts()) -> {ok, pid()} | ignore | {error, term()}.
start_link(Opts) ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [Opts], []).

%% @doc Reads the value for a prefixed key. If the value does not exist `undefined' is
%% returned. otherwise a Dotted Version Vector Set is returned. When reading the value
%% for a subsequent call to put/3 the context can be obtained using
%% riak_core_metadata_object:context/1. Values can obtained w/ riak_core_metadata_object:values/1.
-spec get(metadata_pkey()) -> metadata_object() | undefined.
get({{Prefix, SubPrefix}, _Key}=PKey) when (is_binary(Prefix) orelse is_atom(Prefix)) andalso
                                           (is_binary(SubPrefix) orelse is_atom(SubPrefix)) ->
    read(PKey).

%% @doc Same as get/1 but reads the value from `Node'
-spec get(node(), metadata_pkey()) -> metadata_object() | undefined.
get(Node, PKey) when node() =:= Node ->
    ?MODULE:get(PKey);
get(Node, {{Prefix, SubPrefix}, _Key}=PKey)
  when (is_binary(Prefix) orelse is_atom(Prefix)) andalso
       (is_binary(SubPrefix) orelse is_atom(SubPrefix)) ->
    gen_server:call({?MODULE, Node}, {get, PKey}, infinity).

%% @doc Sets the value of a prefixed key. The most recently read context (see get/1)
%% should be passed as the second argument to prevent unneccessary siblings.
-spec put(metadata_pkey(),
          metadata_context() | undefined,
          metadata_value() | metadata_modifier()) -> metadata_object().
put(PKey, undefined, ValueOrFun) ->
    %% nil is an empty version vector for dvvset
    put(PKey, [], ValueOrFun);
put({{Prefix, SubPrefix}, _Key}=PKey, Context, ValueOrFun)
  when (is_binary(Prefix) orelse is_atom(Prefix)) andalso
       (is_binary(SubPrefix) orelse is_atom(SubPrefix)) ->
    gen_server:call(?MODULE, {put, PKey, Context, ValueOrFun}, infinity).

%% @doc same as merge/2 but merges the object on `Node'
-spec merge(node(), {metadata_pkey(), undefined | metadata_context()}, metadata_object()) -> boolean().
merge(Node, {PKey, _Context}, Obj) ->
    gen_server:call({?MODULE, Node}, {merge, PKey, Obj}, infinity).

-spec get_aae(
    local|node()
) ->
    {ok, list([{metadata_prefix(), non_neg_integer()}])}|locked.
get_aae(local) ->
    gen_server:call(?MODULE, get_aae, infinity);
get_aae(Node) ->
    RemoteUpdated =
        try
            erpc:call(
                Node,
                erlang,
                function_exported,
                [?MODULE, get_aae, 1],
                5000
            )
        catch
            _:{erpc, noconnection} ->
                ?LOG_WARNING(
                    "Attempt to connect to unavailable remote node ~w",
                    [Node]
                ),
                noconnection
        end,
    case RemoteUpdated of
        true ->
            gen_server:call({?MODULE, Node}, get_aae, infinity);
        _ ->
            locked
    end.

-spec get_aae_prefix(local|node(), metadata_prefix()) -> prefix_aae_map().
get_aae_prefix(local, Prefix) ->
    gen_server:call(?MODULE, {get_aae_prefix, Prefix}, infinity);
get_aae_prefix(Node, Prefix) ->
    gen_server:call({?MODULE, Node}, {get_aae_prefix, Prefix}, infinity).

%% @doc Returns a full-prefix iterator: an iterator for all full-prefixes that have keys stored under them
%% When done with the iterator, iterator_close/1 must be called
-spec iterator() -> metadata_iterator().
iterator() ->
    iterator(undefined).

%% @doc Returns a sub-prefix iterator for a given prefix.
%% When done with the iterator, iterator_close/1 must be called
-spec iterator(binary() | atom()) -> metadata_iterator().
iterator(Prefix) when is_binary(Prefix) or is_atom(Prefix) ->
    open_iterator(undefined, Prefix).

%% @doc Return an iterator for keys stored under a prefix. If KeyMatch is undefined then
%% all keys will may be visted by the iterator. Otherwise only keys matching KeyMatch will be
%% visited.
%%
%% KeyMatch can be either:
%%   * an erlang term - which will be matched exactly against a key
%%   * '_' - which is equivalent to undefined
%%   * an erlang tuple containing terms and '_' - if tuples are used as keys
%%   * this can be used to iterate over some subset of keys
%%
%% When done with the iterator, iterator_close/1 must be called
-spec iterator(metadata_prefix() , term()) -> metadata_iterator().
iterator({Prefix, SubPrefix}=FullPrefix, KeyMatch)
  when (is_binary(Prefix) orelse is_atom(Prefix)) andalso
       (is_binary(SubPrefix) orelse is_atom(SubPrefix)) ->
    open_iterator(FullPrefix, KeyMatch).

%% @doc Create an iterator on `Node'. This allows for remote iteration by having
%% the metadata manager keep track of the actual iterator (since ets continuations cannot
%% cross node boundaries). The iterator created iterates all full-prefixes. Once created
%% the rest of the iterator API may be used as usual. When done with the iterator,
%% iterator_close/1 must be called
-spec remote_iterator(node()) -> remote_iterator().
remote_iterator(Node) ->
    remote_iterator(Node, undefined).

%% @doc Create an iterator on `Node'. This allows for remote iteration
%% by having the metadata manager keep track of the actual iterator
%% (since ets continuations cannot cross node boundaries). When
%% `Perfix' is not a full prefix, the iterator created iterates all
%% sub-prefixes under `Prefix'. Otherwise, the iterator iterates all keys
%% under a prefix. Once created the rest of the iterator API may be used as usual.
%% When done with the iterator, iterator_close/1 must be called
-spec remote_iterator(node(), metadata_prefix() | binary() | atom() | undefined) -> remote_iterator().
remote_iterator(Node, Prefix) when is_atom(Prefix) or is_binary(Prefix) ->
    Ref = gen_server:call({?MODULE, Node}, {open_remote_iterator, self(), undefined, Prefix}, infinity),
    #remote_iterator{ref=Ref,prefix=Prefix,node=Node};
remote_iterator(Node, FullPrefix) when is_tuple(FullPrefix) ->
    Ref = gen_server:call({?MODULE, Node}, {open_remote_iterator, self(), FullPrefix, undefined}, infinity),
    #remote_iterator{ref=Ref,prefix=FullPrefix,node=Node}.

%% @doc advance the iterator by one key, full-prefix or sub-prefix
-spec iterate(metadata_iterator() | remote_iterator()) -> metadata_iterator() | remote_iterator().
iterate(It=#remote_iterator{ref=Ref,node=Node}) ->
    gen_server:call({?MODULE, Node}, {iterate, Ref}, infinity),
    It;
iterate(Iterator) ->
    next_iterator(Iterator).

%% @doc return the full-prefix or prefix being iterated by this iterator. If the iterator is a
%% full-prefix iterator undefined is returned.
-spec iterator_prefix(metadata_iterator() | remote_iterator()) ->
                             metadata_prefix() | undefined | binary() | atom().
iterator_prefix(#remote_iterator{prefix=Prefix}) -> Prefix;
iterator_prefix(#metadata_iterator{prefix=undefined,match=undefined}) -> undefined;
iterator_prefix(#metadata_iterator{prefix=undefined,match=Prefix}) -> Prefix;
iterator_prefix(#metadata_iterator{prefix=Prefix}) -> Prefix.

%% @doc return the key and object or the prefix pointed to by the iterator
-spec iterator_value(metadata_iterator() | remote_iterator()) ->
                            {metadata_key(), metadata_object()} |
                            metadata_prefix() | binary() | atom().
iterator_value(#remote_iterator{ref=Ref,node=Node}) ->
    gen_server:call({?MODULE, Node}, {iterator_value, Ref}, infinity);
iterator_value(#metadata_iterator{prefix=undefined,match=undefined,pos=Pos}) -> Pos;
iterator_value(#metadata_iterator{obj=Obj}) -> Obj.

%% @doc returns true if there are no more keys or prefixes to iterate over
-spec iterator_done(metadata_iterator() | remote_iterator()) -> boolean().
iterator_done(#remote_iterator{ref=Ref,node=Node}) ->
    gen_server:call({?MODULE, Node}, {iterator_done, Ref}, infinity);
iterator_done(#metadata_iterator{done=Done}) -> Done.

%% @doc Closes the iterator. This function must be called on all open iterators
-spec iterator_close(metadata_iterator() | remote_iterator()) -> ok.
iterator_close(#remote_iterator{ref=Ref,node=Node}) ->
    gen_server:call({?MODULE, Node}, {iterator_close, Ref}, infinity);
iterator_close(#metadata_iterator{prefix=undefined,match=undefined,tab=Tab}) ->
    ets:safe_fixtable(Tab, false),
    ok;
iterator_close(It) -> finish_iterator(It).

%%%===================================================================
%%% riak_core_broadcast_handler callbacks
%%%===================================================================

%% @doc Deconstructs are broadcast that is sent using `riak_core_metadata_manager' as the
%% handling module returning the message id and payload.
-spec broadcast_data(metadata_broadcast()) -> {{metadata_pkey(), metadata_context()},
                                               metadata_object()}.
broadcast_data(#metadata_broadcast{pkey=Key, obj=Obj}) ->
    Context = riak_core_metadata_object:context(Obj),
    {{Key, Context}, Obj}.

%% @doc Merges a remote copy of a metadata record sent via broadcast w/ the local view
%% for the key contained in the message id. If the remote copy is causally older than
%% the current data stored then `false' is returned and no updates are merged. Otherwise,
%% the remote copy is merged (possibly generating siblings) and `true' is returned.
-spec merge({metadata_pkey(), undefined | metadata_context()}, undefined | metadata_object()) -> boolean().
merge({PKey, _Context}, Obj) ->
    gen_server:call(?MODULE, {merge, PKey, Obj}, infinity).

%% @doc Returns false if the update (or a causally newer update) has already been
%% received (stored locally).
-spec is_stale({metadata_pkey(), metadata_context()}) -> boolean().
is_stale({PKey, Context}) ->
    gen_server:call(?MODULE, {is_stale, PKey, Context}, infinity).

%% @doc returns the object associated with the given key and context (message id) if
%% the currently stored version has an equal context. otherwise stale is returned.
%% because it assumed that a grafted context can only be causally older than the local view
%% a stale response means there is another message that subsumes the grafted one
-spec graft({metadata_pkey(), metadata_context()}) ->
                   stale | {ok, metadata_object()} | {error, term()}.
graft({PKey, Context}) ->
    case ?MODULE:get(PKey) of
        undefined ->
            %% There would have to be a serious error in implementation to hit this case.
            %% Catch if here b/c it would be much harder to detect
            ?LOG_ERROR("object not found during graft for key: ~p", [PKey]),
            {error, {not_found, PKey}};
         Obj ->
            graft(Context, Obj)
    end.

graft(Context, Obj) ->
    case riak_core_metadata_object:equal_context(Context, Obj) of
        false ->
            %% when grafting the context will never be causally newer
            %% than what we have locally. Since its not equal, it must be
            %% an ancestor. Thus we've sent another, newer update that contains
            %% this context's information in addition to its own.  This graft
            %% is deemed stale
            stale;
        true ->
            {ok, Obj}
    end.

%% @doc Trigger an exchange
-spec exchange(node()) -> {ok, pid()} | {error, term()}.
exchange(Peer) ->
    Mod = exchange_module(),
    Timeout = app_helper:get_env(riak_core, metadata_exchange_timeout, 60000),
    case Mod:start(Peer, Timeout) of
        {ok, Pid} ->
            {ok, Pid};
        {error, Reason} ->
            {error, Reason};
        ignore ->
            {error, ignore}
    end.

%% @doc Trigger an attempt at an exchange and wait a timeout for it to complete
-spec attempt_exchange(node()) -> ok.
attempt_exchange(Peer) ->
    Mod = exchange_module(),
    Timeout = app_helper:get_env(riak_core, metadata_exchange_timeout, 60000),
    {ok, Pid} = Mod:start(Peer, self(), Timeout),
        % Note: the Timeout is ignored in riak_core_metadata_map_exchange, it
        % will continue to run even if a response is not received in timeout.
    receive
        complete ->
            ok
    after
        Timeout ->
            ?LOG_WARNING("timeout on metadata exchange ~w", [Pid]),
            ok
    end.

-spec exchange_module(
) -> 
    riak_core_metadata_exchange_fsm|riak_core_metadata_map_exchange.
exchange_module() ->
    application:get_env(
        riak_core,
        metadata_exchange_module,
        riak_core_metadata_exchange_fsm
    ).

%%%===================================================================
%%% gen_server callbacks
%%%===================================================================

init([Opts]) ->
    case data_root(Opts) of
        undefined ->
            {stop, no_data_dir};
        DataRoot ->
            lists:foreach(
                fun({{?MODULE, FullPrefix}, _}) ->
                    persistent_term:erase({?MODULE, FullPrefix});
                (_) ->
                    ok
                end,
                persistent_term:get()
            ),
            Nodename = proplists:get_value(nodename, Opts, node()),
            ?ETS =
                ets:new(
                    ?ETS,
                    [
                        named_table,
                        {read_concurrency, true}
                    ]
                ),
            State =
                #state{
                    serverid=Nodename,
                    data_root=DataRoot,
                    iterators=new_ets_tab()
                },
            {ok, _} = init_manifest(State),
            {ok, init_from_files(State)}
    end.

handle_call({put, PKey, Context, ValueOrFun}, _From, State) ->
    {Result, NewState} = read_modify_write(PKey, Context, ValueOrFun, State),
    {reply, Result, NewState};
handle_call({merge, PKey, Obj}, _From, State) ->
    {Result, NewState} = read_merge_write(PKey, Obj, State),
    {reply, Result, NewState};
handle_call({get, PKey}, _From, State) ->
    Result = read(PKey),
    {reply, Result, State};
handle_call(get_aae, _From, State) ->
    AAESummaryList =
        maps:fold(
            fun(Prefix, Map, Acc) ->
                [{Prefix, erlang:phash2(Map, 1 bsl 32)}|Acc]
            end,
            [],
            State#state.aae_map
        ),
    {reply, {ok, AAESummaryList}, State};
handle_call({get_aae_prefix, Prefix}, _From, State) ->
    {reply, maps:get(Prefix, State#state.aae_map), State};
handle_call({open_remote_iterator, Pid, FullPrefix, KeyMatch}, _From, State) ->
    Iterator = new_remote_iterator(Pid, FullPrefix, KeyMatch, State),
    {reply, Iterator, State};
handle_call({iterate, RemoteRef}, _From, State) ->
    Next = next_iterator(RemoteRef, State),
    {reply, Next, State};
handle_call({iterator_value, RemoteRef}, _From, State) ->
    Res = from_remote_iterator(fun iterator_value/1, RemoteRef, State),
    {reply, Res, State};
handle_call({iterator_done, RemoteRef}, _From, State) ->
    Res = case from_remote_iterator(fun iterator_done/1, RemoteRef, State) of
              undefined -> true; %% if we don't know about iterator, treat it as done
              Other -> Other
          end,
    {reply, Res, State};
handle_call({iterator_close, RemoteRef}, _From, State) ->
    close_remote_iterator(RemoteRef, State),
    {reply, ok, State};
handle_call({is_stale, PKey, Context}, _From, State) ->
    Existing = read(PKey),
    IsStale = riak_core_metadata_object:is_stale(Context, Existing),
    {reply, IsStale, State}.

%% @private
-spec handle_cast(term(), #state{}) -> {noreply, #state{}} |
                                       {noreply, #state{}, non_neg_integer()} |
                                       {stop, term(), #state{}}.
handle_cast(_Msg, State) ->
    {noreply, State}.

%% @private
-spec handle_info(term(), #state{}) -> {noreply, #state{}} |
                                       {noreply, #state{}, non_neg_integer()} |
                                       {stop, term(), #state{}}.
handle_info({'DOWN', ItRef, process, _Pid, _Reason}, State) ->
    close_remote_iterator(ItRef, State),
    {noreply, State}.

%% @private
-spec terminate(term(), #state{}) -> term().
terminate(_Reason, _State) ->
    close_dets_tabs(),
    ok = close_manifest().

%%%===================================================================
%%% Internal functions
%%%===================================================================

new_remote_iterator(Pid, FullPrefix, KeyMatch, #state{iterators=Iterators}) ->
    Ref = monitor(process, Pid),
    Iterator = open_iterator(FullPrefix, KeyMatch),
    ets:insert(Iterators, [{Ref, Iterator}]),
    Ref.


from_remote_iterator(Fun, RemoteRef, State) ->
    case ets:lookup(State#state.iterators, RemoteRef) of
        [] -> undefined;
        [{RemoteRef, It}] -> Fun(It)
    end.

close_remote_iterator(Ref, State=#state{iterators=Iterators}) ->
    from_remote_iterator(fun iterator_close/1, Ref, State),
    ets:delete(Iterators, Ref).

open_iterator(undefined, KeyMatch) ->
    %% full or sub-prefix iterator
    new_iterator(undefined, KeyMatch, ?ETS);
open_iterator(FullPrefix, KeyMatch) ->
    %% key/value iterator
    case ets_tab(FullPrefix) of
        undefined -> empty_iterator(FullPrefix, KeyMatch, undefined);
        Tab -> new_iterator(FullPrefix, KeyMatch, Tab)
    end.

next_iterator(It=#metadata_iterator{done=true}) ->
    %% general catch-all for all iterators
    It;
next_iterator(It=#metadata_iterator{prefix=undefined,match=undefined,tab=Tab,pos=Pos}) ->
    %% full-prefix iterator
    next_iterator(It, ets:next(Tab, Pos));
next_iterator(It=#metadata_iterator{prefix=undefined,pos=Pos}) ->
    %% sub-prefix iterator
    next_iterator(It, ets:select(Pos));
next_iterator(It=#metadata_iterator{pos=Pos}) ->
    %% key/value iterator
    next_iterator(It, ets:match_object(Pos)).

next_iterator(Ref, #state{iterators=Iterators}) when is_reference(Ref) ->
    %% remote iterator
    case ets:lookup(Iterators, Ref) of
        [] -> ok;
        [{Ref, It}] ->
            Next = next_iterator(It),
            ets:insert(Iterators, [{Ref, Next}])
    end,
    Ref;
next_iterator(It, '$end_of_table') ->
    %% general catch-all for all iterators
    It#metadata_iterator{done=true,
                         pos=undefined,
                         obj=undefined};
next_iterator(It=#metadata_iterator{prefix=undefined,match=undefined},Next) ->
    %% full-prefix iterator
    It#metadata_iterator{pos=Next};
next_iterator(It, {[Next], Cont}) ->
    %% sub-prefix or key/value iterator
    It#metadata_iterator{pos=Cont,
                         obj=Next}.

%% universal empty iterator
empty_iterator(FullPrefix, KeyMatch, Tab) ->
    #metadata_iterator{
                prefix=FullPrefix,
                match=KeyMatch,
                pos=undefined,
                obj=undefined,
                done=true,
                tab=Tab
               }.

new_iterator(undefined, undefined, Tab) ->
    %% full-prefix iterator
    ets:safe_fixtable(Tab, true),
    new_iterator(undefined, undefined, Tab, ets:first(Tab));
new_iterator(undefined, Prefix, Tab) ->
    %% sub-prefix iterator
    new_iterator(undefined, Prefix, Tab,
                 ets:select(Tab, [{{{Prefix,'$1'},'_'},[],['$1']}], 1));
new_iterator(FullPrefix, KeyMatch, Tab) ->
    %% key/value iterator
    ObjectMatch = iterator_match(KeyMatch),
    new_iterator(FullPrefix, KeyMatch, Tab, ets:match_object(Tab, ObjectMatch, 1)).

new_iterator(FullPrefix, KeyMatch, Tab, '$end_of_table') ->
    %% catch-all for empty iterator of all types
    empty_iterator(FullPrefix, KeyMatch, Tab);
new_iterator(undefined, undefined, Tab, First) ->
    %% full-prefix iterator
    #metadata_iterator{
       prefix=undefined,
       match=undefined,
       pos=First,
       obj=undefined,
       done=false,
       tab=Tab
      };
new_iterator(undefined, Prefix, Tab, {[First], Cont}) ->
    %% sub-prefix iterator
    #metadata_iterator{
       prefix=undefined,
       match=Prefix,
       pos=Cont,
       obj=First,
       done=false,
       tab=Tab
      };
new_iterator(FullPrefix, KeyMatch, Tab, {[First], Cont}) ->
    %% key/value iterator
    #metadata_iterator{
       prefix=FullPrefix,
       match=KeyMatch,
       pos=Cont,
       obj=First,
       done=false,
       tab=Tab
      }.

finish_iterator(#metadata_iterator{done=true}) ->
    ok;
finish_iterator(It) ->
    Next = next_iterator(It),
    finish_iterator(Next).

iterator_match(undefined) ->
    '_';
iterator_match(KeyMatch) ->
    {KeyMatch, '_'}.

read_modify_write(PKey, Context, ValueOrFun, State) ->
    Existing = read(PKey),
    Modified =
        riak_core_metadata_object:modify(
            Existing,
            Context,
            ValueOrFun,
            State#state.serverid
        ),
    {Modified, store(PKey, Modified, State)}.

read_merge_write(PKey, Obj, State) ->
    Existing = read(PKey),
    case riak_core_metadata_object:reconcile(Obj, Existing) of
        false ->
            {false, State};
        {true, Reconciled} ->
            {true, store(PKey, Reconciled, State)}
    end.

-spec store(
    {metadata_prefix(), metadata_key()}, metadata_object(), state()
) -> 
    state().
store({FullPrefix, Key}=PKey, Metadata, State) ->
    _ = maybe_init_ets(FullPrefix),
    maybe_init_dets(FullPrefix, State#state.data_root),

    Objs = [{Key, Metadata}],
    <<H:32/integer, _/binary>> = Hash =
        riak_core_metadata_object:hash(Metadata),
    ets:insert(ets_tab(FullPrefix), Objs),
    riak_core_metadata_hashtree:insert(PKey, Hash),
    ok = dets_insert(dets_tabname(FullPrefix), Objs),

    PrefixAAEMap = maps:get(FullPrefix, State#state.aae_map, maps:new()),
    State#state{
        aae_map =
            maps:put(
                FullPrefix,
                maps:put(Key, H, PrefixAAEMap),
                State#state.aae_map
            )
    }.

read({FullPrefix, Key}) ->
    case ets_tab(FullPrefix) of
        undefined -> undefined;
        TabId -> read(Key, TabId)
    end.

read(Key, TabId) ->
    case ets:lookup(TabId, Key) of
        [] -> undefined;
        [{Key, MetaRec}] -> MetaRec
    end.

init_manifest(State) ->
    ManifestFile = filename:join(State#state.data_root, ?MANIFEST_FILENAME),
    ok = filelib:ensure_dir(ManifestFile),
    {ok, ?MANIFEST} = dets:open_file(?MANIFEST, [{file, ManifestFile}]).

close_manifest() ->
    dets:close(?MANIFEST).

init_from_files(State) ->
    dets_fold_tabnames(fun init_from_file/2, State).


-spec init_from_file({?MODULE, metadata_prefix()}, state()) -> state().
init_from_file(TabName, State) ->
    FullPrefix = dets_tabname_to_prefix(TabName),
    FileName = dets_file(State#state.data_root, FullPrefix),
    {ok, TabName} = dets:open_file(TabName, [{file, FileName}]),
    TabId = init_ets(FullPrefix),
    TabId = dets:to_ets(TabName, TabId),
    AAEMap =
        lists:foldl(
            fun({Key, Metadata}, MAcc) ->
                <<H:32/integer, _Rest/binary>> =
                    riak_core_metadata_object:hash(Metadata),
                maps:put(Key, H, MAcc)
            end,
            maps:new(),
            ets:tab2list(TabId)
        ),
    State#state{aae_map = maps:put(FullPrefix, AAEMap, State#state.aae_map)}.

ets_tab(FullPrefix) ->
    persistent_term:get({?MODULE, FullPrefix}, undefined).

maybe_init_ets(FullPrefix) ->
    case ets_tab(FullPrefix) of
        undefined ->
            init_ets(FullPrefix);
        _TabId ->
            ok
    end.

init_ets(FullPrefix) ->
    TabId = new_ets_tab(),
    ets:insert(?ETS, [{FullPrefix, TabId}]),
    ok = persistent_term:put({?MODULE, FullPrefix}, TabId),
    TabId.

new_ets_tab() ->
    ets:new(undefined, [{read_concurrency, true}]).

maybe_init_dets(FullPrefix, DataRoot) ->
    case dets:info(dets_tabname(FullPrefix)) of
        undefined ->
            init_dets(FullPrefix, DataRoot);
        _ ->
            ok
    end.

init_dets(FullPrefix, DataRoot) ->
    TabName = dets_tabname(FullPrefix),
    FileName = dets_file(DataRoot, FullPrefix),
    {ok, TabName} = dets:open_file(TabName, [{file, FileName}]),
    dets_insert(?MANIFEST, [{FullPrefix, TabName, FileName}]).

close_dets_tabs() ->
    dets_fold_tabnames(fun close_dets_tab/2, undefined).

close_dets_tab(TabName, _Acc) ->
    dets:close(TabName).

dets_insert(TabName, Objs) ->
    ok = dets:insert(TabName, Objs),
    ok = dets:sync(TabName).

dets_tabname(FullPrefix) -> {?MODULE, FullPrefix}.
dets_tabname_to_prefix({?MODULE, FullPrefix}) ->  FullPrefix.

dets_file(DataRoot, FullPrefix) ->
    filename:join(DataRoot, dets_filename(FullPrefix)).

dets_filename({Prefix, SubPrefix}=FullPrefix) ->
    MD5Prefix = dets_filename_part(Prefix),
    MD5SubPrefix = dets_filename_part(SubPrefix),
    Trailer = dets_filename_trailer(FullPrefix),
    io_lib:format("~s-~s-~s.dets", [MD5Prefix, MD5SubPrefix, Trailer]).

dets_filename_part(Part) when is_atom(Part) ->
    dets_filename_part(list_to_binary(atom_to_list(Part)));
dets_filename_part(Part) when is_binary(Part) ->
    <<MD5Int:128/integer>> = riak_core_util:md5(Part),
    riak_core_util:integer_to_list(MD5Int, 16).

dets_filename_trailer(FullPrefix) ->
    [dets_filename_trailer_part(Part) || Part <- tuple_to_list(FullPrefix)].

dets_filename_trailer_part(Part) when is_atom(Part) ->
    "1";
dets_filename_trailer_part(Part) when is_binary(Part)->
    "0".

dets_fold_tabnames(Fun, Acc0) ->
    dets:foldl(
        fun({_FullPrefix, TabName, _FileName}, Acc) ->
            Fun(TabName, Acc)
        end,
        Acc0,
        ?MANIFEST
    ).

data_root(Opts) ->
    case proplists:get_value(data_dir, Opts) of
        undefined -> default_data_root();
        Root -> Root
    end.

default_data_root() ->
    case application:get_env(riak_core, platform_data_dir) of
        {ok, PRoot} -> filename:join(PRoot, "cluster_meta");
        undefined -> undefined
    end.


%% ===================================================================
%% Unit tests
%% ===================================================================
-ifdef(TEST).

map_hash_test() ->
    map_hash_tester(31),
    map_hash_tester(33).

%% @doc
%% Construct a map in different ways, and confirm it still hashes to the same
%% value.  Need to be able to rely on maps hashing to a consistent value if the
%% contents are the same.
map_hash_tester(MapSize) ->
    LS =
        lists:map(
            fun(I) -> {I, rand:uniform(1000), foo} end,
            lists:seq(1, MapSize)
        ),
    LS1 = lists:map(fun({A, B, C}) -> {A, {B, C}} end, lists:keysort(1, LS)),
    LS2 = lists:map(fun({A, B, C}) -> {A, {B, C}} end, lists:keysort(2, LS)),
    MS1A = maps:from_list(LS1),
    MS2A = maps:from_list(LS2),
    MS1B =
        lists:foldl(
            fun({K, V}, Acc) -> maps:put(K, V, Acc) end,
            maps:new(),
            LS1
        ),
    MS2B =
        lists:foldl(
            fun({K, V}, Acc) -> maps:put(K, V, Acc) end,
            maps:new(),
            LS2
        ),
    H1A = erlang:phash2(MS1A, 1 bsl 32),
    H2A = erlang:phash2(MS2A, 1 bsl 32),
    H1B = erlang:phash2(MS1B, 1 bsl 32),
    H2B = erlang:phash2(MS2B, 1 bsl 32),

    ?assertMatch(H1A, H2A),
    ?assertMatch(H1A, H1B),
    ?assertMatch(H1A, H2B).

-define(PF1, {<<"test">>, <<"pf1">>}).
-define(PF2, {<<"test">>, <<"pf2">>}).
-define(K1, <<"key1">>).
-define(K2, <<"key2">>).

from_file_test() ->
    Dir = atom_to_list(node()),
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
    {ok, Mgr} = start_link([{data_dir, Dir}, {node_name, node()}]),
    TreeDir = Dir ++ "/trees",
    {ok, Tree} = riak_core_metadata_hashtree:start_link(TreeDir),
    {ok, Bcst} = riak_core_broadcast:start_link([node()], [], [], []),
    unlink(Bcst),
    unlink(Tree),
    unlink(Mgr),
    put({?PF1, ?K1}, undefined, v1),
    put({?PF2, ?K2}, undefined, v2),
    put({?PF1, ?K1}, undefined, v1),
    put({?PF2, ?K2}, undefined, v2),
    {ok, HL} = get_aae(local),
    ?assertMatch(2, length(HL)),
    ok = gen_server:stop(Mgr),
    % io:format(user, "~0p~n", [os:cmd("ls -lt " ++ Dir)]),
    {ok, Mgr2} = start_link([{data_dir, Dir}, {node_name, node()}]),
    {ok, HL2} = get_aae(local),
    ?assertMatch(2, length(HL2)),
    ?assertMatch(HL, HL2),
    ok = gen_server:stop(Mgr2),
    exit(Tree, kill),
    exit(Bcst, kill).


-endif.