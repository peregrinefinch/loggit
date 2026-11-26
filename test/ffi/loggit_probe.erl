%% SPDX-License-Identifier: Apache-2.0
-module(loggit_probe).
-export([probe_new/0, record/2, events/1, native_error/0, native_crash/0,
         park/1, entered/0, release/1, console_sample/2]).

probe_new() ->
    Table = ets:new(loggit_test_events, [ordered_set, public]),
    {Table, self()}.

record({Table, _}, Event) ->
    Index = ets:update_counter(Table, count, 1, {count, 0}),
    ets:insert(Table, {Index, Event}),
    nil.

events({Table, _}) ->
    [Event || {Index, Event} <- ets:tab2list(Table), is_integer(Index)].

native_error() ->
    logger:error("native failure ~B", [7], #{mfa => {?MODULE, native_error, 0}}),
    nil.

native_crash() ->
    {Pid, Ref} = proc_lib:spawn_opt(fun() -> erlang:error(test_crash) end, [monitor]),
    receive {'DOWN', Ref, process, Pid, _} -> nil
    after 2000 -> erlang:error(test_crash_timeout)
    end.

park({_, Owner}) ->
    Owner ! {parked, self()},
    receive release -> nil
    after 2000 -> erlang:error(test_gate_timeout)
    end.

entered() ->
    receive {parked, Worker} -> {some, Worker}
    after 1000 -> none
    end.

release(Worker) -> Worker ! release, nil.

console_sample(Colour, Detailed) ->
    unicode:characters_to_binary(loggit_ffi:format(
        #{level => warning, msg => {"~ts", [<<"one\nline\e">>]},
          meta => #{time => 0, loggit_message => true,
                    loggit_fields => #{<<"request_id">> => <<"req-7">>}}},
        #{colour => Colour, detailed => Detailed})).
