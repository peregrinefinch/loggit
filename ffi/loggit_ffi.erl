%% SPDX-License-Identifier: Apache-2.0
%% OTP owns severity filtering and dispatch. The collector does its work
%% off the logging process, and the console is just a Logger formatter.
-module(loggit_ffi).
-export([set_level/1, install_console/2, emit/3, with_fields/2, attempt/1,
         report/3, subscribe/3, unsubscribe/0, flush/1, sink_stats/0]).
-export([format/2, check_config/1, log/2, removing_handler/1]).

-define(SINK, loggit_collector).
-define(CONTEXT, loggit_context).
-define(IN_SINK, loggit_in_collector).

set_level(Rank) ->
    result(logger:set_primary_config(level, level(Rank))).

install_console(Mode, Detailed) ->
    case logger:get_handler_config(default) of
        {ok, Handler} ->
            Colour = use_colour(Mode, maps:get(config, Handler, #{})),
            result(logger:update_handler_config(default, formatter,
                                                {?MODULE, #{colour => Colour, detailed => Detailed}}));
        {error, Reason} ->
            {error, term(Reason)}
    end.

check_config(#{colour := Colour, detailed := Detailed})
  when is_boolean(Colour), is_boolean(Detailed) -> ok;
check_config(_) -> {error, invalid_colour_config}.

use_colour(1, _) -> true;
use_colour(2, _) -> false;
use_colour(_, Config) ->
    case maps:get(type, Config, standard_io) of
        Device when Device =:= standard_io; Device =:= standard_error ->
            os:getenv("NO_COLOR") =:= false andalso
                (os:getenv("FORCE_COLOR") =:= "1" orelse
                 element(1, io:columns(Device)) =:= ok);
        _ -> false
    end.

emit(Rank, Message, Fields) ->
    logger:log(level(Rank), "~ts", [Message], metadata(Fields)),
    nil.

report(Message, Failure, Fields) ->
    logger:log(error, "~ts", [Message], (metadata(Fields))#{loggit_failure => Failure}),
    nil.

metadata(Fields) ->
    Context = maps:get(?CONTEXT, process_metadata(), #{}),
    #{loggit_message => true,
      loggit_fields => maps:merge(Context, maps:from_list(Fields))}.

%% Restore just our key so other process metadata changed by the callback
%% survives. These fields stay on the process that runs Work.
with_fields(Fields, Work) ->
    Previous = maps:find(?CONTEXT, process_metadata()),
    Old = maps:get(?CONTEXT, process_metadata(), #{}),
    logger:update_process_metadata(#{?CONTEXT => maps:merge(Old, maps:from_list(Fields))}),
    try Work()
    after
        Current = process_metadata(),
        Restored = case Previous of
            {ok, Value} -> Current#{?CONTEXT => Value};
            error -> maps:remove(?CONTEXT, Current)
        end,
        case map_size(Restored) of
            0 -> logger:unset_process_metadata();
            _ -> logger:set_process_metadata(Restored)
        end
    end.

process_metadata() ->
    case logger:get_process_metadata() of
        undefined -> #{};
        Meta -> Meta
    end.

attempt(Work) ->
    try {ok, Work()}
    catch Class:Reason:Stack -> {error, failure(Class, Reason, Stack)}
    end.

%% The atomics ticket includes the in-flight callback. Logger may call log/2
%% concurrently, so counting only a worker's mailbox would race.
subscribe(_, Capacity, _) when Capacity < 1 ->
    {error, <<"collector capacity must be positive">>};
subscribe(Rank, Capacity, Deliver) ->
    Counters = atomics:new(3, [{signed, false}]),
    Worker = spawn(fun() ->
        logger:update_process_metadata(#{?IN_SINK => true}),
        worker(Deliver, Counters)
    end),
    Config = #{level => level(Rank), config => #{worker => Worker,
                        counters => Counters, capacity => Capacity}},
    case logger:add_handler(?SINK, ?MODULE, Config) of
        ok -> {ok, nil};
        {error, Reason} -> Worker ! stop, {error, term(Reason)}
    end.

unsubscribe() ->
    result(logger:remove_handler(?SINK)).

removing_handler(#{config := #{worker := Worker}}) ->
    exit(Worker, kill),
    ok.

log(#{meta := #{?IN_SINK := true}}, _) -> ok;
log(Event, #{config := #{worker := Worker, counters := Counters, capacity := Capacity}}) ->
    case atomics:add_get(Counters, 1, 1) =< Capacity of
        true -> Worker ! {event, Event};
        false ->
            atomics:sub(Counters, 1, 1),
            atomics:add(Counters, 2, 1)
    end,
    ok.

worker(Deliver, Counters) ->
    receive
        {event, Event} ->
            try
                {Rank, Message, Time, Origin, Fields, Failure} = normalize(Event),
                Deliver(Rank, Message, Time, Origin, Fields, Failure)
            catch _:_ ->
                atomics:add(Counters, 3, 1)
            after
                atomics:sub(Counters, 1, 1)
            end,
            worker(Deliver, Counters);
        {flush, Reply, Ref} ->
            Reply ! {Ref, flushed},
            worker(Deliver, Counters);
        stop -> ok
    end.

flush(Timeout) when Timeout < 0 ->
    {error, <<"flush timeout must be nonnegative">>};
flush(Timeout) ->
    case collector() of
        {ok, #{worker := Worker}} when Worker =:= self() ->
            {error, <<"cannot flush from the collector callback">>};
        {ok, #{worker := Worker}} ->
            Monitor = erlang:monitor(process, Worker),
            Reply = erlang:alias(),
            try
                Worker ! {flush, Reply, Monitor},
                receive
                    {Monitor, flushed} -> {ok, nil};
                    {'DOWN', Monitor, process, Worker, _} -> {error, <<"collector stopped">>}
                after Timeout -> {error, <<"collector flush timed out">>}
                end
            after
                erlang:unalias(Reply),
                erlang:demonitor(Monitor, [flush]),
                receive {Monitor, flushed} -> ok after 0 -> ok end
            end;
        Error -> Error
    end.

sink_stats() ->
    case collector() of
        {ok, #{counters := C}} -> {ok, {atomics:get(C, 2), atomics:get(C, 3)}};
        Error -> Error
    end.

collector() ->
    case logger:get_handler_config(?SINK) of
        {ok, #{config := Config}} -> {ok, Config};
        {error, Reason} -> {error, term(Reason)}
    end.

%% Keep explicit request fields separate from OTP's own metadata. Recognize
%% proc_lib crash reports, where the original error and stack are available.
normalize(#{level := Level, meta := Meta, msg := Msg} = Event) ->
    Failure = case maps:find(loggit_failure, Meta) of
        {ok, Captured} -> {some, Captured};
        error -> crash_failure(Msg)
    end,
    Message = message(Event, Failure),
    Fields = maps:to_list(maps:get(loggit_fields, Meta, #{})),
    {rank(Level), Message, maps:get(time, Meta, logger:timestamp()),
     origin(Meta), Fields, Failure}.

message(#{msg := {_, [Message]}, meta := #{loggit_message := true}}, _) ->
    binary(Message);
message(#{msg := {report, #{label := {proc_lib, crash}}}}, {some, _}) ->
    <<"OTP process crashed">>;
message(Event, _) ->
    binary(logger_formatter:format(Event, #{template => [msg], single_line => true,
                                           chars_limit => 2048, depth => 12})).

origin(#{mfa := {Module, Function, Arity}}) when is_atom(Module), is_atom(Function), is_integer(Arity) ->
    {some, binary(io_lib:format("~ts.~ts/~B", [Module, Function, Arity]))};
origin(#{loggit_message := true}) -> {some, <<"loggit">>};
origin(_) -> none.

crash_failure({report, #{label := {proc_lib, crash}, report := [Own | _]}}) when is_list(Own) ->
    case proplists:get_value(error_info, Own) of
        {Class, Reason, Stack} when is_atom(Class), is_list(Stack) ->
            {some, failure(Class, Reason, Stack)};
        _ -> none
    end;
crash_failure(_) -> none.

failure(Class, Reason, Stack) ->
    {Kind, Message, Source} = failure_details(Class, Reason),
    {Kind, Message, Source,
     [frame(M, F, A, Info) || {M, F, A, Info} <- Stack,
                             is_atom(M), is_atom(F), is_list(Info),
                             M =/= ?MODULE, M =/= 'pooka@loggit@loggit']}.

%% The Pooka runtime preserves the source location even if a tail call trims
%% the originating frame. Keep that location available to the collector.
failure_details(error, {pooka_panic, Message, File, Line})
  when is_binary(Message), is_binary(File), is_integer(Line) ->
    {<<"panic">>, Message, {some, {File, Line}}};
failure_details(error, {pooka_panic, Message}) when is_binary(Message) ->
    {<<"panic">>, Message, none};
failure_details(Class, Reason) ->
    {atom_to_binary(Class), term(Reason), none}.

frame(Module, Function, Arity, Info) ->
    File = case proplists:get_value(file, Info) of
        Name when is_list(Name); is_binary(Name) -> {some, binary(Name)};
        _ -> none
    end,
    Line = case proplists:get_value(line, Info) of
        N when is_integer(N) -> {some, N};
        _ -> none
    end,
    {atom_to_binary(Module), atom_to_binary(Function),
     case Arity of Args when is_list(Args) -> length(Args); NArgs -> NArgs end, File, Line}.

%% Present one line for an event and up to three frames for a captured failure.
%% Message text cannot inject line breaks or terminal escape sequences.
format(Event, #{colour := Colour, detailed := false}) ->
    {Rank, Message, _, _, _, Failure} = normalize(Event),
    Label = ["[", atom_to_list(level(Rank)), "]"],
    Reason = case Failure of
        {some, {_, Detail, _, _}} -> [": ", clean(Detail)];
        none -> []
    end,
    [paint(Label, shade(Rank), Colour), " ", clean(Message), Reason, "\n"];
format(Event, #{colour := Colour, detailed := true}) ->
    {Rank, Message, Time, Origin, Fields, Failure} = normalize(Event),
    Clock = calendar:system_time_to_rfc3339(Time div 1000,
                                           [{unit, millisecond}, {offset, "Z"}]),
    Label = string:uppercase(atom_to_list(level(Rank))),
    [paint(Clock, "139;148;168", Colour), "  ",
     paint(io_lib:format("~-9s", [Label]), shade(Rank), Colour), " ",
     clean(Message), context(Origin, Fields, Colour),
     frames(Failure, Colour), "\n"].

context(Origin, Fields, Colour) ->
    Component = case {lists:keymember(<<"component">>, 1, Fields), Origin} of
        {false, {some, Source}} -> [{<<"source">>, Source} | Fields];
        _ -> Fields
    end,
    [["  ", paint(quoted(Key), "139;148;168", Colour), "=", quoted(Value)]
     || {Key, Value} <- Component].

frames(none, _) -> [];
frames({some, {Kind, Reason, Source, Stack}}, Colour) ->
    ["\n  ", paint(clean(Kind), "255;182;75", Colour), ": ", clean(Reason),
     source_location(Source),
     [["\n    ", paint("at ", "139;148;168", Colour), module_label(M), ".",
       function_label(F, A), location(File, Line)]
      || {M, F, A, File, Line} <- lists:sublist(Stack, 3)]].

source_location({some, {File, Line}}) -> location({some, File}, {some, Line});
source_location(none) -> [].

module_label(<<"pooka@", Module/binary>>) ->
    clean(binary:replace(Module, <<"@">>, <<".">>, [global]));
module_label(Module) -> clean(Module).

function_label(Function, Arity) ->
    case re:run(Function, <<"^-([^/]+)/([0-9]+)-fun-[0-9]+-$">>,
                [{capture, [1, 2], binary}]) of
        {match, [Name, ParentArity]} -> [clean(Name), "/", ParentArity, " (callback)"];
        nomatch -> [clean(Function), "/", integer_to_list(Arity)]
    end.

location({some, File}, {some, Line}) -> [" (", clean(File), ":", integer_to_list(Line), ")"];
location({some, File}, none) -> [" (", clean(File), ")"];
location(_, _) -> [].

quoted(Text) ->
    case re:run(Text, <<"^[A-Za-z0-9_./:-]+$">>, [{capture, none}, dollar_endonly]) of
        match -> Text;
        nomatch -> io_lib:write_string(clean_chars(Text))
    end.

clean(Text) -> clean_chars(Text).
clean_chars(Text) ->
    lists:flatmap(fun
        ($\n) -> "\\n";
        ($\r) -> "\\r";
        ($\t) -> "\\t";
        (C) when C < 32; C >= 127, C =< 159 -> io_lib:format("\\x{~.16B}", [C]);
        (C) -> [C]
    end, unicode:characters_to_list(Text)).

paint(Text, Shade, true) -> ["\e[38;2;", Shade, "m", Text, "\e[0m"];
paint(Text, _, false) -> Text.

shade(0) -> "139;148;168";
shade(1) -> "97;175;111";
shade(2) -> "255;137;31";
shade(3) -> "255;182;75";
shade(_) -> "255;110;92".

level(0) -> debug;
level(1) -> info;
level(2) -> notice;
level(3) -> warning;
level(4) -> error;
level(5) -> critical;
level(6) -> alert;
level(7) -> emergency.

rank(debug) -> 0;
rank(info) -> 1;
rank(notice) -> 2;
rank(warning) -> 3;
rank(error) -> 4;
rank(critical) -> 5;
rank(alert) -> 6;
rank(emergency) -> 7.

result(ok) -> {ok, nil};
result({error, Reason}) -> {error, term(Reason)}.

term(Value) ->
    binary(io_lib:format("~0tP", [Value, 12], [{chars_limit, 2048}])).

binary(Text) ->
    case unicode:characters_to_binary(Text) of
        Value when is_binary(Value) -> Value;
        {_, Head, _} -> <<Head/binary, " [invalid UTF-8]">>
    end.
