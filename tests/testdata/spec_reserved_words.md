## Reserved words

A **field name** is the SQL name of a variable's column, after column aliases ([Environments](#environments)), or the name of a field of a row-typed variable. An **iteration variable** is the CEL name a comprehension binds, checked where it is bound ([Limits](#limits), "Identifier length"). cel2sql writes both bare, never quoted, so quoting cannot rescue a reserved word. A field name or an iteration variable that is on its dialect's list below, ignoring ASCII case, fails with `invalid-field-name` on that dialect. A word that is not on the list must be accepted, unless another rule refuses it: the characters of a plain name, or a limit on length. A port must not refuse a word because it is on another dialect's list, or on a list of its own.

A key of a JSON value is not a field name: it is written inside a string or a path, and these rules do not cover it. Names a port generates (`_t`, `__result__`, `x_1`) are none of the words.

Each list comes from the engine's own documentation of its reserved words, at the versions the suite tests ([Tested engines](#tested-engines)), except SQLite's and OpenSearch's, which document none and are derived from the engine, as their sections say. Each was checked on the engines. On PostgreSQL, MySQL and DuckDB, every listed word fails, on at least one tested version, as the alias of the suite's SQL for `exists()` or as a column in a `WHERE`, and no word off the list fails. On OpenSearch the same holds for a field. On SQLite the list is the set the engine refuses, so the same holds there by construction. Spark accepts more than its list, as its section says. A list changes only in a minor version of the suite.

The cases pin a few words on which the libraries disagreed (the notes give each library's refusals):

| Word | On the list of | Cases |
|---|---|---|
| `system_user` | PostgreSQL | `comprehensions/reserved_word_system_user_loop_variable` |
| `qualify` | MySQL, DuckDB, BigQuery | `comprehensions/reserved_word_qualify_loop_variable` |
| `lateral` | PostgreSQL, MySQL, DuckDB, BigQuery, Spark | `comprehensions/reserved_word_lateral_loop_variable` |
| `update` | MySQL, SQLite | `comprehensions/reserved_word_update_loop_variable` |
| `score` | OpenSearch | `comprehensions/reserved_word_score_loop_variable`, `basic/field_named_score` |
| `hour` | none | `comprehensions/reserved_word_hour_loop_variable`, `basic/field_named_hour` |
| `month` | none | `comprehensions/unread_loop_variable_reserved_on_opensearch` |
| `user` | PostgreSQL, Spark | `comprehensions/unread_loop_variable_reserved_keyword` and others |

The fields are columns of `people` in the `keywords` environment. A word on PostgreSQL's, MySQL's, SQLite's or DuckDB's list cannot be a column of the fixtures, whose SQL writes names bare too, so those words are pinned as loop variables.

Before v0.30.0 the suite named no list. Each library kept its own, and the lists differed from each other and from the engines. Among other things, every library let `system_user` and `lateral` through on PostgreSQL and `score` on OpenSearch, and refused `month`, `hour` and `year` on Spark and OpenSearch, where the engines read them as names.

### PostgreSQL

The words marked *reserved* or *reserved (can be function or type)* in the PostgreSQL column of the manual's Appendix C, "SQL Key Words": those whose `catcode` in `pg_get_keywords()` is `R` or `T`, the same on 16 and 17. PostgreSQL takes neither kind as a table alias or a bare column. The columns of the appendix for the SQL standards do not count. 101 words.

```text
all analyse analyze and any array as asc asymmetric authorization binary both case cast check
collate collation column concurrently constraint create cross current_catalog current_date
current_role current_schema current_time current_timestamp current_user default deferrable desc
distinct do else end except false fetch for foreign freeze from full grant group having ilike in
initially inner intersect into is isnull join lateral leading left like limit localtime
localtimestamp natural not notnull null offset on only or order outer overlaps placing primary
references returning right select session_user similar some symmetric system_user table tablesample
then to trailing true union unique user using variadic verbose when where window with
```

### MySQL

The words marked (R) in the MySQL 8.4 Reference Manual, "Keywords and Reserved Words", which are those with `RESERVED = 1` in `INFORMATION_SCHEMA.KEYWORDS` on 8.4, and the two more that 8.0 reserves, `master_bind` and `master_ssl_verify_server_cert`. 8.4 reserves `qualify` and `tablesample`, which 8.0 takes as names. The list is the union, so that a name it lets through runs on both. 264 words.

```text
accessible add all alter analyze and as asc asensitive before between bigint binary blob both by
call cascade case change char character check collate column condition constraint continue convert
create cross cube cume_dist current_date current_time current_timestamp current_user cursor database
databases day_hour day_microsecond day_minute day_second dec decimal declare default delayed delete
dense_rank desc describe deterministic distinct distinctrow div double drop dual each else elseif
empty enclosed escaped except exists exit explain false fetch first_value float float4 float8 for
force foreign from fulltext function generated get grant group grouping groups having high_priority
hour_microsecond hour_minute hour_second if ignore in index infile inner inout insensitive insert
int int1 int2 int3 int4 int8 integer intersect interval into io_after_gtids io_before_gtids is
iterate join json_table key keys kill lag last_value lateral lead leading leave left like limit
linear lines load localtime localtimestamp lock long longblob longtext loop low_priority master_bind
master_ssl_verify_server_cert match maxvalue mediumblob mediumint mediumtext middleint
minute_microsecond minute_second mod modifies natural no_write_to_binlog not nth_value ntile null
numeric of on optimize optimizer_costs option optionally or order out outer outfile over partition
percent_rank precision primary procedure purge qualify range rank read read_write reads real
recursive references regexp release rename repeat replace require resignal restrict return revoke
right rlike row row_number rows schema schemas second_microsecond select sensitive separator set
show signal smallint spatial specific sql sql_big_result sql_calc_found_rows sql_small_result
sqlexception sqlstate sqlwarning ssl starting stored straight_join system table tablesample
terminated then tinyblob tinyint tinytext to trailing trigger true undo union unique unlock unsigned
update usage use using utc_date utc_time utc_timestamp values varbinary varchar varcharacter varying
virtual when where while window with write xor year_month zerofill
```

### SQLite

The keywords SQLite itself refuses as a bare name. SQLite documents 147 keywords ("SQLite Keywords", the words `sqlite3_keyword_name()` gives) and marks none as reserved; its parser takes most of them as names where it can tell. The list is derived from the engine: on SQLite 3.51.0, each documented keyword was tried as a table alias, `EXISTS (SELECT 1 FROM json_each(json_array('a', 'b')) AS w WHERE w.value = 'b')`, and as a column, `SELECT id FROM t WHERE w = 'b'` on a table with a column named `w`, and the list holds those that fail in either form. 59 fail in both; `current_date`, `current_time`, `current_timestamp` and `null` fail as an alias only, and are refused as a column too, where they would be read as the value and not the column. The 84 other keywords, such as `key`, `action`, `replace` and `plan`, must be accepted. 63 words.

```text
add all alter and as autoincrement between case cast check collate commit constraint create
current_date current_time current_timestamp default deferrable delete distinct drop else escape
except exists foreign from group having in index insert intersect into is isnull join limit not
nothing notnull null on or order primary raise references returning select set table then to
transaction union unique update using values when where
```

### DuckDB

The words of `duckdb_keywords()` whose `keyword_category` is `reserved` (75), and the 30 of category `type_function` that DuckDB takes neither as an alias nor as a column: every one but `columns`, `generated`, `map`, `struct`, `try_cast` and `tuple`. They are the same on 1.4.5, 1.5.6 and 2.0.0. A `type_function` word such as `left` or `join` is a syntax error in `AS _t(left)`, as it is on PostgreSQL, whose grammar DuckDB's comes from. 105 words.

```text
all analyse analyze and anti any array as asc asof asymmetric at authorization binary both by case
cast check collate collation column concurrently constraint create cross default deferrable desc
describe distinct do else end except false fetch for foreign freeze from full glob group having
ilike in initially inner intersect into is isnull join lambda lateral leading left like limit
natural not notnull null offset on only or order outer overlaps pivot pivot_longer pivot_wider
placing positional primary qualify references returning right select semi show similar some
summarize symmetric table tablesample then to trailing true union unique unpack unpivot using
variadic verbose when where window with
```

### BigQuery

The reserved keywords of GoogleSQL for BigQuery, "Lexical structure and syntax", as published in December 2026. 97 words.

```text
all and any array as asc assert_rows_modified at between by case cast collate contains create cross
cube current default define desc distinct else end enum escape except exclude exists extract false
fetch following for from full graph_table group grouping groups hash having if ignore in inner
intersect interval into is join lateral left like limit lookup merge natural new no not null nulls
of on or order outer over partition preceding proto qualify range recursive respect right rollup
rows select set some struct tablesample then to treat true unbounded union unnest using when where
window with within
```

### Spark

The words that the Spark SQL Reference, "ANSI Compliance", "SQL Keywords", marks reserved in ANSI mode: those `sql_keywords()` reports as reserved with `spark.sql.ansi.enabled` and `spark.sql.ansi.enforceReservedKeywords` set, on 4.3.0 or 3.5.3. 4.3.0 adds ten and drops `percentile_cont` and `percentile_disc`. Spark refuses these words only when `spark.sql.ansi.enforceReservedKeywords` is true. By default, with ANSI mode on or off, it takes them as names where its parser can tell: `user -> TRUE` and `lateral -> lateral = 'b'` run as lambdas (3.5.3 and 4.3.0). The list is kept so that the SQL runs whatever the session's settings. 83 words.

```text
all and any as authorization both call case cast check collate collation collations column
constraint create cross current_date current_path current_schema current_time current_timestamp
current_user distinct else end escape except execute false fetch filter for foreign from full grant
group having in inner intersect into is join lateral leading left localtime natural not null offset
on only or order outer overlaps percentile_cont percentile_disc primary recursive references right
select session_user some sql table then time to trailing union unique unknown user using when where
with within
```

### OpenSearch

OpenSearch publishes no list. These are the keywords of the SQL plugin's grammar at 3.5.0.0 (`OpenSearchSQLLexer.g4`) that its `ident` rule does not admit, neither under `keywordsCanBeId` nor as a function name (`scalarFunctionName`). On 3.5.0 each of them, as a field in `WHERE w = 'b'`, fails on the current engine, and the plugin then runs the query on its legacy engine, which the suite does not rely on ([OpenSearch](#opensearch)). Every other keyword is read as a field by the current engine. Function names are not on the list: `month`, `day`, `date`, `left` and `first` are fields there. 163 words.

```text
all allow_leading_wildcard analyze_wildcard analyzer and as asc auto_generate_synonyms_phrase_query
between boolean boost by case case_insensitive cast columns cross cutoff_frequency date_histogram
day_hour day_microsecond day_minute day_second default_field default_operator delete dense_rank desc
describe distinct div double else enable_position_increments end escape exclude exists
extended_stats extract false fields filter flags float from fuzziness fuzzy_max_expansions
fuzzy_prefix_length fuzzy_rewrite fuzzy_transpositions geo_bounding_box geo_cell geo_distance
geo_distance_range geo_intersects geo_polygon get_format group having highlight histogram
hour_microsecond hour_minute hour_second in in_terms include inner int integer interval is join
lenient like limit long low_freq_operator match match_bool_prefix match_phrase match_phrase_prefix
match_query matchphrase matchphrasequery matchquery max_determinized_states max_expansions
minimum_should_match minus minute_microsecond minute_second missing multi_match multimatch
multimatchquery natural not null nulls offset on operator or order outer over partition percentile
percentile_approx percentiles phrase_slop position post_tags pre_tags prefix_length query
query_string quote_analyzer quote_field_suffix range rank regexp regexp_query reverse_nested rewrite
row_number score score_query scorequery second_microsecond select show simple_query_string slop
stats std stddev stddev_pop stddev_samp string tables term terms then tie_breaker time_zone
timestampadd timestampdiff tophits true union using var_pop var_samp variance when where
wildcard_query wildcardquery year_month zero_terms_query
```
