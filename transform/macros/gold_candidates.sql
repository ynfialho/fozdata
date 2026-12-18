{% macro gold_on_lake() -%}
    {{ return(adapter is defined and target.type == 'duckdb') }}
{%- endmacro %}

{% macro gold_materialization() -%}
    {%- if gold_on_lake() -%}
        {{ return('external') }}
    {%- endif -%}
    {{ return('incremental') }}
{%- endmacro %}

{% macro gold_location() -%}
    {%- if gold_on_lake() -%}
        {{ return(
            lake_root() ~ 'gold/_runs/' ~ lake_run_id() ~ '/' ~ model.name ~ '.parquet'
        ) }}
    {%- endif -%}
    {{ return(none) }}
{%- endmacro %}

{% macro gold_hash_excluded() -%}
    {{ return(['run_id', 'loaded_at']) }}
{%- endmacro %}

{% macro gold_candidate_sql(relation) -%}
    {%- set marker = '{{ gold_rows(' -%}
    {%- set raw = model.raw_code -%}
    {%- set cut = raw.find(marker) -%}
    {%- if cut < 0 -%}
        {%- do exceptions.raise_compiler_error(
            'gold model ' ~ model.name ~ ' must end with ' ~ marker ~ '...) }}'
        ) -%}
    {%- endif -%}
    {%- set ctes = render(raw[:cut]) | trim -%}
    {%- if ctes.endswith(',') -%}
        {%- set ctes = ctes[:-1] -%}
    {%- endif -%}
    {{ return(ctes ~ '\nselect * from ' ~ relation) }}
{%- endmacro %}

{% macro gold_type_probe(expression) -%}
    {{ return(adapter.dispatch('gold_type_probe')(expression)) }}
{%- endmacro %}

{% macro postgres__gold_type_probe(expression) -%}
    pg_typeof({{ expression }})::text
{%- endmacro %}

{% macro duckdb__gold_type_probe(expression) -%}
    typeof({{ expression }})
{%- endmacro %}

{% macro gold_column_types(relation) -%}
    {%- set candidate = gold_candidate_sql(relation) -%}
    {%- set names = get_columns_in_query(candidate) -%}
    {%- set probes = [] -%}
    {%- for name in names -%}
        {%- do probes.append(
            gold_type_probe('probe.' ~ adapter.quote(name))
            ~ ' as ' ~ adapter.quote('type_' ~ loop.index)
        ) -%}
    {%- endfor -%}
    {%- set found = run_query(
        'select ' ~ probes | join(', ')
        ~ ' from (select 1 as one) as anchor left join ('
        ~ candidate ~ '\n) as probe on false'
    ) -%}
    {%- set types = {} -%}
    {%- for name in names -%}
        {%- do types.update({name: found.rows[0][loop.index0] | lower}) -%}
    {%- endfor -%}
    {{ return(types) }}
{%- endmacro %}

{#
    row_hash text per kind, identical on Postgres and DuckDB:
    number: the exact value, trailing zeros and a trailing dot stripped (no rounding).
    double / real: scientific notation with 17 / 9 significant digits, which
    round-trips every float8 / float4; NaN, Infinity and -Infinity spelled out.
    text: the value as text (bpchar drops trailing blanks, uuid is lower case).
    json: Postgres jsonb text and DuckDB minified json; stable on one target,
    not compared across targets.
    instant: UTC ISO 8601 with microseconds and Z; timestamp: the same without Z.
    Any other type, arrays included, fails the build.
#}
{% macro gold_type_kind(name, type) -%}
    {%- set kinds = {
        'number': [
            'smallint', 'integer', 'bigint', 'tinyint', 'hugeint', 'utinyint',
            'usmallint', 'uinteger', 'ubigint', 'uhugeint', 'numeric',
        ],
        'double': ['double precision', 'double', 'float8'],
        'real': ['real', 'float', 'float4'],
        'text': [
            'text', 'character varying', 'varchar', 'character', 'bpchar', 'uuid',
        ],
        'json': ['json', 'jsonb'],
        'boolean': ['boolean'],
        'date': ['date'],
        'instant': ['timestamp with time zone'],
        'timestamp': ['timestamp without time zone', 'timestamp'],
    } -%}
    {%- set base = type.split('(')[0] -%}
    {%- for kind, types in kinds.items() -%}
        {%- if base in types
            or (kind == 'number' and base == 'decimal' and type != base) -%}
            {{ return(kind) }}
        {%- endif -%}
    {%- endfor -%}
    {%- do exceptions.raise_compiler_error(
        'gold column ' ~ model.name ~ '.' ~ name ~ ' has type ' ~ type
        ~ ' that row_hash has no canonical text for'
    ) -%}
{%- endmacro %}

{% macro gold_text(expression, kind) -%}
    {{ return(adapter.dispatch('gold_text')(expression, kind)) }}
{%- endmacro %}

{% macro gold_trimmed_number(text) -%}
    case
        when strpos({{ text }}, '.') > 0 then rtrim(rtrim({{ text }}, '0'), '.')
        else {{ text }}
    end
{%- endmacro %}

{% macro postgres__gold_text(expression, kind) -%}
    {%- if kind == 'number' -%}
        {{ gold_trimmed_number('(' ~ expression ~ ')::numeric::text') }}
    {%- elif kind in ['double', 'real'] -%}
        case
            when ({{ expression }}) = 'NaN' then 'NaN'
            when ({{ expression }}) = 'Infinity' then 'Infinity'
            when ({{ expression }}) = '-Infinity' then '-Infinity'
            else trim(to_char(
                {{ expression }},
                '{{ "9.9999999999999999EEEE" if kind == "double" else "9.99999999EEEE" }}'
            ))
        end
    {%- elif kind == 'json' -%}
        ({{ expression }})::jsonb::text
    {%- elif kind == 'boolean' -%}
        case when {{ expression }} then 'true' else 'false' end
    {%- elif kind == 'date' -%}
        to_char({{ expression }}, 'YYYY-MM-DD')
    {%- elif kind == 'instant' -%}
        to_char(
            ({{ expression }}) at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'
        )
    {%- elif kind == 'timestamp' -%}
        to_char({{ expression }}, 'YYYY-MM-DD"T"HH24:MI:SS.US')
    {%- else -%}
        ({{ expression }})::text
    {%- endif -%}
{%- endmacro %}

{% macro duckdb__gold_text(expression, kind) -%}
    {%- if kind == 'number' -%}
        {{ gold_trimmed_number('(' ~ expression ~ ')::varchar') }}
    {%- elif kind in ['double', 'real'] -%}
        case
            when isnan({{ expression }}) then 'NaN'
            when ({{ expression }}) = 'infinity' then 'Infinity'
            when ({{ expression }}) = '-infinity' then '-Infinity'
            else printf(
                '{{ "%.16e" if kind == "double" else "%.8e" }}', {{ expression }}
            )
        end
    {%- elif kind == 'json' -%}
        json({{ expression }})::varchar
    {%- elif kind == 'boolean' -%}
        case when {{ expression }} then 'true' else 'false' end
    {%- elif kind == 'date' -%}
        strftime({{ expression }}, '%Y-%m-%d')
    {%- elif kind == 'instant' -%}
        strftime(({{ expression }}) at time zone 'UTC', '%Y-%m-%dT%H:%M:%S.%fZ')
    {%- elif kind == 'timestamp' -%}
        strftime({{ expression }}, '%Y-%m-%dT%H:%M:%S.%f')
    {%- else -%}
        ({{ expression }})::varchar
    {%- endif -%}
{%- endmacro %}

{% macro gold_row_hash(relation) -%}
    {%- if not (adapter is defined and execute) -%}
        md5('')
    {%- else -%}
        {%- set types = gold_column_types(relation) -%}
        {%- set parts = [] -%}
        {%- for name in types.keys() | sort
            if name not in gold_hash_excluded() -%}
            {%- set text = gold_text(
                relation ~ '.' ~ adapter.quote(name),
                gold_type_kind(name, types[name]),
            ) -%}
            {%- do parts.append(
                "'" ~ name ~ ":' || coalesce('\"' || replace(replace("
                ~ text ~ ", '\\', '\\\\'), '\"', '\\\"') || '\"', 'null')"
            ) -%}
        {%- endfor -%}
        md5({{ parts | join(" || ',' || ") }})
    {%- endif -%}
{%- endmacro %}
