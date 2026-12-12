with cases as (
    select
        '12345678909' as raw_value,
        true as expected_flag,
        null::text as expected_value
    union all
    select
        '123.456.789-09' as raw_value,
        true as expected_flag,
        null::text as expected_value
    union all
    select
        '123456789-09' as raw_value,
        true as expected_flag,
        null::text as expected_value
    union all
    select
        'PROC 12345678909/2024' as raw_value,
        true as expected_flag,
        'PROC 2024'::text as expected_value
    union all
    select
        'PROC 123.456.789-09 2024' as raw_value,
        true as expected_flag,
        'PROC 2024'::text as expected_value
    union all
    select
        '12345678901' as raw_value,
        false as expected_flag,
        '12345678901'::text as expected_value
    union all
    select
        '2024/12345678901' as raw_value,
        false as expected_flag,
        '2024/12345678901'::text as expected_value
    union all
    select
        '11111111111' as raw_value,
        false as expected_flag,
        '11111111111'::text as expected_value
    union all
    select
        '12345678909012' as raw_value,
        false as expected_flag,
        '12345678909012'::text as expected_value
    union all
    select
        '12.345.678/0001-90' as raw_value,
        false as expected_flag,
        '12.345.678/0001-90'::text as expected_value
    union all
    select
        'ACME' as raw_value,
        false as expected_flag,
        'ACME'::text as expected_value
    union all
    select
        null as raw_value,
        false as expected_flag,
        null::text as expected_value
)

select
    raw_value,
    expected_flag,
    expected_value
from cases
where
    {{ has_valid_person_id('raw_value') }} is distinct from expected_flag
    or {{ without_valid_person_id('raw_value') }} is distinct from expected_value
