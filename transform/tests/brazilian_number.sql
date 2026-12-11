with cases as (
    select
        '1500.50' as raw_value,
        1500.50::numeric as expected
    union all
    select
        '1.500,50' as raw_value,
        1500.50::numeric as expected
    union all
    select
        '1370,00' as raw_value,
        1370::numeric as expected
    union all
    select
        '' as raw_value,
        null::numeric as expected
    union all
    select
        '  ' as raw_value,
        null::numeric as expected
    union all
    select
        null as raw_value,
        null::numeric as expected
)

select
    raw_value,
    expected
from cases
where {{ brazilian_number('raw_value') }} is distinct from expected
