with cases as (
    select
        'JOAO DA SILVA 12345678901' as raw_value,
        'JOAO DA SILVA' as expected
    union all
    select
        'JOAO DA SILVA 123.456.789-01' as raw_value,
        'JOAO DA SILVA' as expected
    union all
    select
        'ACME LTDA' as raw_value,
        'ACME LTDA' as expected
    union all
    select
        '12345678901' as raw_value,
        null as expected
)

select
    raw_value,
    expected
from cases
where {{ without_person_id('raw_value') }} is distinct from expected
