with cases as (
    select
        '12345678901' as raw_value,
        true as expected
    union all
    select
        '123.456.789-01' as raw_value,
        true as expected
    union all
    select
        '123456789-01' as raw_value,
        true as expected
    union all
    select
        '123.456.789/01' as raw_value,
        true as expected
    union all
    select
        'JOAO 123456789-01' as raw_value,
        true as expected
    union all
    select
        'DOC: 123.456.789/01.' as raw_value,
        true as expected
    union all
    select
        'PROC 12345678901/2024' as raw_value,
        true as expected
    union all
    select
        '12345678000190' as raw_value,
        false as expected
    union all
    select
        '12.345.678/0001-90' as raw_value,
        false as expected
    union all
    select
        'ACME 12.345.678/0001-90 LTDA' as raw_value,
        false as expected
    union all
    select
        'CNPJ 12345678000190' as raw_value,
        false as expected
    union all
    select
        '123.45678901' as raw_value,
        false as expected
    union all
    select
        '123456.78901' as raw_value,
        false as expected
    union all
    select
        '123456789/01' as raw_value,
        false as expected
    union all
    select
        '1234567890' as raw_value,
        false as expected
    union all
    select
        '123456789012' as raw_value,
        false as expected
    union all
    select
        '23034.123456/2024-11' as raw_value,
        false as expected
    union all
    select
        'ACME LTDA' as raw_value,
        false as expected
    union all
    select
        null as raw_value,
        false as expected
)

select
    raw_value,
    expected
from cases
where {{ has_person_id('raw_value') }} is distinct from expected
