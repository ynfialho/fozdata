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
        '12345678901 JOAO DA SILVA' as raw_value,
        'JOAO DA SILVA' as expected
    union all
    select
        '123.456.789-01 JOAO DA SILVA' as raw_value,
        'JOAO DA SILVA' as expected
    union all
    select
        'JOAO 12345678901 DA SILVA' as raw_value,
        'JOAO DA SILVA' as expected
    union all
    select
        'JOAO - 123.456.789-01 - DA SILVA' as raw_value,
        'JOAO DA SILVA' as expected
    union all
    select
        'JOAO 12345678901 DA 98765432100 SILVA' as raw_value,
        'JOAO DA SILVA' as expected
    union all
    select
        'JOAO 12345678901/98765432100' as raw_value,
        'JOAO' as expected
    union all
    select
        'JOAO DA SILVA 123456789-01' as raw_value,
        'JOAO DA SILVA' as expected
    union all
    select
        'JOAO DA SILVA 123.456.789/01' as raw_value,
        'JOAO DA SILVA' as expected
    union all
    select
        'PROCESSO 123.456.789/01/2024' as raw_value,
        'PROCESSO 2024' as expected
    union all
    select
        'ACME 12.345.678/0001-90' as raw_value,
        'ACME 12.345.678/0001-90' as expected
    union all
    select
        'PROCESSO 23034.123456/2024-11' as raw_value,
        'PROCESSO 23034.123456/2024-11' as expected
    union all
    select
        'ACME LTDA 12345678901234' as raw_value,
        'ACME LTDA 12345678901234' as expected
    union all
    select
        'ACME LTDA.' as raw_value,
        'ACME LTDA.' as expected
    union all
    select
        'ACME  LTDA' as raw_value,
        'ACME  LTDA' as expected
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
