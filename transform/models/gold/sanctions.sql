{{ config(
    materialized=gold_materialization(),
    location=gold_location(),
    unique_key=['sanction_id'],
    indexes=[
        {'columns': ['updated_at', 'row_id']},
        {'columns': ['sanction_id'], 'unique': True},
        {'columns': ['supplier_cnpj']},
    ],
) }}

with listed as (
    select * from {{ ref('cgu_sanctions__ceis') }}
    union all
    select * from {{ ref('cgu_sanctions__cnep') }}
),

candidate as (
    select
        sanction_id,
        supplier_cnpj,
        supplier_name,
        sanction_list,
        sanction_type,
        sanction_description,
        sanctioning_body,
        sanctioning_uf,
        process_number,
        starts_at,
        ends_at,
        published_at,
        fine_value,
        'cgu_sanctions' as source_name,
        sanction_id as source_record_id,
        run_id,
        loaded_at
    from listed
    where supplier_cnpj is not null
),

{{ gold_rows('candidate', ['sanction_id']) }}
