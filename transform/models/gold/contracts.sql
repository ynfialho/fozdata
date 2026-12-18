{{ config(
    materialized=gold_materialization(),
    location=gold_location(),
    unique_key=['contract_id'],
    indexes=[
        {'columns': ['updated_at', 'row_id']},
        {'columns': ['contract_id'], 'unique': True},
        {'columns': ['buyer_cnpj']},
        {'columns': ['supplier_cnpj']},
    ],
) }}

with candidate as (
    select
        contract_id,
        procurement_id,
        buyer_cnpj,
        buyer_name,
        supplier_cnpj,
        supplier_name,
        uf,
        municipality_ibge,
        contract_type,
        category_name,
        contract_number,
        process_number,
        object_description,
        initial_value,
        global_value,
        amendment_count,
        signed_at,
        starts_at,
        ends_at,
        published_at,
        source_updated_at,
        'pncp' as source_name,
        contract_id as source_record_id,
        run_id,
        loaded_at
    from {{ ref('pncp__contracts') }}
),

{{ gold_rows('candidate', ['contract_id']) }}
