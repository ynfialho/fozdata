{{ config(
    materialized=gold_materialization(),
    location=gold_location(),
    unique_key=['procurement_id'],
    indexes=[
        {'columns': ['updated_at', 'row_id']},
        {'columns': ['procurement_id'], 'unique': True},
        {'columns': ['buyer_cnpj']},
    ],
) }}

with candidate as (
    select
        procurement_id,
        buyer_cnpj,
        buyer_name,
        buyer_unit_code,
        buyer_unit_name,
        uf,
        municipality_ibge,
        procurement_year,
        procurement_sequence,
        procurement_number,
        process_number,
        modality_id,
        modality_name,
        status_id,
        status_name,
        dispute_mode_name,
        legal_basis,
        object_description,
        is_price_registration,
        estimated_value,
        awarded_value,
        published_at,
        proposals_open_at,
        proposals_close_at,
        source_updated_at,
        'pncp' as source_name,
        procurement_id as source_record_id,
        run_id,
        loaded_at
    from {{ ref('pncp__procurements') }}
),

{{ gold_rows('candidate', ['procurement_id']) }}
