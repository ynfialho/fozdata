{{ config(
    materialized=gold_materialization(),
    location=gold_location(),
    unique_key=['procurement_id', 'item_no'],
    indexes=[
        {'columns': ['updated_at', 'row_id']},
        {'columns': ['procurement_id', 'item_no'], 'unique': True},
        {'columns': ['buyer_cnpj']},
    ],
) }}

with candidate as (
    select
        items.procurement_id,
        items.item_no,
        {{ cnpj('left(items.procurement_id, 14)') }} as buyer_cnpj,
        procurements.uf,
        items.description,
        items.item_kind,
        items.unit,
        items.quantity,
        items.estimated_unit_price,
        items.estimated_total_value,
        items.award_criterion,
        items.status_name,
        items.benefit_name,
        items.ncm_nbs_code,
        items.catalog_item_code,
        items.has_result,
        items.source_updated_at,
        'pncp' as source_name,
        items.procurement_id || '#' || items.item_no as source_record_id,
        items.run_id,
        greatest(items.loaded_at, procurements.loaded_at) as loaded_at
    from {{ ref('pncp__procurement_items') }} as items
    left join {{ ref('pncp__procurements') }} as procurements
        on items.procurement_id = procurements.procurement_id
),

{{ gold_rows('candidate', ['procurement_id', 'item_no']) }}
