{{ config(
    materialized=gold_materialization(),
    location=gold_location(),
    unique_key=['procurement_id', 'item_no', 'supplier_cnpj'],
    indexes=[
        {'columns': ['updated_at', 'row_id']},
        {'columns': ['procurement_id', 'item_no', 'supplier_cnpj'], 'unique': True},
        {'columns': ['supplier_cnpj']},
        {'columns': ['buyer_cnpj']},
    ],
) }}

with ranked as (
    select
        awards.*,
        row_number() over (
            partition by awards.procurement_id, awards.item_no, awards.supplier_cnpj
            order by (awards.cancelled_at is null) desc, awards.result_no desc
        ) as supplier_rank
    from {{ ref('pncp__awards') }} as awards
    where awards.supplier_cnpj is not null
),

candidate as (
    select
        ranked.procurement_id,
        ranked.item_no,
        ranked.supplier_cnpj,
        {{ cnpj('left(ranked.procurement_id, 14)') }} as buyer_cnpj,
        ranked.result_no,
        ranked.supplier_name,
        ranked.supplier_size,
        items.description,
        ranked.quantity,
        ranked.unit_price,
        ranked.total_value,
        ranked.discount_percent,
        ranked.awarded_at,
        procurements.uf,
        ranked.status_name,
        ranked.cancelled_at,
        ranked.source_updated_at,
        'pncp' as source_name,
        ranked.procurement_id
        || '#' || ranked.item_no
        || '#' || ranked.result_no as source_record_id,
        ranked.run_id,
        greatest(
            ranked.loaded_at, items.loaded_at, procurements.loaded_at
        ) as loaded_at
    from ranked
    left join {{ ref('pncp__procurement_items') }} as items
        on
            ranked.procurement_id = items.procurement_id
            and ranked.item_no = items.item_no
    left join {{ ref('pncp__procurements') }} as procurements
        on ranked.procurement_id = procurements.procurement_id
    where ranked.supplier_rank = 1
),

{{ gold_rows('candidate', ['procurement_id', 'item_no', 'supplier_cnpj']) }}
