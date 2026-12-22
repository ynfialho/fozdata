{{ config(
    materialized=gold_materialization(),
    location=gold_location(),
    unique_key=['buyer_cnpj'],
    indexes=[
        {'columns': ['updated_at', 'row_id']},
        {'columns': ['buyer_cnpj'], 'unique': True},
    ],
) }}

with ranked as (
    select
        awards.*,
        {{ cnpj('left(awards.procurement_id, 14)') }} as buyer_cnpj,
        row_number() over (
            partition by awards.procurement_id, awards.item_no, awards.supplier_cnpj
            order by (awards.cancelled_at is null) desc, awards.result_no desc
        ) as supplier_rank
    from {{ ref('pncp__awards') }} as awards
    where awards.supplier_cnpj is not null
),

award_totals as (
    select
        buyer_cnpj,
        count(*) as award_count,
        sum(total_value) as awarded_value,
        min(awarded_at) as first_awarded_at,
        max(awarded_at) as last_awarded_at,
        max(run_id) as run_id,
        max(loaded_at) as loaded_at
    from ranked
    where
        supplier_rank = 1
        and cancelled_at is null
        and buyer_cnpj is not null
    group by buyer_cnpj
),

contract_totals as (
    select
        buyer_cnpj,
        count(*) as contract_count,
        sum(global_value) as contracted_value,
        min(signed_at) as first_signed_at,
        max(signed_at) as last_signed_at,
        max(run_id) as run_id,
        max(loaded_at) as loaded_at
    from {{ ref('pncp__contracts') }}
    where buyer_cnpj is not null
    group by buyer_cnpj
),

candidate as (
    select
        award_totals.awarded_value,
        award_totals.first_awarded_at,
        award_totals.last_awarded_at,
        contract_totals.contracted_value,
        contract_totals.first_signed_at,
        contract_totals.last_signed_at,
        'pncp' as source_name,
        coalesce(award_totals.buyer_cnpj, contract_totals.buyer_cnpj) as buyer_cnpj,
        coalesce(award_totals.award_count, 0) as award_count,
        coalesce(contract_totals.contract_count, 0) as contract_count,
        coalesce(award_totals.buyer_cnpj, contract_totals.buyer_cnpj)
            as source_record_id,
        greatest(award_totals.run_id, contract_totals.run_id) as run_id,
        greatest(award_totals.loaded_at, contract_totals.loaded_at) as loaded_at
    from award_totals
    full outer join contract_totals
        on award_totals.buyer_cnpj = contract_totals.buyer_cnpj
),

{{ gold_rows('candidate', ['buyer_cnpj']) }}
