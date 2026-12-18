{{ config(
    materialized=gold_materialization(),
    location=gold_location(),
    unique_key=['cnpj'],
    indexes=[
        {'columns': ['updated_at', 'row_id']},
        {'columns': ['cnpj'], 'unique': True},
        {'columns': ['cnpj_root']},
    ],
) }}

with establishments as (
    select
        establishments.cnpj,
        establishments.is_headquarters,
        establishments.trade_name,
        establishments.registration_status_code,
        establishments.registration_status_date,
        establishments.activity_started_at,
        establishments.main_cnae,
        establishments.uf,
        establishments.receita_municipality_code,
        companies.legal_name,
        companies.legal_nature_code,
        companies.size_code,
        companies.share_capital,
        establishments.partition_key,
        establishments.run_id,
        greatest(establishments.loaded_at, companies.loaded_at) as loaded_at
    from {{ ref('receita_cnpj__establishments') }} as establishments
    left join {{ ref('receita_cnpj__companies') }} as companies
        on establishments.cnpj_root = companies.cnpj_root
    where establishments.cnpj is not null
),

referenced as (
    select
        cnpj,
        legal_name as company_name,
        0 as source_rank,
        'receita_cnpj' as source_name,
        cnpj as source_record_id,
        partition_key,
        run_id,
        loaded_at
    from establishments
    union all
    select
        buyer_cnpj as cnpj,
        buyer_name as company_name,
        1 as source_rank,
        'pncp' as source_name,
        procurement_id as source_record_id,
        partition_key,
        run_id,
        loaded_at
    from {{ ref('pncp__procurements') }}
    union all
    select
        {{ cnpj('left(procurement_id, 14)') }} as cnpj,
        null as company_name,
        1 as source_rank,
        'pncp' as source_name,
        procurement_id || '#' || item_no as source_record_id,
        partition_key,
        run_id,
        loaded_at
    from {{ ref('pncp__procurement_items') }}
    union all
    select
        supplier_cnpj as cnpj,
        supplier_name as company_name,
        1 as source_rank,
        'pncp' as source_name,
        procurement_id || '#' || item_no || '#' || result_no as source_record_id,
        partition_key,
        run_id,
        loaded_at
    from {{ ref('pncp__awards') }}
    union all
    select
        {{ cnpj('left(procurement_id, 14)') }} as cnpj,
        null as company_name,
        1 as source_rank,
        'pncp' as source_name,
        procurement_id || '#' || item_no || '#' || result_no as source_record_id,
        partition_key,
        run_id,
        loaded_at
    from {{ ref('pncp__awards') }}
    union all
    select
        buyer_cnpj as cnpj,
        buyer_name as company_name,
        1 as source_rank,
        'pncp' as source_name,
        contract_id as source_record_id,
        partition_key,
        run_id,
        loaded_at
    from {{ ref('pncp__contracts') }}
    union all
    select
        supplier_cnpj as cnpj,
        supplier_name as company_name,
        1 as source_rank,
        'pncp' as source_name,
        contract_id as source_record_id,
        partition_key,
        run_id,
        loaded_at
    from {{ ref('pncp__contracts') }}
    union all
    select
        supplier_cnpj as cnpj,
        supplier_name as company_name,
        2 as source_rank,
        'cgu_sanctions' as source_name,
        sanction_id as source_record_id,
        partition_key,
        run_id,
        loaded_at
    from {{ ref('cgu_sanctions__ceis') }}
    union all
    select
        supplier_cnpj as cnpj,
        supplier_name as company_name,
        2 as source_rank,
        'cgu_sanctions' as source_name,
        sanction_id as source_record_id,
        partition_key,
        run_id,
        loaded_at
    from {{ ref('cgu_sanctions__cnep') }}
),

ordered as (
    select
        referenced.*,
        row_number() over (
            partition by referenced.cnpj
            order by
                referenced.source_rank,
                referenced.partition_key,
                referenced.source_record_id
        ) as reference_rank,
        row_number() over (
            partition by referenced.cnpj
            order by
                referenced.company_name is null,
                referenced.source_rank,
                referenced.partition_key,
                referenced.source_record_id
        ) as name_rank
    from referenced
    where referenced.cnpj is not null
),

chosen as (
    select
        reference.cnpj,
        named.company_name,
        reference.source_name,
        reference.source_record_id,
        reference.run_id,
        reference.loaded_at
    from ordered as reference
    inner join ordered as named
        on
            reference.cnpj = named.cnpj
            and named.name_rank = 1
    where reference.reference_rank = 1
),

candidate as (
    select
        chosen.cnpj,
        establishments.trade_name,
        establishments.is_headquarters,
        establishments.legal_nature_code,
        establishments.size_code,
        establishments.share_capital,
        establishments.registration_status_code,
        establishments.registration_status_date,
        establishments.activity_started_at,
        establishments.main_cnae,
        establishments.uf,
        establishments.receita_municipality_code,
        chosen.source_name,
        chosen.source_record_id,
        chosen.run_id,
        chosen.loaded_at,
        left(chosen.cnpj, 8) as cnpj_root,
        coalesce(establishments.legal_name, chosen.company_name) as legal_name
    from chosen
    left join establishments
        on chosen.cnpj = establishments.cnpj
),

{{ gold_rows('candidate', ['cnpj']) }}
