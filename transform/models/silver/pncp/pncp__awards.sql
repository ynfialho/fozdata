{{ config(
    materialized=silver_materialization(), location=silver_location()
) }}

with latest as (
    {{ latest_version(
        'pncp__awards',
        payload_text('numeroControlePNCPCompra', 'bronze')
        ~ ', ' ~ payload_text('numeroItem', 'bronze')
        ~ ', ' ~ payload_text('sequencialResultado', 'bronze'),
        local_timestamp(payload_text('dataAtualizacao', 'bronze'))
    ) }}
)

select
    {{ payload_text('numeroControlePNCPCompra', 'latest') }} as procurement_id,
    ({{ payload_text('numeroItem', 'latest') }})::integer as item_no,
    ({{ payload_text('sequencialResultado', 'latest') }})::integer as result_no,
    {{ payload_text('tipoPessoa', 'latest') }} as supplier_kind,
    {{ cnpj(payload_text('niFornecedor', 'latest')) }} as supplier_cnpj,
    case
        when
            coalesce({{ payload_text('tipoPessoa', 'latest') }}, '') not in ('PF', 'PE')
            and {{ cnpj(payload_text('niFornecedor', 'latest')) }} is not null
            then {{ without_person_id(
                payload_text('nomeRazaoSocialFornecedor', 'latest')
            ) }}
    end as supplier_name,
    {{ payload_text('porteFornecedorNome', 'latest') }} as supplier_size,
    {{ silver_numeric(payload_text('quantidadeHomologada', 'latest')) }} as quantity,
    {{ silver_numeric(
        payload_text('valorUnitarioHomologado', 'latest')
    ) }} as unit_price,
    {{ silver_numeric(payload_text('valorTotalHomologado', 'latest')) }} as total_value,
    {{ silver_numeric(
        payload_text('percentualDesconto', 'latest')
    ) }} as discount_percent,
    ({{ payload_text('dataResultado', 'latest') }})::date as awarded_at,
    {{ payload_text('situacaoCompraItemResultadoNome', 'latest') }} as status_name,
    {{ local_timestamp(payload_text('dataCancelamento', 'latest')) }}
        as cancelled_at,
    {{ local_timestamp(payload_text('dataAtualizacao', 'latest')) }}
        as source_updated_at,
    latest.partition_key,
    latest.run_id,
    latest.loaded_at
from latest
