{{ config(
    materialized=silver_materialization(), location=silver_location()
) }}

with latest as (
    {{ latest_version(
        'pncp__procurement_items',
        payload_text('numeroControlePNCPCompra', 'bronze')
        ~ ', ' ~ payload_text('numeroItem', 'bronze'),
        local_timestamp(payload_text('dataAtualizacao', 'bronze'))
    ) }}
)

select
    {{ payload_text('numeroControlePNCPCompra', 'latest') }} as procurement_id,
    ({{ payload_text('numeroItem', 'latest') }})::integer as item_no,
    {{ without_person_id(payload_text('descricao', 'latest')) }} as description,
    {{ payload_text('materialOuServicoNome', 'latest') }} as item_kind,
    {{ without_person_id(payload_text('unidadeMedida', 'latest')) }}
        as unit,
    {{ silver_numeric(payload_text('quantidade', 'latest')) }} as quantity,
    {{ silver_numeric(
        payload_text('valorUnitarioEstimado', 'latest')
    ) }} as estimated_unit_price,
    {{ silver_numeric(payload_text('valorTotal', 'latest')) }} as estimated_total_value,
    {{ payload_text('criterioJulgamentoNome', 'latest') }} as award_criterion,
    {{ payload_text('situacaoCompraItemNome', 'latest') }} as status_name,
    {{ payload_text('tipoBeneficioNome', 'latest') }} as benefit_name,
    {{ payload_text('ncmNbsCodigo', 'latest') }} as ncm_nbs_code,
    {{ without_valid_person_id(payload_text('catalogoCodigoItem', 'latest')) }}
        as catalog_item_code,
    ({{ payload_text('temResultado', 'latest') }})::boolean as has_result,
    {{ local_timestamp(payload_text('dataAtualizacao', 'latest')) }}
        as source_updated_at,
    latest.partition_key,
    latest.run_id,
    latest.loaded_at
from latest
