with latest as (
    {{ latest_version(
        'pncp__procurement_items',
        "bronze.payload ->> 'numeroControlePNCPCompra', bronze.payload ->> 'numeroItem'",
        local_timestamp("bronze.payload ->> 'dataAtualizacao'")
    ) }}
)

select
    latest.payload ->> 'numeroControlePNCPCompra' as procurement_id,
    (latest.payload ->> 'numeroItem')::integer as item_no,
    {{ without_person_id("latest.payload ->> 'descricao'") }} as description,
    latest.payload ->> 'materialOuServicoNome' as item_kind,
    {{ without_person_id("latest.payload ->> 'unidadeMedida'") }}
        as unit,
    (latest.payload ->> 'quantidade')::numeric as quantity,
    (latest.payload ->> 'valorUnitarioEstimado')::numeric as estimated_unit_price,
    (latest.payload ->> 'valorTotal')::numeric as estimated_total_value,
    latest.payload ->> 'criterioJulgamentoNome' as award_criterion,
    latest.payload ->> 'situacaoCompraItemNome' as status_name,
    latest.payload ->> 'tipoBeneficioNome' as benefit_name,
    latest.payload ->> 'ncmNbsCodigo' as ncm_nbs_code,
    {{ without_valid_person_id("latest.payload ->> 'catalogoCodigoItem'") }}
        as catalog_item_code,
    (latest.payload ->> 'temResultado')::boolean as has_result,
    {{ local_timestamp("latest.payload ->> 'dataAtualizacao'") }}
        as source_updated_at,
    latest.partition_key,
    latest.run_id,
    latest.loaded_at
from latest
