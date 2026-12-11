with latest as (
    {{ latest_version(
        'pncp__awards',
        "bronze.payload ->> 'numeroControlePNCPCompra', "
        ~ "bronze.payload ->> 'numeroItem', "
        ~ "bronze.payload ->> 'sequencialResultado'"
    ) }}
)

select
    latest.payload ->> 'numeroControlePNCPCompra' as procurement_id,
    (latest.payload ->> 'numeroItem')::integer as item_no,
    (latest.payload ->> 'sequencialResultado')::integer as result_no,
    latest.payload ->> 'tipoPessoa' as supplier_kind,
    {{ cnpj("latest.payload ->> 'niFornecedor'") }} as supplier_cnpj,
    latest.payload ->> 'nomeRazaoSocialFornecedor' as supplier_name,
    latest.payload ->> 'porteFornecedorNome' as supplier_size,
    (latest.payload ->> 'quantidadeHomologada')::numeric as quantity,
    (latest.payload ->> 'valorUnitarioHomologado')::numeric as unit_price,
    (latest.payload ->> 'valorTotalHomologado')::numeric as total_value,
    (latest.payload ->> 'percentualDesconto')::numeric as discount_percent,
    (latest.payload ->> 'dataResultado')::date as awarded_at,
    latest.payload ->> 'situacaoCompraItemResultadoNome' as status_name,
    {{ local_timestamp("latest.payload ->> 'dataCancelamento'") }}
        as cancelled_at,
    {{ local_timestamp("latest.payload ->> 'dataAtualizacao'") }}
        as source_updated_at,
    latest.partition_key,
    latest.run_id,
    latest.loaded_at
from latest
