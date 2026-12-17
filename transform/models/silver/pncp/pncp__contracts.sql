{{ config(
    materialized=silver_materialization(), location=silver_location()
) }}

with latest as (
    {{ latest_version(
        'pncp__contracts',
        payload_text('numeroControlePNCP', 'bronze'),
        local_timestamp(payload_text('dataAtualizacaoGlobal', 'bronze'))
    ) }}
)

select
    {{ payload_text('numeroControlePNCP', 'latest') }} as contract_id,
    {{ payload_text('numeroControlePncpCompra', 'latest') }} as procurement_id,
    {{ cnpj(payload_text(['orgaoEntidade', 'cnpj'], 'latest')) }} as buyer_cnpj,
    {{ without_person_id(payload_text(['orgaoEntidade', 'razaoSocial'], 'latest')) }}
        as buyer_name,
    {{ payload_text(['unidadeOrgao', 'ufSigla'], 'latest') }} as uf,
    {{ payload_text(['unidadeOrgao', 'codigoIbge'], 'latest') }} as municipality_ibge,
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
    {{ payload_text(['tipoContrato', 'nome'], 'latest') }} as contract_type,
    {{ payload_text(['categoriaProcesso', 'nome'], 'latest') }} as category_name,
    {{ without_valid_person_id(payload_text('numeroContratoEmpenho', 'latest')) }}
        as contract_number,
    {{ without_valid_person_id(payload_text('processo', 'latest')) }} as process_number,
    {{ without_person_id(payload_text('objetoContrato', 'latest')) }}
        as object_description,
    {{ silver_numeric(payload_text('valorInicial', 'latest')) }} as initial_value,
    {{ silver_numeric(payload_text('valorGlobal', 'latest')) }} as global_value,
    ({{ payload_text('numeroRetificacao', 'latest') }})::integer as amendment_count,
    ({{ payload_text('dataAssinatura', 'latest') }})::date as signed_at,
    ({{ payload_text('dataVigenciaInicio', 'latest') }})::date as starts_at,
    ({{ payload_text('dataVigenciaFim', 'latest') }})::date as ends_at,
    {{ local_timestamp(payload_text('dataPublicacaoPncp', 'latest')) }} as published_at,
    {{ local_timestamp(payload_text('dataAtualizacaoGlobal', 'latest')) }}
        as source_updated_at,
    latest.partition_key,
    latest.run_id,
    latest.loaded_at
from latest
where
    not {{ has_person_id(payload_text('nomeRazaoSocialFornecedor', 'latest')) }}
