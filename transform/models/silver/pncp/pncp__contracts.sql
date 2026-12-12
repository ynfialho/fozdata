with latest as (
    {{ latest_version(
        'pncp__contracts',
        "bronze.payload ->> 'numeroControlePNCP'",
        local_timestamp("bronze.payload ->> 'dataAtualizacaoGlobal'")
    ) }}
)

select
    latest.payload ->> 'numeroControlePNCP' as contract_id,
    latest.payload ->> 'numeroControlePncpCompra' as procurement_id,
    {{ cnpj("latest.payload #>> '{orgaoEntidade,cnpj}'") }} as buyer_cnpj,
    {{ without_person_id("latest.payload #>> '{orgaoEntidade,razaoSocial}'") }}
        as buyer_name,
    latest.payload #>> '{unidadeOrgao,ufSigla}' as uf,
    latest.payload #>> '{unidadeOrgao,codigoIbge}' as municipality_ibge,
    latest.payload ->> 'tipoPessoa' as supplier_kind,
    {{ cnpj("latest.payload ->> 'niFornecedor'") }} as supplier_cnpj,
    case
        when
            coalesce(latest.payload ->> 'tipoPessoa', '') not in ('PF', 'PE')
            and {{ cnpj("latest.payload ->> 'niFornecedor'") }} is not null
            then {{ without_person_id(
                "latest.payload ->> 'nomeRazaoSocialFornecedor'"
            ) }}
    end as supplier_name,
    latest.payload #>> '{tipoContrato,nome}' as contract_type,
    latest.payload #>> '{categoriaProcesso,nome}' as category_name,
    {{ without_valid_person_id("latest.payload ->> 'numeroContratoEmpenho'") }}
        as contract_number,
    {{ without_valid_person_id("latest.payload ->> 'processo'") }} as process_number,
    {{ without_person_id("latest.payload ->> 'objetoContrato'") }}
        as object_description,
    (latest.payload ->> 'valorInicial')::numeric as initial_value,
    (latest.payload ->> 'valorGlobal')::numeric as global_value,
    (latest.payload ->> 'numeroRetificacao')::integer as amendment_count,
    (latest.payload ->> 'dataAssinatura')::date as signed_at,
    (latest.payload ->> 'dataVigenciaInicio')::date as starts_at,
    (latest.payload ->> 'dataVigenciaFim')::date as ends_at,
    {{ local_timestamp("latest.payload ->> 'dataPublicacaoPncp'") }} as published_at,
    {{ local_timestamp("latest.payload ->> 'dataAtualizacaoGlobal'") }}
        as source_updated_at,
    latest.partition_key,
    latest.run_id,
    latest.loaded_at
from latest
where
    not {{ has_person_id("latest.payload ->> 'nomeRazaoSocialFornecedor'") }}
