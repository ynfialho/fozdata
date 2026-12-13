export interface DatasetCopy {
  title: string;
  summary: string;
  description: string;
  fields: Record<string, string>;
  withoutSanctions?: { description: string };
}

export const SANCTIONS_DATASET = "sanctions";
export const SANCTIONS_SOURCE = "cgu_sanctions";

export const PLAN_LABELS: Record<string, string> = {
  free: "Free",
  essential: "Essential",
  pro: "Pro",
  scale: "API Scale",
};

export const SOURCE_LABELS: Record<string, string> = {
  pncp: "Portal Nacional de Contratações Públicas (PNCP)",
  receita_cnpj: "Receita Federal do Brasil (CNPJ)",
  cgu_sanctions: "Portal da Transparência (CGU): CEIS e CNEP",
};

export const TYPE_LABELS: Record<string, string> = {
  string: "texto",
  integer: "inteiro",
  number: "número",
  boolean: "booleano",
  array: "lista",
};

export const SYNC_FIELDS: Record<string, string> = {
  updated_at:
    "Momento em que a linha foi gravada ou alterada no Lumescope (ISO 8601, UTC). Primeira parte do cursor de paginação.",
  row_id: "Número interno e estável da linha. Desempata linhas com o mesmo updated_at e forma o cursor.",
  deleted_at:
    "Preenchido quando a linha deixou de existir na fonte. A linha continua na sincronização para que você também apague a sua cópia; vazio nas linhas ativas.",
};

const ORIGIN_FIELDS: Record<string, string> = {
  source_name: "Fonte de onde a linha veio, por exemplo pncp.",
  source_record_id: "Identificador do registro na fonte, montado a partir das chaves da linha.",
  run_id: "Identificador da carga do Lumescope que trouxe a linha.",
};

const PNCP_CONTROL =
  "Número de controle da contratação no PNCP (CNPJ do órgão, sequencial e ano).";

export const DATASETS: Record<string, DatasetCopy> = {
  company: {
    title: "Empresas",
    summary: "Cadastro de CNPJ: razão social, situação cadastral, atividade principal e localização.",
    description:
      "Uma linha por estabelecimento (CNPJ de 14 dígitos) que aparece nas compras públicas ou nas listas de sanções, com os dados do cadastro aberto da Receita Federal. Serve como eixo para cruzar fornecedores e órgãos com os demais datasets.",
    withoutSanctions: {
      description:
        "Uma linha por estabelecimento (CNPJ de 14 dígitos) que aparece nas compras públicas, com os dados do cadastro aberto da Receita Federal. Serve como eixo para cruzar fornecedores e órgãos com os demais datasets.",
    },
    fields: {
      cnpj: "CNPJ do estabelecimento, só os 14 dígitos.",
      cnpj_root: "Raiz do CNPJ: os 8 primeiros dígitos, comuns à matriz e às filiais.",
      legal_name: "Razão social da empresa.",
      trade_name: "Nome fantasia do estabelecimento, quando informado.",
      is_headquarters: "Verdadeiro se o estabelecimento é a matriz.",
      legal_nature_code: "Código de natureza jurídica da Receita Federal (4 dígitos).",
      size_code: "Código de porte da empresa na Receita Federal (2 dígitos).",
      share_capital: "Capital social declarado, em reais (texto para não perder precisão).",
      registration_status_code: "Código da situação cadastral na Receita Federal (2 dígitos).",
      registration_status_date: "Data da situação cadastral atual.",
      activity_started_at: "Data de início de atividade do estabelecimento.",
      main_cnae: "Código CNAE da atividade econômica principal (7 dígitos).",
      uf: "Sigla da unidade da federação do estabelecimento.",
      receita_municipality_code: "Código do município na tabela da Receita Federal (4 dígitos), diferente do código do IBGE.",
      ...ORIGIN_FIELDS,
    },
  },
  procurements: {
    title: "Contratações",
    summary: "Editais e avisos de contratação publicados no PNCP pelos órgãos públicos.",
    description:
      "Uma linha por contratação publicada no PNCP: quem compra, a modalidade, a situação, o objeto, os valores estimado e homologado e as datas de publicação e de recebimento de propostas.",
    fields: {
      procurement_id: PNCP_CONTROL,
      buyer_cnpj: "CNPJ do órgão ou entidade que compra.",
      buyer_name: "Razão social do órgão ou entidade que compra.",
      buyer_unit_code: "Código da unidade compradora no PNCP.",
      buyer_unit_name: "Nome da unidade compradora.",
      uf: "Sigla da unidade da federação da unidade compradora.",
      municipality_ibge: "Código IBGE do município da unidade compradora (7 dígitos).",
      procurement_year: "Ano da contratação no PNCP.",
      procurement_sequence: "Número sequencial da contratação no PNCP, dentro do ano e do órgão.",
      procurement_number: "Número da contratação dado pelo órgão.",
      process_number: "Número do processo administrativo no órgão.",
      modality_id: "Código da modalidade de contratação no PNCP.",
      modality_name: "Nome da modalidade, como pregão eletrônico ou dispensa.",
      status_id: "Código da situação da contratação no PNCP.",
      status_name: "Nome da situação da contratação, como divulgada ou revogada.",
      dispute_mode_name: "Modo de disputa, como aberto ou fechado.",
      legal_basis: "Fundamento legal informado pelo órgão.",
      object_description: "Descrição do objeto da contratação.",
      is_price_registration: "Verdadeiro se a contratação é para registro de preços.",
      estimated_value: "Valor total estimado, em reais (texto para não perder precisão).",
      awarded_value: "Valor total homologado, em reais (texto para não perder precisão).",
      published_at: "Data e hora de publicação no PNCP.",
      proposals_open_at: "Início do recebimento de propostas.",
      proposals_close_at: "Fim do recebimento de propostas.",
      source_updated_at: "Última atualização do registro no PNCP.",
      ...ORIGIN_FIELDS,
    },
  },
  procurement_items: {
    title: "Itens de contratação",
    summary: "Os itens de cada contratação do PNCP, com quantidade, unidade e preço estimado.",
    description:
      "Uma linha por item de uma contratação do PNCP: o que se pretende comprar, em que quantidade, por qual preço estimado e se o item já tem resultado.",
    fields: {
      procurement_id: PNCP_CONTROL,
      item_no: "Número do item dentro da contratação.",
      buyer_cnpj: "CNPJ do órgão ou entidade que compra.",
      uf: "Sigla da unidade da federação da unidade compradora.",
      description: "Descrição do item.",
      item_kind: "Tipo do item: material ou serviço.",
      unit: "Unidade de medida, como unidade, caixa ou hora.",
      quantity: "Quantidade pretendida (texto para não perder precisão).",
      estimated_unit_price: "Preço unitário estimado, em reais.",
      estimated_total_value: "Valor total estimado do item, em reais.",
      award_criterion: "Critério de julgamento, como menor preço.",
      status_name: "Situação do item, como em andamento ou homologado.",
      benefit_name: "Benefício previsto para micro e pequenas empresas, quando houver.",
      ncm_nbs_code: "Código NCM (8 dígitos, bens) ou NBS (9 dígitos, serviços).",
      catalog_item_code: "Código do item no catálogo de compras usado pelo órgão.",
      has_result: "Verdadeiro se o item já tem resultado publicado.",
      source_updated_at: "Última atualização do item no PNCP.",
      ...ORIGIN_FIELDS,
    },
  },
  awards: {
    title: "Resultados",
    summary: "Quem venceu cada item, por qual valor e quando: o vínculo entre órgão e fornecedor.",
    description:
      "Uma linha por item e fornecedor vencedor de uma contratação do PNCP. Quando um item tem mais de um resultado para o mesmo fornecedor, fica o mais recente que não foi cancelado.",
    fields: {
      procurement_id: PNCP_CONTROL,
      item_no: "Número do item dentro da contratação.",
      supplier_cnpj: "CNPJ do fornecedor vencedor.",
      buyer_cnpj: "CNPJ do órgão ou entidade que compra.",
      result_no: "Número sequencial do resultado do item no PNCP.",
      supplier_name: "Nome do fornecedor vencedor.",
      supplier_size: "Porte do fornecedor informado no resultado.",
      description: "Descrição do item.",
      quantity: "Quantidade homologada.",
      unit_price: "Preço unitário homologado, em reais.",
      total_value: "Valor total homologado, em reais.",
      discount_percent: "Percentual de desconto sobre o valor estimado, quando informado.",
      awarded_at: "Data do resultado.",
      uf: "Sigla da unidade da federação da unidade compradora.",
      status_name: "Situação do resultado.",
      cancelled_at: "Data de cancelamento do resultado; vazio se o resultado vale.",
      source_updated_at: "Última atualização do resultado no PNCP.",
      ...ORIGIN_FIELDS,
    },
  },
  contracts: {
    title: "Contratos",
    summary: "Contratos e empenhos publicados no PNCP, com partes, vigência e valores.",
    description:
      "Uma linha por contrato publicado no PNCP: órgão e fornecedor, objeto, valores inicial e global, datas de assinatura e de vigência e a contratação de origem, quando informada.",
    fields: {
      contract_id: "Número de controle do contrato no PNCP.",
      procurement_id: "Número de controle da contratação de origem no PNCP, quando informado.",
      buyer_cnpj: "CNPJ do órgão ou entidade contratante.",
      buyer_name: "Razão social do órgão ou entidade contratante.",
      supplier_cnpj: "CNPJ do fornecedor contratado.",
      supplier_name: "Nome do fornecedor contratado.",
      uf: "Sigla da unidade da federação da unidade contratante.",
      municipality_ibge: "Código IBGE do município da unidade contratante (7 dígitos).",
      contract_type: "Tipo do instrumento, como contrato ou empenho.",
      category_name: "Categoria do processo, como compras ou serviços.",
      contract_number: "Número do contrato dado pelo órgão.",
      process_number: "Número do processo administrativo no órgão.",
      object_description: "Descrição do objeto do contrato.",
      initial_value: "Valor inicial do contrato, em reais.",
      global_value: "Valor global do contrato, em reais.",
      amendment_count: "Número de retificações do registro no PNCP.",
      signed_at: "Data de assinatura.",
      starts_at: "Início da vigência.",
      ends_at: "Fim da vigência.",
      published_at: "Data e hora de publicação no PNCP.",
      source_updated_at: "Última atualização do contrato no PNCP.",
      ...ORIGIN_FIELDS,
    },
  },
  sanctions: {
    title: "Sanções",
    summary: "Empresas impedidas ou punidas, segundo o CEIS e o CNEP do Portal da Transparência.",
    description:
      "Uma linha por sanção aplicada a uma empresa e registrada no Cadastro de Empresas Inidôneas e Suspensas (CEIS) ou no Cadastro Nacional de Empresas Punidas (CNEP). Só entram sanções a CNPJ.",
    fields: {
      sanction_id: "Identificador da sanção: o cadastro (CEIS ou CNEP) e o número do registro na CGU.",
      supplier_cnpj: "CNPJ da empresa sancionada.",
      supplier_name: "Nome da empresa sancionada.",
      sanction_list: "Cadastro de origem: CEIS ou CNEP.",
      sanction_type: "Tipo da sanção, como impedimento de licitar e contratar.",
      sanction_description: "Descrição ou fundamentação da sanção.",
      sanctioning_body: "Órgão que aplicou a sanção.",
      sanctioning_uf: "Sigla da unidade da federação do órgão sancionador.",
      process_number: "Número do processo da sanção.",
      starts_at: "Início da sanção.",
      ends_at: "Fim da sanção; vazio se não há data final.",
      published_at: "Data de publicação da sanção.",
      fine_value: "Valor da multa, em reais (só no CNEP).",
      ...ORIGIN_FIELDS,
    },
  },
};

export function copyOf(name: string, showSanctions = true): DatasetCopy | undefined {
  const copy = DATASETS[name];
  if (copy === undefined || showSanctions || copy.withoutSanctions === undefined) {
    return copy;
  }
  return { ...copy, ...copy.withoutSanctions };
}

export function visibleCatalog<T extends { name: string; sources: string[] }>(datasets: T[], showSanctions: boolean): T[] {
  if (showSanctions) {
    return datasets;
  }
  return datasets
    .filter((dataset) => dataset.name !== SANCTIONS_DATASET)
    .map((dataset) => ({ ...dataset, sources: dataset.sources.filter((source) => source !== SANCTIONS_SOURCE) }));
}

export function fieldDescription(dataset: string, field: string): string {
  return DATASETS[dataset]?.fields[field] ?? SYNC_FIELDS[field] ?? "Sem descrição.";
}
