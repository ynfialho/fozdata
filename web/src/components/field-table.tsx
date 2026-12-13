import { Chip } from "@/components/chip";
import { TYPE_LABELS } from "@/content/datasets";

export interface FieldRow {
  name: string;
  type: string | null;
  description: string;
  tags?: string[];
}

export function FieldTable({ caption, rows }: { caption: string; rows: FieldRow[] }) {
  return (
    <div className="data-table">
      <table className="field-table">
        <caption>{caption}</caption>
        <thead>
          <tr>
            <th scope="col">Campo</th>
            <th scope="col">Tipo</th>
            <th scope="col">Descrição</th>
          </tr>
        </thead>
        <tbody>
          {rows.map((row) => (
            <tr key={row.name}>
              <th scope="row">
                <code>{row.name}</code>
                {(row.tags ?? []).map((tag) => (
                  <Chip key={tag} tone="tertiary">
                    {tag}
                  </Chip>
                ))}
              </th>
              <td data-label="Tipo">{row.type === null ? "indefinido" : (TYPE_LABELS[row.type] ?? row.type)}</td>
              <td data-label="Descrição">{row.description}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
