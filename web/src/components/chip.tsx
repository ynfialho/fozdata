export function Chip({ children, tone = "outlined" }: { children: string; tone?: "outlined" | "secondary" | "tertiary" }) {
  return <span className={`chip chip--${tone}`}>{children}</span>;
}
