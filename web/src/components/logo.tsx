import Image from "next/image";
import Link from "next/link";

export function Logo({ size = 32 }: { size?: 32 | 56 }) {
  return (
    <Link className="logo" href="/" aria-label="Lumescope, início" data-size={size}>
      <Image className="logo__mark" src="/brand/lumescope-mark.svg" alt="" width={size} height={size} unoptimized />
      <span className="logo__word" aria-hidden="true">
        lumescope
      </span>
    </Link>
  );
}
